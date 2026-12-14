package replica

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	walpkg "m31labs.dev/corkscrewdb/wal"
)

type mockApplier struct {
	mu      sync.Mutex
	entries []Entry
	snaps   []SnapshotData
}

func (m *mockApplier) ApplyReplicatedEntry(_ string, entry Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entry)
	return nil
}

func (m *mockApplier) ApplySnapshot(data SnapshotData) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snaps = append(m.snaps, data)
	return nil
}

func (m *mockApplier) entryCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

type mockPuller struct {
	streamer *Streamer
	snap     SnapshotData
}

func (p *mockPuller) PullEntries(req PullRequest) (PullResponse, error) {
	return p.streamer.Pull(req.Collection, req.SinceClock, req.MaxEntries), nil
}

func (p *mockPuller) PullSnapshot(req SnapshotRequest) (SnapshotResponse, error) {
	return SnapshotResponse{Data: p.snap}, nil
}

func (p *mockPuller) StreamEntries(ctx context.Context, req PullRequest, handle func(PullResponse) error) error {
	since := req.SinceClock
	for {
		resp := p.streamer.PullBlocking(req.Collection, since, req.MaxEntries, 25*time.Millisecond)
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := handle(resp); err != nil {
			return err
		}
		if resp.LatestClock > since {
			since = resp.LatestClock
		}
	}
}

func TestStreamerRecordAndPull(t *testing.T) {
	s := NewStreamer()
	for i := uint64(1); i <= 5; i++ {
		s.Record("docs", walpkg.Entry{
			Kind:         walpkg.EntryPut,
			CollectionID: "docs",
			VectorID:     "v" + string(rune('0'+i)),
			LamportClock: i,
			ActorID:      "a",
			WallClock:    time.Now().UTC(),
		})
	}

	resp := s.Pull("docs", 0, 3)
	if len(resp.Entries) != 3 {
		t.Fatalf("got %d entries, want 3", len(resp.Entries))
	}
	if !resp.HasMore {
		t.Fatal("expected HasMore=true")
	}
	if resp.LatestClock != 3 {
		t.Fatalf("LatestClock = %d, want 3", resp.LatestClock)
	}

	resp2 := s.Pull("docs", 3, 10)
	if len(resp2.Entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(resp2.Entries))
	}
	if resp2.HasMore {
		t.Fatal("expected HasMore=false")
	}
}

func TestStreamerPullEmpty(t *testing.T) {
	s := NewStreamer()
	resp := s.Pull("docs", 0, 10)
	if len(resp.Entries) != 0 {
		t.Fatalf("got %d entries from empty streamer", len(resp.Entries))
	}
}

func TestStreamerLatestClock(t *testing.T) {
	s := NewStreamer()
	if s.LatestClock("docs") != 0 {
		t.Fatal("expected 0 for empty collection")
	}
	s.Record("docs", walpkg.Entry{LamportClock: 42})
	if s.LatestClock("docs") != 42 {
		t.Fatalf("LatestClock = %d, want 42", s.LatestClock("docs"))
	}
}

func TestFollowerPullsAndApplies(t *testing.T) {
	s := NewStreamer()
	for i := uint64(1); i <= 3; i++ {
		s.Record("docs", walpkg.Entry{
			Kind:         walpkg.EntryPut,
			CollectionID: "docs",
			VectorID:     "v",
			LamportClock: i,
			ActorID:      "a",
			WallClock:    time.Now().UTC(),
		})
	}

	applier := &mockApplier{}
	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		Applier:    applier,
		Puller:     &mockPuller{streamer: s},
		Interval:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	follower.Start()
	time.Sleep(200 * time.Millisecond)
	follower.Stop()

	if applier.entryCount() != 3 {
		t.Fatalf("applied %d entries, want 3", applier.entryCount())
	}
	if follower.LastClock() != 3 {
		t.Fatalf("LastClock = %d, want 3", follower.LastClock())
	}
}

func TestFollowerCatchUp(t *testing.T) {
	s := NewStreamer()
	s.Record("docs", walpkg.Entry{
		Kind:         walpkg.EntryPut,
		CollectionID: "docs",
		VectorID:     "tail-entry",
		LamportClock: 11,
		ActorID:      "a",
		WallClock:    time.Now().UTC(),
	})

	applier := &mockApplier{}
	snap := SnapshotData{
		Collection: "docs",
		BitWidth:   2,
		Seed:       42,
		Dim:        8,
		MaxLamport: 10,
		Entries: []VersionRecord{
			{ID: "snap-entry", Versions: []VersionEntry{{LamportClock: 10, ActorID: "a"}}},
		},
	}

	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		Applier:    applier,
		Puller:     &mockPuller{streamer: s, snap: snap},
		Interval:   time.Hour, // won't tick
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := follower.CatchUp("token"); err != nil {
		t.Fatal(err)
	}

	if len(applier.snaps) != 1 {
		t.Fatalf("snapshots applied = %d, want 1", len(applier.snaps))
	}
	if applier.snaps[0].MaxLamport != 10 {
		t.Fatalf("snapshot MaxLamport = %d, want 10", applier.snaps[0].MaxLamport)
	}
	if applier.entryCount() != 1 {
		t.Fatalf("tail entries applied = %d, want 1", applier.entryCount())
	}
	if follower.LastClock() != 11 {
		t.Fatalf("LastClock = %d, want 11", follower.LastClock())
	}
}

func TestFollowerStreamsLiveEntries(t *testing.T) {
	s := NewStreamer()
	applier := &mockApplier{}

	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		Applier:    applier,
		Puller:     &mockPuller{streamer: s},
		Interval:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}

	follower.Start()
	t.Cleanup(follower.Stop)

	s.Record("docs", walpkg.Entry{
		Kind:         walpkg.EntryPut,
		CollectionID: "docs",
		VectorID:     "live-1",
		LamportClock: 7,
		ActorID:      "a",
		WallClock:    time.Now().UTC(),
	})

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if applier.entryCount() == 1 && follower.LastClock() == 7 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("stream follower did not apply live entry: count=%d clock=%d", applier.entryCount(), follower.LastClock())
}

func TestFollowerRequiresFields(t *testing.T) {
	if _, err := NewFollower(FollowerConfig{}); err == nil {
		t.Fatal("expected error for empty config")
	}
	if _, err := NewFollower(FollowerConfig{Collection: "docs"}); err == nil {
		t.Fatal("expected error for missing applier")
	}
	if _, err := NewFollower(FollowerConfig{Collection: "docs", Applier: &mockApplier{}}); err == nil {
		t.Fatal("expected error for missing puller")
	}
}

func TestVersionEntryCarriesCodes(t *testing.T) {
	rawHash := make([]byte, 32)
	for i := range rawHash {
		rawHash[i] = byte(i)
	}
	ve := VersionEntry{
		Quantized:    &walpkg.QuantizedVector{MSE: []byte{1, 2, 3}, Signs: []byte{0xFF}, ResNorm: 1.25},
		Dim:          8,
		RawHash:      rawHash,
		Sparse:       &walpkg.SparseBlock{Indices: []uint32{0, 2}, Values: []float32{0.5, 0.25}},
		Children:     []walpkg.ChildVector{{ID: "c0", Quantized: &walpkg.QuantizedVector{MSE: []byte{9}, Signs: []byte{1}, ResNorm: 0.5}, Dim: 8, Text: "c0"}},
		Text:         "hello",
		Metadata:     map[string]string{"k": "v"},
		LamportClock: 10,
		ActorID:      "a",
		WallClock:    time.Now().UTC(),
		Tombstone:    false,
	}

	data := SnapshotData{
		Collection: "docs",
		BitWidth:   2,
		Seed:       42,
		Dim:        8,
		MaxLamport: 10,
		Entries:    []VersionRecord{{ID: "vec-1", Versions: []VersionEntry{ve}}},
	}

	got := data.Entries[0].Versions[0]
	if got.Quantized == nil || string(got.Quantized.MSE) != string(ve.Quantized.MSE) {
		t.Fatalf("quantized MSE not preserved: %+v", got.Quantized)
	}
	if got.Quantized.ResNorm != ve.Quantized.ResNorm {
		t.Fatalf("res norm mismatch: %v != %v", got.Quantized.ResNorm, ve.Quantized.ResNorm)
	}
	if got.Dim != 8 {
		t.Fatalf("dim mismatch: %d", got.Dim)
	}
	if len(got.RawHash) != 32 {
		t.Fatalf("raw hash len = %d", len(got.RawHash))
	}
	if got.Sparse == nil || len(got.Sparse.Indices) != 2 {
		t.Fatalf("sparse not preserved: %+v", got.Sparse)
	}
	if len(got.Children) != 1 || got.Children[0].ID != "c0" {
		t.Fatalf("children not preserved: %+v", got.Children)
	}
	if got.LamportClock != 10 || got.ActorID != "a" {
		t.Fatalf("clocks not preserved: clock=%d actor=%q", got.LamportClock, got.ActorID)
	}
}

// --- Streamer optimization / retention tests ---

func walEntryAt(clock uint64, id string) walpkg.Entry {
	return walpkg.Entry{
		Kind:         walpkg.EntryPut,
		CollectionID: "docs",
		VectorID:     id,
		LamportClock: clock,
		ActorID:      "a",
		WallClock:    time.Now().UTC(),
	}
}

func replicaEntryAt(clock uint64, id string) Entry {
	return Entry{Entry: walEntryAt(clock, id)}
}

func clocksOf(entries []Entry) []uint64 {
	clocks := make([]uint64, len(entries))
	for i, e := range entries {
		clocks[i] = e.LamportClock
	}
	return clocks
}

func idsOf(entries []Entry) []string {
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.VectorID
	}
	return ids
}

func assertClocks(t *testing.T, resp PullResponse, want []uint64) {
	t.Helper()
	if resp.Err != nil {
		t.Fatalf("unexpected Err %v (want clocks %v)", resp.Err, want)
	}
	if got := clocksOf(resp.Entries); !reflect.DeepEqual(got, want) {
		t.Fatalf("clocks = %v, want %v", got, want)
	}
}

// sort.Search boundary cases: before first, exact hits, gaps between
// clocks, duplicate clocks, at/past last, and maxEntries windows.
func TestStreamerPullBinarySearchBoundaries(t *testing.T) {
	s := NewStreamer()
	for _, tc := range []struct {
		clock uint64
		id    string
	}{{10, "a"}, {20, "b1"}, {20, "b2"}, {30, "c"}, {50, "d"}} {
		s.Record("docs", walEntryAt(tc.clock, tc.id))
	}

	cases := []struct {
		since uint64
		want  []uint64
	}{
		{0, []uint64{10, 20, 20, 30, 50}}, // before first
		{9, []uint64{10, 20, 20, 30, 50}}, // just before first
		{10, []uint64{20, 20, 30, 50}},    // exact first
		{15, []uint64{20, 20, 30, 50}},    // in a gap
		{19, []uint64{20, 20, 30, 50}},    // just before duplicates
		{20, []uint64{30, 50}},            // exact duplicate clock: strictly greater
		{29, []uint64{30, 50}},            // gap
		{30, []uint64{50}},                // exact
		{49, []uint64{50}},                // just before last
		{50, []uint64{}},                  // at last: empty, latest still reported
		{1 << 40, []uint64{}},             // past last
	}
	for _, tc := range cases {
		resp := s.Pull("docs", tc.since, 100)
		assertClocks(t, resp, tc.want)
		if resp.TooOld {
			t.Fatalf("since=%d: unexpected TooOld", tc.since)
		}
		wantLatest := uint64(50)
		if len(tc.want) > 0 {
			wantLatest = tc.want[len(tc.want)-1]
		}
		if resp.LatestClock != wantLatest {
			t.Fatalf("since=%d: LatestClock=%d, want %d", tc.since, resp.LatestClock, wantLatest)
		}
		if resp.HasMore {
			t.Fatalf("since=%d: HasMore=true with maxEntries covering tail", tc.since)
		}
	}

	// maxEntries windows land exactly on the searched start..
	resp := s.Pull("docs", 0, 2)
	assertClocks(t, resp, []uint64{10, 20})
	if !resp.HasMore || resp.LatestClock != 20 {
		t.Fatalf("window [0,2): HasMore=%v Latest=%d, want true/20", resp.HasMore, resp.LatestClock)
	}
	resp = s.Pull("docs", 20, 1)
	assertClocks(t, resp, []uint64{30})
	if !resp.HasMore {
		t.Fatal("window after 20 size 1: expected HasMore")
	}

	// Larger sparse range so the search (not scan) path is exercised at depth.
	big := NewStreamer()
	for i := uint64(0); i < 1000; i++ {
		big.Record("docs", walEntryAt(i*2, fmt.Sprintf("v%d", i)))
	}
	assertClocks(t, big.Pull("docs", 999, 3), []uint64{1000, 1002, 1004})
	assertClocks(t, big.Pull("docs", 1000, 2), []uint64{1002, 1004})
	if got := big.Pull("docs", 1998, 10); len(got.Entries) != 0 || got.LatestClock != 1998 {
		t.Fatalf("at-last on big: entries=%d latest=%d, want 0/1998", len(got.Entries), got.LatestClock)
	}
}

func TestStreamerOutOfOrderInsert(t *testing.T) {
	s := NewStreamer()
	// Deliberately out of order, with an equal-clock pair to check stability.
	for _, tc := range []struct {
		clock uint64
		id    string
	}{{30, "c"}, {10, "a"}, {20, "b1"}, {20, "b2"}, {25, "b3"}, {1, "z"}} {
		s.Record("docs", walEntryAt(tc.clock, tc.id))
	}
	resp := s.Pull("docs", 0, 100)
	assertClocks(t, resp, []uint64{1, 10, 20, 20, 25, 30})
	if got, want := idsOf(resp.Entries), []string{"z", "a", "b1", "b2", "b3", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ids = %v, want %v (stable for equal clocks)", got, want)
	}
	if s.LatestClock("docs") != 30 {
		t.Fatalf("LatestClock=%d, want 30", s.LatestClock("docs"))
	}
	assertClocks(t, s.Pull("docs", 20, 100), []uint64{25, 30})

	// A late insert in the middle is visible to subsequent pulls.
	s.Record("docs", walEntryAt(15, "a2"))
	assertClocks(t, s.Pull("docs", 10, 100), []uint64{15, 20, 20, 25, 30})
}

func TestStreamerRecordBatch(t *testing.T) {
	s := NewStreamer()
	s.Record("docs", walEntryAt(1, "a"))
	// In-order batch: fast append path.
	s.RecordBatch("docs", []Entry{replicaEntryAt(2, "b"), replicaEntryAt(3, "c"), replicaEntryAt(4, "d")})
	assertClocks(t, s.Pull("docs", 0, 100), []uint64{1, 2, 3, 4})

	// Batch unsorted internally and overlapping the tail: binary-insert path,
	// stable within equal clocks (first 5 before second 5).
	s.RecordBatch("docs", []Entry{
		replicaEntryAt(6, "e"), replicaEntryAt(5, "e1"),
		replicaEntryAt(7, "f"), replicaEntryAt(5, "e2"),
	})
	resp := s.Pull("docs", 4, 100)
	assertClocks(t, resp, []uint64{5, 5, 6, 7})
	if got, want := idsOf(resp.Entries), []string{"e1", "e2", "e", "f"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ids=%v, want %v", got, want)
	}

	// Unsorted batch into an empty collection.
	empty := NewStreamer()
	empty.RecordBatch("docs", []Entry{replicaEntryAt(3, "c"), replicaEntryAt(1, "a"), replicaEntryAt(2, "b")})
	assertClocks(t, empty.Pull("docs", 0, 100), []uint64{1, 2, 3})

	// One wake per batch: a blocked PullBlocking receives the whole batch.
	woke := make(chan PullResponse, 1)
	go func() { woke <- s.PullBlocking("docs", 7, 100, 5*time.Second) }()
	time.Sleep(30 * time.Millisecond) // let waiter register (outcome is correct either way)
	s.RecordBatch("docs", []Entry{replicaEntryAt(8, "g"), replicaEntryAt(9, "h"), replicaEntryAt(10, "i")})
	select {
	case got := <-woke:
		assertClocks(t, got, []uint64{8, 9, 10})
	case <-time.After(2 * time.Second):
		t.Fatal("PullBlocking was not woken by RecordBatch")
	}

	// Empty batch is a no-op and must not wake a waiter early.
	start := time.Now()
	s.RecordBatch("docs", nil)
	s.RecordBatch("docs", []Entry{})
	got := s.PullBlocking("docs", 10, 100, 200*time.Millisecond)
	if len(got.Entries) != 0 {
		t.Fatalf("empty batch produced entries %v", clocksOf(got.Entries))
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("empty RecordBatch woke PullBlocking early after %v", elapsed)
	}
}

func TestStreamerRetentionEviction(t *testing.T) {
	s := NewStreamer()
	if s.MaxEntriesPerCollection() != 0 {
		t.Fatalf("default MaxEntriesPerCollection=%d, want 0 (unlimited)", s.MaxEntriesPerCollection())
	}
	for i := uint64(1); i <= 5; i++ {
		s.Record("docs", walEntryAt(i, fmt.Sprintf("v%d", i)))
	}
	// Unlimited by default: no ErrPullTooOld.
	assertClocks(t, s.Pull("docs", 0, 100), []uint64{1, 2, 3, 4, 5})

	s.SetMaxEntriesPerCollection(3)
	if s.MaxEntriesPerCollection() != 3 {
		t.Fatalf("MaxEntriesPerCollection=%d, want 3", s.MaxEntriesPerCollection())
	}
	for _, since := range []uint64{0, 1} {
		resp := s.Pull("docs", since, 100)
		if !errors.Is(resp.Err, ErrPullTooOld) || !resp.TooOld {
			t.Fatalf("since=%d: Err=%v TooOld=%v, want ErrPullTooOld", since, resp.Err, resp.TooOld)
		}
		if len(resp.Entries) != 0 {
			t.Fatalf("since=%d: too-old pull returned entries %v", since, clocksOf(resp.Entries))
		}
		if resp.LatestClock != 5 {
			t.Fatalf("since=%d: LatestClock=%d, want 5", since, resp.LatestClock)
		}
	}
	// Boundary: since == last evicted clock (2) is exactly servable.
	assertClocks(t, s.Pull("docs", 2, 100), []uint64{3, 4, 5})
	assertClocks(t, s.Pull("docs", 5, 100), []uint64{})
	assertClocks(t, s.Pull("docs", 100, 100), []uint64{})

	// Recording past the bound evicts further; the boundary moves with it.
	s.Record("docs", walEntryAt(6, "v6"))
	s.Record("docs", walEntryAt(7, "v7"))
	assertClocks(t, s.Pull("docs", 4, 100), []uint64{5, 6, 7})
	if resp := s.Pull("docs", 3, 100); !errors.Is(resp.Err, ErrPullTooOld) {
		t.Fatalf("since=3 after further eviction: Err=%v, want ErrPullTooOld", resp.Err)
	}

	// Back to unlimited: growth resumes, historic eviction still gaps old pulls.
	s.SetMaxEntriesPerCollection(0)
	s.Record("docs", walEntryAt(8, "v8"))
	s.Record("docs", walEntryAt(9, "v9"))
	assertClocks(t, s.Pull("docs", 4, 100), []uint64{5, 6, 7, 8, 9})
	if resp := s.Pull("docs", 3, 100); !errors.Is(resp.Err, ErrPullTooOld) {
		t.Fatalf("since=3 after reset to unlimited: Err=%v, want ErrPullTooOld (gap is permanent)", resp.Err)
	}

	// Negative bound means unlimited (fresh streamer, nothing evicted yet).
	neg := NewStreamer()
	neg.SetMaxEntriesPerCollection(-5)
	if neg.MaxEntriesPerCollection() != 0 {
		t.Fatalf("negative max: got %d, want 0", neg.MaxEntriesPerCollection())
	}
	for i := uint64(1); i <= 4; i++ {
		neg.Record("docs", walEntryAt(i, "v"))
	}
	assertClocks(t, neg.Pull("docs", 0, 100), []uint64{1, 2, 3, 4})

	// Setting the bound trims already-buffered collections immediately.
	late := NewStreamer()
	for _, c := range []uint64{10, 20, 30, 40} {
		late.Record("docs", walEntryAt(c, "v"))
	}
	late.SetMaxEntriesPerCollection(2)
	if resp := late.Pull("docs", 10, 100); !errors.Is(resp.Err, ErrPullTooOld) {
		t.Fatalf("immediate trim, since=10: Err=%v, want ErrPullTooOld", resp.Err)
	}
	assertClocks(t, late.Pull("docs", 20, 100), []uint64{30, 40})

	// Max=1 via RecordBatch, and duplicate-clock eviction boundary.
	one := NewStreamer()
	one.SetMaxEntriesPerCollection(1)
	one.RecordBatch("docs", []Entry{replicaEntryAt(1, "a"), replicaEntryAt(2, "b"), replicaEntryAt(3, "c")})
	assertClocks(t, one.Pull("docs", 2, 100), []uint64{3})
	if resp := one.Pull("docs", 0, 100); !errors.Is(resp.Err, ErrPullTooOld) {
		t.Fatalf("max=1 since=0: Err=%v, want ErrPullTooOld", resp.Err)
	}

	dup := NewStreamer()
	dup.SetMaxEntriesPerCollection(2)
	dup.Record("docs", walEntryAt(5, "a"))
	dup.Record("docs", walEntryAt(5, "b"))
	dup.Record("docs", walEntryAt(5, "c")) // evicts "a" (clock 5)
	if resp := dup.Pull("docs", 4, 100); !errors.Is(resp.Err, ErrPullTooOld) {
		t.Fatalf("duplicate eviction since=4: Err=%v, want ErrPullTooOld", resp.Err)
	}
	if resp := dup.Pull("docs", 5, 100); resp.Err != nil || len(resp.Entries) != 0 {
		t.Fatalf("duplicate eviction since=5: Err=%v entries=%v, want nil/empty", resp.Err, clocksOf(resp.Entries))
	}

	// PullBlocking on a too-old since returns the sentinel promptly, no wait.
	blocked := make(chan PullResponse, 1)
	go func() { blocked <- s.PullBlocking("docs", 0, 100, time.Hour) }()
	select {
	case resp := <-blocked:
		if !errors.Is(resp.Err, ErrPullTooOld) {
			t.Fatalf("PullBlocking too-old: Err=%v, want ErrPullTooOld", resp.Err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PullBlocking waited despite ErrPullTooOld")
	}
}

func TestStreamerConcurrentReadersWriters(t *testing.T) {
	s := NewStreamer()
	const writers = 4
	const perWriter = 250

	stop := make(chan struct{})
	var bg sync.WaitGroup
	// Readers hammer Pull / PullBlocking / LatestClock (RLock paths,
	// including the pullState fast path once a signal exists).
	for r := 0; r < 3; r++ {
		bg.Add(1)
		go func(r int) {
			defer bg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				since := uint64((r * 977) % 4000)
				_ = s.Pull("docs", since, 64)
				_ = s.PullBlocking("docs", since, 64, time.Millisecond)
				_ = s.LatestClock("docs")
			}
		}(r)
	}
	// Setter toggles between unlimited and a bound above the total count:
	// exercises maxEntries/evictedThrough under the race detector without
	// ever evicting (bound > writers*perWriter).
	bg.Add(1)
	go func() {
		defer bg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			s.SetMaxEntriesPerCollection(0)
			s.SetMaxEntriesPerCollection(writers * perWriter * 2)
			_ = s.MaxEntriesPerCollection()
			time.Sleep(500 * time.Microsecond)
		}
	}()

	var ww sync.WaitGroup
	for w := 0; w < writers; w++ {
		ww.Add(1)
		go func(w int) {
			defer ww.Done()
			base := uint64(w * 1000)
			if w%2 == 0 {
				for i := 0; i < perWriter; i++ {
					s.Record("docs", walEntryAt(base+uint64(i)+1, fmt.Sprintf("w%d-%d", w, i)))
				}
			} else {
				for i := 0; i < perWriter; i += 10 {
					batch := make([]Entry, 0, 10)
					for j := 0; j < 10; j++ {
						batch = append(batch, replicaEntryAt(base+uint64(i+j)+1, fmt.Sprintf("w%d-%d", w, i+j)))
					}
					s.RecordBatch("docs", batch)
				}
			}
		}(w)
	}
	ww.Wait()
	close(stop)
	bg.Wait()

	s.SetMaxEntriesPerCollection(0)
	resp := s.Pull("docs", 0, writers*perWriter+10)
	if resp.Err != nil {
		t.Fatalf("final pull Err=%v", resp.Err)
	}
	if len(resp.Entries) != writers*perWriter {
		t.Fatalf("final pull got %d entries, want %d", len(resp.Entries), writers*perWriter)
	}
	clocks := clocksOf(resp.Entries)
	for i := 1; i < len(clocks); i++ {
		if clocks[i] <= clocks[i-1] {
			t.Fatalf("clocks not strictly increasing (unique clocks) at %d: %d <= %d", i, clocks[i], clocks[i-1])
		}
	}
	if s.LatestClock("docs") != 3250 {
		t.Fatalf("LatestClock=%d, want 3250", s.LatestClock("docs"))
	}
}

type failingStreamPuller struct {
	returned chan struct{}
	once     sync.Once
}

func (*failingStreamPuller) PullEntries(PullRequest) (PullResponse, error) {
	return PullResponse{}, nil
}
func (*failingStreamPuller) PullSnapshot(SnapshotRequest) (SnapshotResponse, error) {
	return SnapshotResponse{}, nil
}
func (p *failingStreamPuller) StreamEntries(context.Context, PullRequest, func(PullResponse) error) error {
	p.once.Do(func() { close(p.returned) })
	return errors.New("stream unavailable")
}

// Stop during the streamLoop retry delay must return promptly (the timer
// select wakes on stopCh) instead of sleeping through the full 250ms.
func TestFollowerStopDuringStreamRetryIsImmediate(t *testing.T) {
	puller := &failingStreamPuller{returned: make(chan struct{})}
	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		Applier:    &mockApplier{},
		Puller:     puller,
		Interval:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	follower.Start()
	<-puller.returned // streamLoop is entering its retry wait (~250ms)
	start := time.Now()
	follower.Stop()
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("Stop took %v during stream retry delay, want <<250ms", elapsed)
	}
}

func TestFollowerPullTooOldPropagates(t *testing.T) {
	s := NewStreamer()
	s.SetMaxEntriesPerCollection(2)
	for i := uint64(1); i <= 4; i++ {
		s.Record("docs", walEntryAt(i, "v"))
	}
	applier := &mockApplier{}
	lagging, err := NewFollower(FollowerConfig{
		Collection: "docs",
		LastClock:  0,
		Applier:    applier,
		Puller:     &mockPuller{streamer: s},
		Interval:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := lagging.pullOnce(""); !errors.Is(err, ErrPullTooOld) {
		t.Fatalf("pullOnce err=%v, want ErrPullTooOld", err)
	}
	if applier.entryCount() != 0 {
		t.Fatalf("applied %d entries despite too-old pull, want 0", applier.entryCount())
	}
	if lagging.LastClock() != 0 {
		t.Fatalf("LastClock advanced to %d past evicted gap, want 0", lagging.LastClock())
	}

	// A follower exactly at the eviction boundary applies the retained tail.
	caught, err := NewFollower(FollowerConfig{
		Collection: "docs",
		LastClock:  2,
		Applier:    applier,
		Puller:     &mockPuller{streamer: s},
		Interval:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := caught.pullOnce(""); err != nil {
		t.Fatal(err)
	}
	if applier.entryCount() != 2 || caught.LastClock() != 4 {
		t.Fatalf("boundary follower: applied=%d clock=%d, want 2/4", applier.entryCount(), caught.LastClock())
	}
}

// Double Stop must be a no-op rather than closing stopCh twice (panic).
func TestFollowerDoubleStopNoPanic(t *testing.T) {
	s := NewStreamer()
	s.Record("docs", walEntryAt(1, "v"))
	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		Applier:    &mockApplier{},
		Puller:     &mockPuller{streamer: s},
		Interval:   10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	follower.Start()
	follower.Stop()
	follower.Stop()
}

// Cancelling the context must wake a PullBlockingContext well before wait.
func TestPullBlockingContextCancelWakesUp(t *testing.T) {
	s := NewStreamer()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan PullResponse, 1)
	go func() {
		done <- s.PullBlockingContext(ctx, "docs", 0, 10, time.Hour)
	}()
	time.Sleep(20 * time.Millisecond)
	start := time.Now()
	cancel()
	select {
	case resp := <-done:
		if len(resp.Entries) != 0 {
			t.Fatalf("got %d entries after cancel, want 0", len(resp.Entries))
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("cancel took %v to wake, want prompt", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PullBlockingContext did not return after cancel")
	}
}

// LatestClock is tracked per collection: writes to one collection must not
// affect another, and unknown collections report 0.
func TestStreamerLatestClockPerCollection(t *testing.T) {
	s := NewStreamer()
	s.Record("a", walEntryAt(7, "x"))
	s.Record("b", walEntryAt(3, "y"))
	s.Record("a", walEntryAt(9, "z"))
	if got := s.LatestClock("a"); got != 9 {
		t.Fatalf("LatestClock(a)=%d, want 9", got)
	}
	if got := s.LatestClock("b"); got != 3 {
		t.Fatalf("LatestClock(b)=%d, want 3", got)
	}
	if got := s.LatestClock("missing"); got != 0 {
		t.Fatalf("LatestClock(missing)=%d, want 0", got)
	}
}

// A too-old pull surfaced through PullEntries must make the follower fall
// back to CatchUp (snapshot) automatically in the stream path.
type snapshotCountingPuller struct {
	streamer  *Streamer
	snap      SnapshotData
	snapCalls int
	mu        sync.Mutex
}

func (p *snapshotCountingPuller) PullEntries(req PullRequest) (PullResponse, error) {
	return p.streamer.Pull(req.Collection, req.SinceClock, req.MaxEntries), nil
}

func (p *snapshotCountingPuller) PullSnapshot(req SnapshotRequest) (SnapshotResponse, error) {
	p.mu.Lock()
	p.snapCalls++
	p.mu.Unlock()
	return SnapshotResponse{Data: p.snap}, nil
}

func (p *snapshotCountingPuller) StreamEntries(ctx context.Context, req PullRequest, handle func(PullResponse) error) error {
	resp := p.streamer.Pull(req.Collection, req.SinceClock, req.MaxEntries)
	if err := handle(resp); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestFollowerPullTooOldAutoCatchUp(t *testing.T) {
	s := NewStreamer()
	s.SetMaxEntriesPerCollection(2)
	for i := uint64(1); i <= 4; i++ {
		s.Record("docs", walEntryAt(i, "v"))
	}
	puller := &snapshotCountingPuller{
		streamer: s,
		snap:     SnapshotData{Collection: "docs", MaxLamport: 4},
	}
	follower, err := NewFollower(FollowerConfig{
		Collection: "docs",
		LastClock:  0,
		Applier:    &mockApplier{},
		Puller:     puller,
		Interval:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	follower.Start()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := follower.Stats()
		if st.CatchUps >= 1 && follower.LastClock() == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("auto CatchUp did not happen: stats=%+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}
	follower.Stop()
	st := follower.Stats()
	if st.TooOld == 0 {
		t.Fatalf("TooOld=0, want >=1")
	}
	puller.mu.Lock()
	defer puller.mu.Unlock()
	if puller.snapCalls < 1 {
		t.Fatalf("snapshot calls=%d, want >=1", puller.snapCalls)
	}
}
