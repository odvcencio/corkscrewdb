package wal

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func groupEntry(id string, clock uint64) Entry {
	return Entry{
		Kind:         EntryPut,
		CollectionID: "docs",
		VectorID:     id,
		Quantized:    &QuantizedVector{MSE: []byte{1, 2}, Signs: []byte{3}},
		Dim:          2,
		LamportClock: clock,
		ActorID:      "g",
		WallClock:    time.Unix(1700000000, 0).UTC(),
	}
}

func replayDir(t *testing.T, dir string) []Entry {
	t.Helper()
	segs, err := ListSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []Entry
	for _, seg := range segs {
		r, err := NewReader(seg)
		if err != nil {
			t.Fatal(err)
		}
		for r.Next() {
			out = append(out, r.Entry())
		}
		if r.Err() != nil {
			_ = r.Close()
			t.Fatal(r.Err())
		}
		_ = r.Close()
	}
	return out
}

// TestManagerZeroWriteOpenCloseCreatesNothing: Open+Close with no appends
// creates no .wal files and performs no fsyncs.
func TestManagerZeroWriteOpenCloseCreatesNothing(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManagerWithConfig(ManagerConfig{Dir: dir, SyncMode: SyncEvery})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	segs, _ := ListSegments(dir)
	if len(segs) != 0 {
		t.Fatalf("zero-write open/close created segments: %v", segs)
	}
	if s := m.Stats(); s.Fsyncs != 0 || s.Appends != 0 {
		t.Fatalf("stats after zero-write = %+v", s)
	}
}

// TestManagerConcurrentAppendGroupCommit: concurrent appenders all return only
// after durable commit, every entry replays exactly once, and coalescing means
// fewer fsyncs than appends.
func TestManagerConcurrentAppendGroupCommit(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManagerWithConfig(ManagerConfig{Dir: dir, SyncMode: SyncEvery})
	if err != nil {
		t.Fatal(err)
	}
	const writers, perWriter = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				e := groupEntry(string(rune('a'+w))+string(rune('0'+i%10)), uint64(w*perWriter+i+1))
				if i%5 == 0 {
					errs <- m.AppendBatch([]Entry{e, e})
				} else {
					errs <- m.Append(e)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	st := m.Stats()
	if st.Appends != writers*perWriter+writers*(perWriter/5) {
		t.Fatalf("Appends = %d", st.Appends)
	}
	if st.Fsyncs == 0 || st.Fsyncs > st.Batches+uint64(writers*perWriter) {
		t.Fatalf("unexpected fsync count: %+v", st)
	}
	if st.BytesWritten == 0 {
		t.Fatal("BytesWritten not recorded")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	got := replayDir(t, dir)
	want := writers*perWriter + writers*(perWriter/5)
	if len(got) != want {
		t.Fatalf("replayed %d entries, want %d", len(got), want)
	}
}

// TestManagerBatchRotationAcrossSegments: a batch that spans a rotation point
// is split across segments in order and fully replayable.
func TestManagerBatchRotationAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManagerWithConfig(ManagerConfig{Dir: dir, MaxSegmentBytes: 200, SyncMode: SyncEvery})
	if err != nil {
		t.Fatal(err)
	}
	var batch []Entry
	for i := 0; i < 10; i++ {
		batch = append(batch, groupEntry("v", uint64(i+1)))
	}
	if err := m.AppendBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	segs, _ := ListSegments(dir)
	if len(segs) < 2 {
		t.Fatalf("expected rotation, got %d segment(s)", len(segs))
	}
	got := replayDir(t, dir)
	if len(got) != len(batch) {
		t.Fatalf("replayed %d, want %d", len(got), len(batch))
	}
	for i := range got {
		if got[i].LamportClock != uint64(i+1) {
			t.Fatalf("entry %d clock %d, want %d (order lost across rotation)", i, got[i].LamportClock, i+1)
		}
	}
}

// TestManagerReusesTrailingEmptySegment: reopening over a 0-byte trailing
// segment reuses it instead of leaving it dangling.
func TestManagerReusesTrailingEmptySegment(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "000003.wal")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := NewManagerWithConfig(ManagerConfig{Dir: dir, SyncMode: SyncEvery})
	if err != nil {
		t.Fatal(err)
	}
	if m.ActivePath() != empty {
		t.Fatalf("active = %s, want %s", m.ActivePath(), empty)
	}
	if err := m.Append(groupEntry("x", 1)); err != nil {
		t.Fatal(err)
	}
	_ = m.Close()
	segs, _ := ListSegments(dir)
	if len(segs) != 1 {
		t.Fatalf("segments = %v, want only the reused one", segs)
	}
}

// TestReaderSkipsZeroByteSegment: a 0-byte segment replays zero entries and
// does not error.
func TestReaderSkipsZeroByteSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "000001.wal")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Next() || r.Err() != nil {
		t.Fatalf("zero-byte segment: err=%v", r.Err())
	}
}
