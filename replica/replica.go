package replica

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	walpkg "m31labs.dev/corkscrewdb/wal"
)

// Entry is a WAL entry enriched with replication metadata.
type Entry struct {
	walpkg.Entry
}

// SnapshotData is the full state of one collection for catch-up replication.
type SnapshotData struct {
	Collection    string
	BitWidth      int
	Seed          int64
	Dim           int
	MaxLamport    uint64
	RawStore      bool // mirrors the primary's WithoutRawStore choice
	SparseEnabled bool // mirrors the primary's WithSparse choice (hybrid)
	Entries       []VersionRecord
}

// VersionRecord is one vector ID with its full version history.
type VersionRecord struct {
	ID       string
	Versions []VersionEntry
}

// VersionEntry is a single version in a record's history (WAL v5 payload).
type VersionEntry struct {
	Quantized    *walpkg.QuantizedVector // codes; nil for sparse-only / tombstone
	Dim          int
	RawHash      []byte // 32-byte blake3 ref, empty iff WithoutRawStore
	Sparse       *walpkg.SparseBlock
	Children     []walpkg.ChildVector
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
	Tombstone    bool
}

// PullRequest asks for WAL entries after a given Lamport clock.
type PullRequest struct {
	Token      string
	Collection string
	SinceClock uint64
	MaxEntries int
}

// PullResponse carries WAL entries from a primary to a follower.
type PullResponse struct {
	Entries     []Entry
	LatestClock uint64
	HasMore     bool
	// Err is non-nil when the pull cannot be served from the retained
	// window (see ErrPullTooOld). When Err is set, Entries is empty and
	// callers should fall back to a snapshot (Follower.CatchUp) rather
	// than applying a partial tail. Backward compatible: nil on success.
	Err error
	// TooOld mirrors errors.Is(Err, ErrPullTooOld) for callers that prefer
	// a plain boolean check.
	TooOld bool
}

// ErrPullTooOld indicates a pull whose SinceClock predates the streamer's
// retained window: entries the follower has not yet applied were evicted
// by SetMaxEntriesPerCollection, so the gap cannot be served incrementally
// and a snapshot catch-up is required. It is never returned when retention
// is unlimited (the default).
var ErrPullTooOld = errors.New("replica: pull too old: entries evicted, snapshot required")

// SnapshotRequest asks for a full collection snapshot.
type SnapshotRequest struct {
	Token      string
	Collection string
}

// SnapshotResponse carries a full collection state for catch-up.
type SnapshotResponse struct {
	Data SnapshotData
}

// Applier is the interface a DB/Collection must implement to receive replicated entries.
type Applier interface {
	ApplyReplicatedEntry(collection string, entry Entry) error
	ApplySnapshot(data SnapshotData) error
}

// Streamer reads WAL entries from a collection's history for replication.
// Entries per collection are kept sorted by LamportClock ascending
// (stable for equal clocks); see insertSorted.
type Streamer struct {
	mu      sync.RWMutex
	entries map[string][]Entry // collection -> sorted entries
	signals map[string]chan struct{}
	// maxEntries bounds retained entries per collection; 0 = unlimited.
	// Guarded by mu.
	maxEntries int
	// evictedThrough[collection] is the highest LamportClock ever evicted
	// from that collection by retention trimming. A pull with
	// sinceClock < evictedThrough has missed entries and is too old.
	// Guarded by mu.
	evictedThrough map[string]uint64
}

// NewStreamer creates a new replication streamer.
func NewStreamer() *Streamer {
	return &Streamer{
		entries:        make(map[string][]Entry),
		signals:        make(map[string]chan struct{}),
		evictedThrough: make(map[string]uint64),
	}
}

// SetMaxEntriesPerCollection bounds how many entries are retained per
// collection. A max <= 0 means unlimited (the default, backward
// compatible). When set, the oldest entries are evicted (on Record,
// RecordBatch and immediately for already-buffered collections) and a
// subsequent Pull whose sinceClock predates the retained window reports
// ErrPullTooOld instead of silently skipping the evicted gap.
func (s *Streamer) SetMaxEntriesPerCollection(max int) {
	if max < 0 {
		max = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxEntries = max
	if max == 0 {
		return
	}
	for collection := range s.entries {
		s.trimLocked(collection)
	}
}

// MaxEntriesPerCollection returns the current per-collection retention
// bound (0 = unlimited).
func (s *Streamer) MaxEntriesPerCollection() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxEntries
}

// insertSorted inserts e into all (sorted ascending by LamportClock)
// preserving order. Fast path: O(1) append when e is not older than the
// last entry (the common in-order case). Otherwise binary-searches for
// the first entry with a strictly greater clock so equal-clock entries
// stay in insertion (stable) order, then shifts the tail once.
func insertSorted(all []Entry, e Entry) []Entry {
	if len(all) == 0 || e.LamportClock >= all[len(all)-1].LamportClock {
		return append(all, e)
	}
	idx := sort.Search(len(all), func(i int) bool {
		return all[i].LamportClock > e.LamportClock
	})
	all = append(all, Entry{})
	copy(all[idx+1:], all[idx:])
	all[idx] = e
	return all
}

func entriesNonDecreasing(entries []Entry) bool {
	for i := 1; i < len(entries); i++ {
		if entries[i].LamportClock < entries[i-1].LamportClock {
			return false
		}
	}
	return true
}

// trimLocked evicts oldest entries beyond maxEntries. Caller holds mu
// (write). Evicted slots are zeroed so their payloads can be GC'd; each
// entry is zeroed exactly once, and reslicing keeps trimming O(excess)
// amortized rather than O(retained) per Record. Evicted clocks are
// remembered in evictedThrough for ErrPullTooOld detection.
func (s *Streamer) trimLocked(collection string) {
	if s.maxEntries <= 0 {
		return
	}
	all := s.entries[collection]
	if len(all) <= s.maxEntries {
		return
	}
	excess := len(all) - s.maxEntries
	if s.evictedThrough == nil {
		s.evictedThrough = make(map[string]uint64)
	}
	// Sorted ascending: all[excess-1] is the highest evicted clock.
	if last := all[excess-1].LamportClock; last > s.evictedThrough[collection] {
		s.evictedThrough[collection] = last
	}
	for i := 0; i < excess; i++ {
		all[i] = Entry{}
	}
	s.entries[collection] = all[excess:]
}

// wakeLocked closes the current signal channel for collection and
// installs a fresh one for the next waiters. Caller holds mu (write).
func (s *Streamer) wakeLocked(collection string) {
	ch := s.signalLocked(collection)
	close(ch)
	s.signals[collection] = make(chan struct{})
}

// Record adds a WAL entry to the streamer's buffer for a collection.
func (s *Streamer) Record(collection string, walEntry walpkg.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[collection] = insertSorted(s.entries[collection], Entry{Entry: walEntry})
	s.trimLocked(collection)
	s.wakeLocked(collection)
}

// RecordBatch adds entries to the streamer's buffer for a collection and
// wakes waiting followers exactly once, after the whole batch is visible,
// instead of once per entry. An empty batch is a no-op (no wake). The
// sorted invariant is preserved: a non-decreasing batch that follows the
// current tail is appended in O(len(entries)); otherwise each entry is
// binary-search inserted (see insertSorted).
func (s *Streamer) RecordBatch(collection string, entries []Entry) {
	if len(entries) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	all := s.entries[collection]
	if entriesNonDecreasing(entries) && (len(all) == 0 || entries[0].LamportClock >= all[len(all)-1].LamportClock) {
		all = append(all, entries...)
	} else {
		for _, e := range entries {
			all = insertSorted(all, e)
		}
	}
	s.entries[collection] = all
	s.trimLocked(collection)
	s.wakeLocked(collection)
}

// Pull returns entries for a collection after sinceClock, up to maxEntries.
func (s *Streamer) Pull(collection string, sinceClock uint64, maxEntries int) PullResponse {
	if maxEntries <= 0 {
		maxEntries = 1000
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pullLocked(collection, sinceClock, maxEntries)
}

// PullBlocking waits up to wait for new entries after sinceClock.
// A too-old pull (ErrPullTooOld) returns immediately instead of waiting:
// no future Record can fill an evicted gap.
func (s *Streamer) PullBlocking(collection string, sinceClock uint64, maxEntries int, wait time.Duration) PullResponse {
	resp, ch := s.pullState(collection, sinceClock, maxEntries)
	if len(resp.Entries) > 0 || wait <= 0 || resp.Err != nil {
		return resp
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ch:
		return s.Pull(collection, sinceClock, maxEntries)
	case <-timer.C:
		return PullResponse{LatestClock: s.LatestClock(collection)}
	}
}

func (s *Streamer) pullState(collection string, sinceClock uint64, maxEntries int) (PullResponse, chan struct{}) {
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	// Fast path: a signal channel already exists (the common case once any
	// follower or Record has touched this collection), so a read lock
	// suffices for both the snapshot and the channel. Concurrent
	// followers then share RLock instead of serializing on the write lock.
	// The channel cannot be closed/replaced while RLock is held (Record
	// needs the write lock), and after we release it a pending Record
	// simply closes the channel we returned, waking the waiter.
	s.mu.RLock()
	if ch, ok := s.signals[collection]; ok && ch != nil {
		resp := s.pullLocked(collection, sinceClock, maxEntries)
		s.mu.RUnlock()
		return resp, ch
	}
	s.mu.RUnlock()
	// Slow path: first waiter for this collection; take the write lock
	// only to create the signal channel.
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pullLocked(collection, sinceClock, maxEntries), s.signalLocked(collection)
}

// signalLocked returns the current signal channel, creating it if
// needed. Caller must hold mu for writing (it may mutate the map).
func (s *Streamer) signalLocked(collection string) chan struct{} {
	if s.signals == nil {
		s.signals = make(map[string]chan struct{})
	}
	ch := s.signals[collection]
	if ch == nil {
		ch = make(chan struct{})
		s.signals[collection] = ch
	}
	return ch
}

func (s *Streamer) pullLocked(collection string, sinceClock uint64, maxEntries int) PullResponse {
	all := s.entries[collection]
	if len(all) == 0 {
		if s.evictedThrough[collection] > sinceClock {
			return PullResponse{LatestClock: s.evictedThrough[collection], Err: ErrPullTooOld, TooOld: true}
		}
		return PullResponse{}
	}

	// Retention gap: entries after sinceClock were evicted, so serving
	// the retained tail would silently skip unseen entries. Report the
	// sentinel (with the newest retained clock) so the caller snapshots.
	if s.evictedThrough[collection] > sinceClock {
		return PullResponse{
			LatestClock: all[len(all)-1].LamportClock,
			Err:         ErrPullTooOld,
			TooOld:      true,
		}
	}

	// Binary search (O(log N)) for the first entry after sinceClock.
	// Invariant: all is sorted ascending by LamportClock (insertSorted).
	start := sort.Search(len(all), func(i int) bool {
		return all[i].LamportClock > sinceClock
	})
	if start >= len(all) {
		return PullResponse{LatestClock: all[len(all)-1].LamportClock}
	}

	end := start + maxEntries
	hasMore := false
	if end > len(all) {
		end = len(all)
	} else if end < len(all) {
		hasMore = true
	}

	result := make([]Entry, end-start)
	copy(result, all[start:end])
	return PullResponse{
		Entries:     result,
		LatestClock: result[len(result)-1].LamportClock,
		HasMore:     hasMore,
	}
}

// LatestClock returns the highest Lamport clock seen for a collection.
func (s *Streamer) LatestClock(collection string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.entries[collection]
	if len(all) == 0 {
		return 0
	}
	return all[len(all)-1].LamportClock
}

// Follower polls a remote primary for new WAL entries and applies them locally.
type Follower struct {
	mu         sync.Mutex
	collection string
	lastClock  uint64
	applier    Applier
	puller     Puller
	interval   time.Duration
	stopCh     chan struct{}
	doneCh     chan struct{}
	running    bool
}

// Puller is the interface for pulling entries from a remote primary.
type Puller interface {
	PullEntries(req PullRequest) (PullResponse, error)
	PullSnapshot(req SnapshotRequest) (SnapshotResponse, error)
}

// StreamPuller provides continuous replication updates when available.
type StreamPuller interface {
	Puller
	StreamEntries(ctx context.Context, req PullRequest, handle func(PullResponse) error) error
}

// FollowerConfig configures a replication follower.
type FollowerConfig struct {
	Collection string
	LastClock  uint64
	Applier    Applier
	Puller     Puller
	Interval   time.Duration
}

// NewFollower creates a replication follower that polls for new entries.
func NewFollower(cfg FollowerConfig) (*Follower, error) {
	if cfg.Collection == "" {
		return nil, errors.New("replica: collection is required")
	}
	if cfg.Applier == nil {
		return nil, errors.New("replica: applier is required")
	}
	if cfg.Puller == nil {
		return nil, errors.New("replica: puller is required")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 500 * time.Millisecond
	}
	return &Follower{
		collection: cfg.Collection,
		lastClock:  cfg.LastClock,
		applier:    cfg.Applier,
		puller:     cfg.Puller,
		interval:   cfg.Interval,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}, nil
}

// Start begins the polling loop in a goroutine.
func (f *Follower) Start() {
	f.mu.Lock()
	if f.running {
		f.mu.Unlock()
		return
	}
	f.running = true
	f.mu.Unlock()
	go f.loop()
}

// Stop halts the polling loop and waits for it to finish.
func (f *Follower) Stop() {
	f.mu.Lock()
	if !f.running {
		f.mu.Unlock()
		return
	}
	f.mu.Unlock()
	close(f.stopCh)
	<-f.doneCh
}

// CatchUp performs a one-time snapshot + WAL tail catch-up.
func (f *Follower) CatchUp(token string) error {
	resp, err := f.puller.PullSnapshot(SnapshotRequest{
		Token:      token,
		Collection: f.collection,
	})
	if err != nil {
		return err
	}
	if err := f.applier.ApplySnapshot(resp.Data); err != nil {
		return err
	}
	f.mu.Lock()
	f.lastClock = resp.Data.MaxLamport
	f.mu.Unlock()
	return f.pullOnce(token)
}

// LastClock returns the follower's last applied Lamport clock.
func (f *Follower) LastClock() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastClock
}

func (f *Follower) loop() {
	defer close(f.doneCh)
	if streamer, ok := f.puller.(StreamPuller); ok {
		f.streamLoop(streamer)
		return
	}
	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()
	for {
		select {
		case <-f.stopCh:
			return
		case <-ticker.C:
			_ = f.pullOnce("")
		}
	}
}

func (f *Follower) streamLoop(streamer StreamPuller) {
	const retryDelay = 250 * time.Millisecond
	for {
		if f.stopped() {
			return
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancelDone := make(chan struct{})
		go func() {
			select {
			case <-f.stopCh:
				cancel()
			case <-cancelDone:
			}
		}()

		err := streamer.StreamEntries(ctx, PullRequest{
			Collection: f.collection,
			SinceClock: f.LastClock(),
			MaxEntries: 1000,
		}, f.applyPullResponse)
		close(cancelDone)
		cancel()

		if f.stopped() {
			return
		}
		if errors.Is(err, context.Canceled) {
			return
		}
		// Retry after a delay, but wake immediately on Stop instead of
		// sleeping through the full retryDelay (time.Sleep could not be
		// interrupted, delaying Stop by up to retryDelay).
		timer := time.NewTimer(retryDelay)
		select {
		case <-f.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (f *Follower) stopped() bool {
	select {
	case <-f.stopCh:
		return true
	default:
		return false
	}
}

func (f *Follower) applyPullResponse(resp PullResponse) error {
	// A too-old pull must not apply a partial tail or advance the clock
	// past the evicted gap; surface the sentinel so the caller can fall
	// back to CatchUp (snapshot) instead.
	if resp.Err != nil {
		return resp.Err
	}
	if resp.TooOld {
		return ErrPullTooOld
	}
	for _, entry := range resp.Entries {
		if err := f.applier.ApplyReplicatedEntry(f.collection, entry); err != nil {
			return err
		}
	}
	if resp.LatestClock != 0 {
		f.mu.Lock()
		if resp.LatestClock > f.lastClock {
			f.lastClock = resp.LatestClock
		}
		f.mu.Unlock()
	}
	return nil
}

func (f *Follower) pullOnce(token string) error {
	f.mu.Lock()
	clock := f.lastClock
	f.mu.Unlock()

	for {
		resp, err := f.puller.PullEntries(PullRequest{
			Token:      token,
			Collection: f.collection,
			SinceClock: clock,
			MaxEntries: 1000,
		})
		if err != nil {
			return err
		}
		if err := f.applyPullResponse(resp); err != nil {
			return err
		}
		if resp.LatestClock > clock {
			clock = resp.LatestClock
		}
		if !resp.HasMore {
			break
		}
	}
	return nil
}
