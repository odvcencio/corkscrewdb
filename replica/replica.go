package replica

import (
	"context"
	"errors"
	"math/rand"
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
//
// Locking: the map lock s.mu is held only to look up or insert a
// collection's state. All per-collection data is guarded by that
// collection's own lock, so writers to one collection never block readers
// of another.
type Streamer struct {
	mu    sync.Mutex
	colls map[string]*collState
	// maxEntries bounds retained entries per collection; 0 = unlimited.
	// Guarded by s.mu (read by trimming under each collection lock via
	// MaxEntriesPerCollection-style snapshots).
	maxEntries int
}

// collState is one collection's replication state. Guarded by mu.
type collState struct {
	mu      sync.RWMutex
	entries []Entry       // sorted ascending by LamportClock
	signal  chan struct{} // closed and replaced on every write; nil until first waiter/write
	// evictedThrough is the highest LamportClock ever evicted by retention
	// trimming. A pull with sinceClock < evictedThrough has missed entries
	// and is too old.
	evictedThrough uint64
}

// NewStreamer creates a new replication streamer.
func NewStreamer() *Streamer {
	return &Streamer{colls: make(map[string]*collState)}
}

// getColl returns the state for collection, creating it when create is set.
// The map lock is held only for the lookup/insert.
func (s *Streamer) getColl(collection string, create bool) *collState {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.colls[collection]
	if c == nil && create {
		c = &collState{}
		s.colls[collection] = c
	}
	return c
}

// allColls returns a snapshot of all collection states. The map lock is
// released before the caller locks any collection.
func (s *Streamer) allColls() []*collState {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*collState, 0, len(s.colls))
	for _, c := range s.colls {
		out = append(out, c)
	}
	return out
}

func (s *Streamer) retention() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxEntries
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
	s.maxEntries = max
	s.mu.Unlock()
	if max == 0 {
		return
	}
	for _, c := range s.allColls() {
		c.mu.Lock()
		trimLocked(c, max)
		c.mu.Unlock()
	}
}

// MaxEntriesPerCollection returns the current per-collection retention
// bound (0 = unlimited).
func (s *Streamer) MaxEntriesPerCollection() int {
	return s.retention()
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

// trimLocked evicts oldest entries beyond max. Caller holds c.mu (write).
// Evicted slots are zeroed so their payloads can be GC'd; reslicing keeps
// trimming O(excess) amortized. Evicted clocks are remembered in
// evictedThrough for ErrPullTooOld detection.
func trimLocked(c *collState, max int) {
	if max <= 0 || len(c.entries) <= max {
		return
	}
	excess := len(c.entries) - max
	// Sorted ascending: entries[excess-1] is the highest evicted clock.
	if last := c.entries[excess-1].LamportClock; last > c.evictedThrough {
		c.evictedThrough = last
	}
	for i := 0; i < excess; i++ {
		c.entries[i] = Entry{}
	}
	c.entries = c.entries[excess:]
}

// wakeLocked closes the current signal channel and installs a fresh one
// for the next waiters. Caller holds c.mu (write).
func (c *collState) wakeLocked() {
	if c.signal != nil {
		close(c.signal)
	}
	c.signal = make(chan struct{})
}

// signalLocked returns the current signal channel, creating it if needed.
// Caller holds c.mu for writing.
func (c *collState) signalLocked() chan struct{} {
	if c.signal == nil {
		c.signal = make(chan struct{})
	}
	return c.signal
}

// Record adds a WAL entry to the streamer's buffer for a collection.
func (s *Streamer) Record(collection string, walEntry walpkg.Entry) {
	s.RecordBatch(collection, []Entry{{Entry: walEntry}})
}

// RecordBatch adds entries to the streamer's buffer for a collection and
// wakes waiting followers exactly once, after the whole batch is visible.
// An empty batch is a no-op (no wake).
func (s *Streamer) RecordBatch(collection string, entries []Entry) {
	if len(entries) == 0 {
		return
	}
	c := s.getColl(collection, true)
	max := s.retention()
	c.mu.Lock()
	defer c.mu.Unlock()
	if entriesNonDecreasing(entries) && (len(c.entries) == 0 || entries[0].LamportClock >= c.entries[len(c.entries)-1].LamportClock) {
		c.entries = append(c.entries, entries...)
	} else {
		for _, e := range entries {
			c.entries = insertSorted(c.entries, e)
		}
	}
	trimLocked(c, max)
	c.wakeLocked()
}

// Pull returns entries for a collection after sinceClock, up to maxEntries.
func (s *Streamer) Pull(collection string, sinceClock uint64, maxEntries int) PullResponse {
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	c := s.getColl(collection, false)
	if c == nil {
		return PullResponse{}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return pullLocked(c, sinceClock, maxEntries)
}

// PullBlocking waits up to wait for new entries after sinceClock.
// A too-old pull (ErrPullTooOld) returns immediately instead of waiting:
// no future Record can fill an evicted gap.
func (s *Streamer) PullBlocking(collection string, sinceClock uint64, maxEntries int, wait time.Duration) PullResponse {
	return s.PullBlockingContext(context.Background(), collection, sinceClock, maxEntries, wait)
}

// PullBlockingContext is PullBlocking that also returns immediately when
// ctx is cancelled (e.g. on follower shutdown), so a stopping stream never
// sleeps through the full wait.
func (s *Streamer) PullBlockingContext(ctx context.Context, collection string, sinceClock uint64, maxEntries int, wait time.Duration) PullResponse {
	resp, ch := s.pullState(collection, sinceClock, maxEntries)
	if len(resp.Entries) > 0 || wait <= 0 || resp.Err != nil {
		return resp
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ch:
		return s.Pull(collection, sinceClock, maxEntries)
	case <-ctx.Done():
		return PullResponse{LatestClock: s.LatestClock(collection)}
	case <-timer.C:
		return PullResponse{LatestClock: s.LatestClock(collection)}
	}
}

// pullState returns the current pull response together with the signal
// channel that the next write to the collection will close.
func (s *Streamer) pullState(collection string, sinceClock uint64, maxEntries int) (PullResponse, chan struct{}) {
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	c := s.getColl(collection, true)
	c.mu.Lock()
	defer c.mu.Unlock()
	return pullLocked(c, sinceClock, maxEntries), c.signalLocked()
}

func pullLocked(c *collState, sinceClock uint64, maxEntries int) PullResponse {
	all := c.entries
	if len(all) == 0 {
		if c.evictedThrough > sinceClock {
			return PullResponse{LatestClock: c.evictedThrough, Err: ErrPullTooOld, TooOld: true}
		}
		return PullResponse{}
	}

	// Retention gap: entries after sinceClock were evicted, so serving
	// the retained tail would silently skip unseen entries. Report the
	// sentinel (with the newest retained clock) so the caller snapshots.
	if c.evictedThrough > sinceClock {
		return PullResponse{
			LatestClock: all[len(all)-1].LamportClock,
			Err:         ErrPullTooOld,
			TooOld:      true,
		}
	}

	// Binary search (O(log N)) for the first entry after sinceClock.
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
	c := s.getColl(collection, false)
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.entries) == 0 {
		return 0
	}
	return c.entries[len(c.entries)-1].LamportClock
}

// Follower polls a remote primary for new WAL entries and applies them locally.
type Follower struct {
	mu          sync.Mutex
	collection  string
	lastClock   uint64
	applier     Applier
	puller      Puller
	interval    time.Duration
	stopCh      chan struct{}
	doneCh      chan struct{}
	running     bool
	stopOnce    sync.Once
	tooOld      uint64
	catchUps    uint64
	catchUpErrs uint64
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
	f.stopOnce.Do(func() { close(f.stopCh) })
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
		if errors.Is(err, ErrPullTooOld) {
			// The gap was evicted from the primary's retained window; fall
			// back to a snapshot catch-up with jittered exponential backoff.
			f.recordTooOld()
			if !f.catchUpWithBackoff(streamer) {
				return
			}
			continue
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

// FollowerStats is a point-in-time view of a follower's replication state.
type FollowerStats struct {
	Collection  string
	LastClock   uint64
	TooOld      uint64 // ErrPullTooOld observations
	CatchUps    uint64 // successful snapshot catch-ups triggered by TooOld
	CatchUpErrs uint64 // failed catch-up attempts
}

// Stats returns a snapshot of the follower's counters.
func (f *Follower) Stats() FollowerStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return FollowerStats{
		Collection:  f.collection,
		LastClock:   f.lastClock,
		TooOld:      f.tooOld,
		CatchUps:    f.catchUps,
		CatchUpErrs: f.catchUpErrs,
	}
}

func (f *Follower) recordTooOld() {
	f.mu.Lock()
	f.tooOld++
	f.mu.Unlock()
}

// catchUpWithBackoff performs CatchUp after ErrPullTooOld, retrying with
// jittered exponential backoff until success or Stop. It returns false if
// the follower was stopped.
func (f *Follower) catchUpWithBackoff(_ StreamPuller) bool {
	const (
		baseDelay = 50 * time.Millisecond
		maxDelay  = 2 * time.Second
	)
	delay := baseDelay
	for {
		if f.stopped() {
			return false
		}
		err := f.CatchUp("")
		if err == nil {
			f.mu.Lock()
			f.catchUps++
			f.mu.Unlock()
			return true
		}
		f.mu.Lock()
		f.catchUpErrs++
		f.mu.Unlock()
		// Jitter in [delay/2, delay) to avoid synchronized retries.
		wait := delay/2 + time.Duration(rand.Int63n(int64(delay/2)+1))
		timer := time.NewTimer(wait)
		select {
		case <-f.stopCh:
			timer.Stop()
			return false
		case <-timer.C:
		}
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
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
