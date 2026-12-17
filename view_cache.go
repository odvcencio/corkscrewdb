package corkscrewdb

import (
	"container/list"
	"sync"
)

const viewCacheSize = 8

// viewEntry is one cached point-in-time view, keyed by the view's
// maxLamport cutoff. Alongside the flat index it may carry the view's
// already-built BM25/sparse/Matryoshka scaffolding and a shallow copy of
// the visible history, so an At() cache hit can assemble a CollectionView
// in O(1) instead of rebuilding those structures by scanning history.
//
// Cached auxiliary values are optional (nil when absent, e.g. entries
// stored through the legacy put) and must be treated as immutable by
// callers: history and sparseSet are shallow (the maps and their slices /
// *SparseVector values are shared with the cache and must never be
// mutated or appended to through a returned entry).
type viewEntry struct {
	clock uint64
	index *index
	dim   int

	bm25       *bm25Index
	sparseSet  map[string]*SparseVector
	matryoshka *matryoshkaIndex
	history    map[string][]Version
}

// viewLRU memoizes recently built point-in-time view indices keyed by the view's
// maxLamport cutoff. Historical views (clock < the live head) are immutable and
// stay valid; the live-head key is invalidated when a write advances the clock.
type viewLRU struct {
	mu    sync.Mutex
	cap   int
	ll    *list.List               // front = most recently used
	items map[uint64]*list.Element // clock -> element holding *viewEntry
	hits  int                      // test instrumentation
}

func newViewLRU(capacity int) *viewLRU {
	if capacity <= 0 {
		capacity = viewCacheSize
	}
	return &viewLRU{cap: capacity, ll: list.New(), items: make(map[uint64]*list.Element)}
}

func (c *viewLRU) get(clock uint64) (viewEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[clock]; ok {
		c.ll.MoveToFront(el)
		c.hits++
		return *el.Value.(*viewEntry), true
	}
	return viewEntry{}, false
}

// put stores (or refreshes) the flat index for clock. It is the legacy,
// signature-stable entry point: refreshing an existing clock updates only
// index/dim and preserves any auxiliary bm25/sparseSet/matryoshka/history
// already cached for that clock.
func (c *viewLRU) put(clock uint64, idx *index, dim int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[clock]; ok {
		c.ll.MoveToFront(el)
		ve := el.Value.(*viewEntry)
		ve.index = idx
		ve.dim = dim
		return
	}
	el := c.ll.PushFront(&viewEntry{clock: clock, index: idx, dim: dim})
	c.items[clock] = el
	c.evictLocked()
}

// putEntry stores (or replaces) a complete viewEntry, including its optional
// immutable bm25/sparseSet/matryoshka/history scaffolding, keyed by
// entry.clock. This is the O(1)-hit path for At(): build the scaffolding
// once while the collection lock is held, then hits reuse it verbatim.
func (c *viewLRU) putEntry(entry viewEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[entry.clock]; ok {
		c.ll.MoveToFront(el)
		*el.Value.(*viewEntry) = entry
		return
	}
	stored := entry
	el := c.ll.PushFront(&stored)
	c.items[entry.clock] = el
	c.evictLocked()
}

// evictLocked drops least-recently-used entries beyond capacity.
// Caller must hold c.mu.
func (c *viewLRU) evictLocked() {
	for c.ll.Len() > c.cap {
		old := c.ll.Back()
		if old == nil {
			break
		}
		c.ll.Remove(old)
		delete(c.items, old.Value.(*viewEntry).clock)
	}
}

// invalidateHead drops any cached view whose clock is >= the incoming write's
// clock. Historical views (clock < write) are immutable and stay valid.
func (c *viewLRU) invalidateHead(writeClock uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for clock, el := range c.items {
		if clock >= writeClock {
			c.ll.Remove(el)
			delete(c.items, clock)
		}
	}
}
