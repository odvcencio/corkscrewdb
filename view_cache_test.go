package corkscrewdb

import "testing"

func TestViewLRU(t *testing.T) {
	c := newViewLRU(2)
	i1, i2, i3 := newIndex(4, 2, 1), newIndex(4, 2, 1), newIndex(4, 2, 1)

	c.put(10, i1, 4)
	c.put(20, i2, 4)
	// cap is 2; both present.
	if _, ok := c.get(10); !ok {
		t.Fatal("clock 10 should be present")
	}
	// Adding a third evicts the LRU. get(10) above moved 10 to front, so 20 is LRU.
	c.put(30, i3, 4)
	if _, ok := c.get(20); ok {
		t.Fatal("clock 20 should have been evicted (LRU)")
	}
	if _, ok := c.get(10); !ok {
		t.Fatal("clock 10 should still be present (recently used)")
	}
	if _, ok := c.get(30); !ok {
		t.Fatal("clock 30 should be present")
	}

	// get hit moves to front + counts.
	hitsBefore := c.hits
	if ve, ok := c.get(10); !ok || ve.index != i1 {
		t.Fatal("get(10) miss or wrong index")
	}
	if c.hits != hitsBefore+1 {
		t.Fatalf("hits = %d, want %d", c.hits, hitsBefore+1)
	}

	// invalidateHead drops entries at/above the write clock.
	c.put(40, newIndex(4, 2, 1), 4)
	c.invalidateHead(30) // drops 30 and 40, keeps 10
	if _, ok := c.get(30); ok {
		t.Fatal("clock 30 should be invalidated")
	}
	if _, ok := c.get(40); ok {
		t.Fatal("clock 40 should be invalidated")
	}
	if _, ok := c.get(10); !ok {
		t.Fatal("clock 10 (< 30) should survive invalidation")
	}
}

func TestViewCacheExtendedEntry(t *testing.T) {
	c := newViewLRU(2)
	idx, idx2 := newIndex(4, 2, 1), newIndex(4, 2, 1)
	bm := newBM25Index()
	sparseSet := map[string]*SparseVector{"a": {Indices: []uint32{1}, Values: []float32{0.5}}}
	matr := &matryoshkaIndex{}
	history := map[string][]Version{"a": {{Text: "hello", LamportClock: 10}}}

	c.putEntry(viewEntry{
		clock:      10,
		index:      idx,
		dim:        4,
		bm25:       bm,
		sparseSet:  sparseSet,
		matryoshka: matr,
		history:    history,
	})

	ve, ok := c.get(10)
	if !ok {
		t.Fatal("extended entry at clock 10 should be present")
	}
	if ve.index != idx || ve.dim != 4 || ve.bm25 != bm || ve.matryoshka != matr {
		t.Fatalf("extended entry mismatch: index=%p dim=%d bm25=%p matryoshka=%p", ve.index, ve.dim, ve.bm25, ve.matryoshka)
	}
	if len(ve.sparseSet) != 1 || ve.sparseSet["a"] == nil || len(ve.sparseSet["a"].Indices) != 1 {
		t.Fatalf("sparseSet not round-tripped: %v", ve.sparseSet)
	}
	if len(ve.history["a"]) != 1 || ve.history["a"][0].Text != "hello" {
		t.Fatalf("history not round-tripped: %v", ve.history)
	}

	// Legacy put refreshes index/dim but preserves cached auxiliary fields.
	c.put(10, idx2, 4)
	ve, ok = c.get(10)
	if !ok || ve.index != idx2 {
		t.Fatalf("legacy put did not refresh index: ok=%v index=%p want %p", ok, ve.index, idx2)
	}
	if ve.bm25 != bm || ve.matryoshka != matr || len(ve.sparseSet) != 1 || len(ve.history["a"]) != 1 {
		t.Fatal("legacy put dropped cached auxiliary fields (bm25/sparseSet/matryoshka/history)")
	}

	// putEntry replaces the whole entry (auxiliary fields included).
	c.putEntry(viewEntry{clock: 10, index: idx, dim: 4})
	ve, _ = c.get(10)
	if ve.index != idx || ve.bm25 != nil || ve.sparseSet != nil || ve.matryoshka != nil || ve.history != nil {
		t.Fatalf("putEntry did not replace entry wholesale: %+v", ve)
	}

	// Legacy putEntries have nil auxiliary fields; invalidation covers both kinds.
	c.put(20, idx2, 4)
	if ve, ok := c.get(20); !ok || ve.bm25 != nil || ve.history != nil {
		t.Fatalf("legacy put entry should have nil aux fields: %+v ok=%v", ve, ok)
	}
	c.invalidateHead(20)
	if _, ok := c.get(20); ok {
		t.Fatal("clock 20 should be invalidated")
	}
	if _, ok := c.get(10); !ok {
		t.Fatal("clock 10 (< 20) should survive invalidation")
	}
}
