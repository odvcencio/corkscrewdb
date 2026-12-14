package corkscrewdb

import "sync"

// sparseSearch runs an exact brute-force top-k inner-product scan over a sparse
// active set. accept is the filter predicate, evaluated for every candidate
// BEFORE scoring (filter pushdown, mirroring index.Search §7.4). hydrate fills
// Text/Metadata/Version for surviving candidates. Score is the raw sparse dot
// product (no normalization); ids whose overlap is empty (score == 0) are kept
// — dropping on zero is the fusion layer's call (§2/§4.6).
//
// Implemented via a sparseInvertedIndex so only documents sharing a query term
// are scored, with zero-score backfill (below) preserving the original
// semantics when fewer than k positive hits exist.
func sparseSearch(
	set map[string]*SparseVector,
	query *SparseVector,
	k int,
	accept func(id string) bool,
	hydrate func(id string) (text string, meta map[string]string, version uint64),
) []SearchResult {
	if k <= 0 {
		return nil
	}
	idx := newSparseInvertedIndex(set)
	return idx.search(query, k, accept, hydrate)
}

// sparseResultHeap is a concrete typed min-heap (worst result on top) with
// hand-rolled sift up/down with no interface boxing. Ordering:
// lowest score first; on equal scores the largest ID is "worst" (final order
// is score-desc, id-asc), making top-k tie selection deterministic.
type sparseResultHeap []SearchResult

func sparseHeapLess(a, b SearchResult) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.ID > b.ID
}

func (h *sparseResultHeap) push(r SearchResult) {
	*h = append(*h, r)
	i := len(*h) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !sparseHeapLess((*h)[i], (*h)[p]) {
			break
		}
		(*h)[i], (*h)[p] = (*h)[p], (*h)[i]
		i = p
	}
}

func (h *sparseResultHeap) offer(r SearchResult, k int) {
	if len(*h) < k {
		h.push(r)
		return
	}
	worst := (*h)[0]
	if r.Score > worst.Score || (r.Score == worst.Score && r.ID < worst.ID) {
		(*h)[0] = r
		i := 0
		for {
			l, rgt := 2*i+1, 2*i+2
			smallest := i
			if l < len(*h) && sparseHeapLess((*h)[l], (*h)[smallest]) {
				smallest = l
			}
			if rgt < len(*h) && sparseHeapLess((*h)[rgt], (*h)[smallest]) {
				smallest = rgt
			}
			if smallest == i {
				break
			}
			(*h)[i], (*h)[smallest] = (*h)[smallest], (*h)[i]
			i = smallest
		}
	}
}

// sparsePosting is one (document, value) entry in a term's posting list.
type sparsePosting struct {
	id    string
	value float32
}

// sparseInvertedIndex is an additive inverted index over a sparse set:
// term -> posting list. It can be built once and queried many times.
type sparseInvertedIndex struct {
	postings map[uint32][]sparsePosting
	ids      []string
	slot     map[string]int           // id -> position in ids
	vecs     map[string]*SparseVector // id -> indexed vector (for removal)
}

// sparseAccumulator is the pooled per-query score accumulator. touched
// records ids first seen in this query so reset is O(touched), not O(corpus).
type sparseAccumulator struct {
	scores  map[string]float32
	touched []string
}

var sparseAccPool = sync.Pool{New: func() any {
	return &sparseAccumulator{scores: make(map[string]float32)}
}}

func (a *sparseAccumulator) reset() {
	for _, id := range a.touched {
		delete(a.scores, id)
	}
	a.touched = a.touched[:0]
}

func newSparseInvertedIndex(set map[string]*SparseVector) *sparseInvertedIndex {
	idx := &sparseInvertedIndex{
		postings: make(map[uint32][]sparsePosting),
		ids:      make([]string, 0, len(set)),
		slot:     make(map[string]int, len(set)),
		vecs:     make(map[string]*SparseVector, len(set)),
	}
	for id, sv := range set {
		idx.Upsert(id, sv)
	}
	return idx
}

// Upsert inserts or replaces the sparse vector for id in place, touching only
// the posting lists of the old and new terms (no full rebuild). A nil vec is
// treated as a document with no sparse terms (it remains a candidate for
// zero-score backfill).
func (idx *sparseInvertedIndex) Upsert(id string, vec *SparseVector) {
	if idx.postings == nil {
		idx.postings = make(map[uint32][]sparsePosting)
	}
	if idx.slot == nil {
		idx.slot = make(map[string]int)
	}
	if idx.vecs == nil {
		idx.vecs = make(map[string]*SparseVector)
	}
	if _, ok := idx.slot[id]; ok {
		idx.removePostings(id)
	} else {
		idx.slot[id] = len(idx.ids)
		idx.ids = append(idx.ids, id)
	}
	idx.vecs[id] = vec
	if vec == nil {
		return
	}
	for i, term := range vec.Indices {
		idx.postings[term] = append(idx.postings[term], sparsePosting{id: id, value: vec.Values[i]})
	}
}

// Delete removes id from the index. Its posting entries are removed from the
// affected term lists; the ids slice is compacted by swap-remove.
func (idx *sparseInvertedIndex) Delete(id string) {
	pos, ok := idx.slot[id]
	if !ok {
		return
	}
	idx.removePostings(id)
	last := len(idx.ids) - 1
	if pos != last {
		moved := idx.ids[last]
		idx.ids[pos] = moved
		idx.slot[moved] = pos
	}
	idx.ids = idx.ids[:last]
	delete(idx.slot, id)
	delete(idx.vecs, id)
}

// removePostings drops id's entries from every posting list its stored vector
// touches, deleting emptied lists so the term map does not grow unbounded.
func (idx *sparseInvertedIndex) removePostings(id string) {
	vec := idx.vecs[id]
	if vec == nil {
		return
	}
	for _, term := range vec.Indices {
		pl := idx.postings[term]
		for j := range pl {
			if pl[j].id == id {
				pl[j] = pl[len(pl)-1]
				pl = pl[:len(pl)-1]
				break
			}
		}
		if len(pl) == 0 {
			delete(idx.postings, term)
		} else {
			idx.postings[term] = pl
		}
	}
}

// search returns the top-k exact sparse dot products, with zero-score
// backfill: accepted documents never touched by any query term (or whose
// accumulated score is 0) are still eligible until k results are filled.
func (idx *sparseInvertedIndex) search(
	query *SparseVector,
	k int,
	accept func(id string) bool,
	hydrate func(id string) (text string, meta map[string]string, version uint64),
) []SearchResult {
	if k <= 0 || len(idx.ids) == 0 {
		return nil
	}
	acc := sparseAccPool.Get().(*sparseAccumulator)
	defer func() {
		acc.reset()
		sparseAccPool.Put(acc)
	}()
	// Filter pushdown: accept is evaluated exactly once per candidate,
	// before any scoring, and remembered for backfill.
	// The eager O(N) allowed-map is only built when accept is non-nil; with a
	// nil accept every id is allowed and no map is needed.
	var allowed map[string]bool
	if accept != nil {
		allowed = make(map[string]bool, len(idx.ids))
		for _, id := range idx.ids {
			allowed[id] = accept(id)
		}
	}
	isAllowed := func(id string) bool { return allowed == nil || allowed[id] }
	if query != nil {
		for qi, term := range query.Indices {
			qv := query.Values[qi]
			for _, p := range idx.postings[term] {
				if !isAllowed(p.id) {
					continue
				}
				if _, seen := acc.scores[p.id]; !seen {
					acc.touched = append(acc.touched, p.id)
				}
				acc.scores[p.id] += qv * p.value
			}
		}
	}
	h := sparseResultHeap{}
	// Positive / touched candidates (accept evaluated before scoring result
	// inclusion, mirroring filter-before-score pushdown).
	for _, id := range acc.touched {
		h.offer(SearchResult{ID: id, Score: acc.scores[id]}, k)
	}
	// Zero-score backfill when fewer than k positive hits exist.
	if len(h) < k {
		for _, id := range idx.ids {
			if _, seen := acc.scores[id]; seen {
				continue
			}
			if !isAllowed(id) {
				continue
			}
			h.offer(SearchResult{ID: id, Score: 0}, k)
			if len(h) == k {
				// Cannot break: a later zero-score id may be smaller and
				// displace the current worst on the id-asc tie-break.
				// offer() handles that; keep scanning cheaply.
			}
		}
	}
	results := make([]SearchResult, len(h))
	copy(results, h)
	if hydrate != nil {
		for i := range results {
			text, meta, version := hydrate(results[i].ID)
			results[i].Text = text
			results[i].Metadata = meta
			results[i].Version = version
		}
	}
	sortSearchResults(results)
	return results
}
