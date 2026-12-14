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
	}
	for id, sv := range set {
		idx.ids = append(idx.ids, id)
		if sv == nil {
			continue
		}
		for i, term := range sv.Indices {
			idx.postings[term] = append(idx.postings[term], sparsePosting{id: id, value: sv.Values[i]})
		}
	}
	return idx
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
