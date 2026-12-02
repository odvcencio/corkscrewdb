package corkscrewdb

import (
	"container/heap"
	"runtime"
	"sync"

	"m31labs.dev/turboquant"
)

// parallelScanThreshold is the minimum corpus size at which flat scoring fans
// out across multiple CPU cores. Below this threshold, serial scan avoids
// goroutine dispatch overhead.
const parallelScanThreshold = 2048

// ScoredHit is one (corpus index, score) result.
type ScoredHit struct {
	Index int
	Score float32
}

// Scorer scores prepared query(ies) against a collection's quantized corpus.
// accept(i) is the pushed-down filter predicate (§7.4); rows where accept==false
// are skipped before scoring.
//
// Contract: an injected Scorer that returns zero hits for a non-empty corpus
// with k > 0 is treated as a "decline" — the engine falls back to the default
// pure-Go scorer for that query. Implementors must not return an empty slice
// to signal "no matches"; they should return nil or let the engine fall back.
// An empty result from the default scorer is the authoritative "no matches".
type Scorer interface {
	ScoreTopK(pq turboquant.PreparedQuery, k int, accept func(i int) bool) []ScoredHit
	ScoreTopKMulti(pqs []turboquant.PreparedQuery, k int, accept func(i int) bool) [][]ScoredHit
	Close() error
}

// defaultScorer is the certified pure-Go scorer over InnerProductPrepared.
type defaultScorer struct {
	quantizer *turboquant.IPQuantizer
	corpus    []turboquant.IPQuantized
	// pruneSkips counts candidates skipped by the query-time two-tier prune (D3).
	// Test-only instrumentation; zero in normal use.
	pruneSkips int
}

func newDefaultScorer(q *turboquant.IPQuantizer) *defaultScorer {
	return &defaultScorer{quantizer: q}
}

// SetCorpus installs the row-ordered quantized corpus the scorer scans.
func (s *defaultScorer) SetCorpus(corpus []turboquant.IPQuantized) {
	s.corpus = corpus
}

// pushHit inserts (idx, score) into a bounded top-k min-heap (worst on root).
func pushHit(h *scoredHitHeap, k int, idx int, score float32) {
	hit := ScoredHit{Index: idx, Score: score}
	if h.Len() < k {
		heap.Push(h, hit)
	} else if score > (*h)[0].Score {
		(*h)[0] = hit
		heap.Fix(h, 0)
	}
}

// rowCorpus abstracts the row-ordered quantized codes a scorer scans. Both the
// copied snapshot (injected-scorer path) and a zero-copy view over the index's
// LIVE entries (the default in-process path) satisfy it, so the certified scoring
// loop is shared and byte-identical regardless of the source. len() is the row
// count; codeAt(i) returns row i's turboquant.IPQuantized BY REFERENCE — the live
// view returns the entry's stored code without copying it, so the default path
// allocates nothing proportional to the corpus per query (§ Phase 3 Credibility).
type rowCorpus interface {
	len() int
	codeAt(i int) *turboquant.IPQuantized
}

// sliceCorpus is a rowCorpus over a materialized []turboquant.IPQuantized (the
// copied snapshot adopted by an injected scorer).
type sliceCorpus []turboquant.IPQuantized

func (c sliceCorpus) len() int                             { return len(c) }
func (c sliceCorpus) codeAt(i int) *turboquant.IPQuantized { return &c[i] }

func (s *defaultScorer) ScoreTopK(pq turboquant.PreparedQuery, k int, accept func(i int) bool) []ScoredHit {
	return s.scoreTopKOver(sliceCorpus(s.corpus), pq, k, accept)
}

func (s *defaultScorer) scoreCode(code *turboquant.IPQuantized, pq turboquant.PreparedQuery) float32 {
	if len(code.MSE) > 0 || len(code.Signs) > 0 {
		return s.quantizer.InnerProductPreparedTrusted(*code, pq)
	}
	return s.quantizer.InnerProductPrepared(*code, pq)
}

// scoreTopKOver is the certified single-query top-k scan, shared by the
// copied-snapshot and zero-copy live-entry paths. It uses
// InnerProductPreparedTrusted on the hot loop, §7.4 filter pushdown before
// scoring, D3 upper-bound early-out, and multi-core parallel fan-out when
// accept is nil and the corpus exceeds parallelScanThreshold.
func (s *defaultScorer) scoreTopKOver(corpus rowCorpus, pq turboquant.PreparedQuery, k int, accept func(i int) bool) []ScoredHit {
	if k <= 0 {
		return nil
	}
	n := corpus.len()
	if n == 0 {
		return nil
	}
	workers := runtime.GOMAXPROCS(0)
	if accept == nil && n >= parallelScanThreshold && workers > 1 {
		return s.scoreTopKRangeParallel(corpus, pq, k, nil, workers)
	}
	h := &scoredHitHeap{}
	for i := 0; i < n; i++ {
		if accept != nil && !accept(i) { // filter pushdown BEFORE scoring
			continue
		}
		code := corpus.codeAt(i)
		if h.Len() == k { // heap full: try the proven upper-bound early-out (D3)
			bound, prunable := pq.ScoreUpperBound(code.Norm, code.ResNorm)
			if prunable && bound <= (*h)[0].Score {
				s.pruneSkips++
				continue
			}
		}
		score := s.scoreCode(code, pq)
		pushHit(h, k, i, score)
	}
	out := make([]ScoredHit, h.Len())
	copy(out, *h)
	sortScoredHits(out)
	return out
}

// scoreTopKLiveUnfiltered runs a multi-core parallel flat scan over live
// indexEntry rows (skipping child/dead rows) without per-row closure overhead.
func (s *defaultScorer) scoreTopKLiveUnfiltered(entries []indexEntry, pq turboquant.PreparedQuery, k int) []ScoredHit {
	if k <= 0 || len(entries) == 0 {
		return nil
	}
	n := len(entries)
	workers := runtime.GOMAXPROCS(0)
	if n < parallelScanThreshold || workers <= 1 {
		h := &scoredHitHeap{}
		for i := 0; i < n; i++ {
			e := &entries[i]
			if e.child || e.dead {
				continue
			}
			if h.Len() == k {
				bound, prunable := pq.ScoreUpperBound(e.qv.Norm, e.qv.ResNorm)
				if prunable && bound <= (*h)[0].Score {
					s.pruneSkips++
					continue
				}
			}
			score := s.scoreCode(&e.qv, pq)
			pushHit(h, k, i, score)
		}
		out := make([]ScoredHit, h.Len())
		copy(out, *h)
		sortScoredHits(out)
		return out
	}

	if workers > n/512 {
		workers = n / 512
		if workers < 1 {
			workers = 1
		}
	}
	type workerRes struct {
		hits  scoredHitHeap
		skips int
	}
	results := make([]workerRes, workers)
	chunk := (n + workers - 1) / workers
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunk
		if start >= n {
			break
		}
		end := start + chunk
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(wi, lo, hi int) {
			defer wg.Done()
			var h scoredHitHeap
			skips := 0
			for i := lo; i < hi; i++ {
				e := &entries[i]
				if e.child || e.dead {
					continue
				}
				if h.Len() == k {
					bound, prunable := pq.ScoreUpperBound(e.qv.Norm, e.qv.ResNorm)
					if prunable && bound <= h[0].Score {
						skips++
						continue
					}
				}
				score := s.scoreCode(&e.qv, pq)
				pushHit(&h, k, i, score)
			}
			results[wi] = workerRes{hits: h, skips: skips}
		}(w, start, end)
	}
	wg.Wait()

	merged := &scoredHitHeap{}
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	out := make([]ScoredHit, merged.Len())
	copy(out, *merged)
	sortScoredHits(out)
	return out
}

// scoreTopKFilteredBitset scores only entries present in the precomputed
// roaring bitset, choosing sparse bit-iteration for selective filters and
// multi-core parallel scan for broad filters.
func (s *defaultScorer) scoreTopKFilteredBitset(corpus rowCorpus, pq turboquant.PreparedQuery, k int, matched *roaringBitset, totalLive int) []ScoredHit {
	if k <= 0 || matched == nil || matched.Count() == 0 {
		return nil
	}
	mCount := matched.Count()
	n := corpus.len()
	workers := runtime.GOMAXPROCS(0)

	// Selective filter: iterate ONLY set bits directly (O(matched)).
	if mCount < parallelScanThreshold || (totalLive > 0 && float64(mCount)/float64(totalLive) < 0.25) {
		if mCount >= parallelScanThreshold && workers > 1 {
			positions := matched.Positions()
			return s.scoreTopKPositionsParallel(corpus, pq, k, positions, workers)
		}
		h := &scoredHitHeap{}
		matched.ForEach(func(pos int) bool {
			if pos >= n {
				return false
			}
			code := corpus.codeAt(pos)
			if h.Len() == k {
				bound, prunable := pq.ScoreUpperBound(code.Norm, code.ResNorm)
				if prunable && bound <= (*h)[0].Score {
					s.pruneSkips++
					return true
				}
			}
			score := s.scoreCode(code, pq)
			pushHit(h, k, pos, score)
			return true
		})
		out := make([]ScoredHit, h.Len())
		copy(out, *h)
		sortScoredHits(out)
		return out
	}

	// Broad filter on large corpus: multi-core parallel range scan with O(1) bitset test.
	if n >= parallelScanThreshold && workers > 1 {
		return s.scoreTopKRangeParallel(corpus, pq, k, matched, workers)
	}
	return s.scoreTopKOver(corpus, pq, k, matched.Contains)
}

func (s *defaultScorer) scoreTopKRangeParallel(corpus rowCorpus, pq turboquant.PreparedQuery, k int, mask *roaringBitset, workers int) []ScoredHit {
	n := corpus.len()
	if workers > n/512 {
		workers = n / 512
		if workers < 1 {
			workers = 1
		}
	}
	type workerRes struct {
		hits  scoredHitHeap
		skips int
	}
	results := make([]workerRes, workers)
	chunk := (n + workers - 1) / workers
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunk
		if start >= n {
			break
		}
		end := start + chunk
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(wi, lo, hi int) {
			defer wg.Done()
			var h scoredHitHeap
			skips := 0
			for i := lo; i < hi; i++ {
				if mask != nil && !mask.Contains(i) {
					continue
				}
				code := corpus.codeAt(i)
				if h.Len() == k {
					bound, prunable := pq.ScoreUpperBound(code.Norm, code.ResNorm)
					if prunable && bound <= h[0].Score {
						skips++
						continue
					}
				}
				score := s.scoreCode(code, pq)
				pushHit(&h, k, i, score)
			}
			results[wi] = workerRes{hits: h, skips: skips}
		}(w, start, end)
	}
	wg.Wait()

	merged := &scoredHitHeap{}
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	out := make([]ScoredHit, merged.Len())
	copy(out, *merged)
	sortScoredHits(out)
	return out
}

func (s *defaultScorer) scoreTopKPositionsParallel(corpus rowCorpus, pq turboquant.PreparedQuery, k int, positions []int, workers int) []ScoredHit {
	m := len(positions)
	if m == 0 {
		return nil
	}
	if workers > m/512 {
		workers = m / 512
		if workers < 1 {
			workers = 1
		}
	}
	type workerRes struct {
		hits  scoredHitHeap
		skips int
	}
	results := make([]workerRes, workers)
	chunk := (m + workers - 1) / workers
	n := corpus.len()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunk
		if start >= m {
			break
		}
		end := start + chunk
		if end > m {
			end = m
		}
		wg.Add(1)
		go func(wi, lo, hi int) {
			defer wg.Done()
			var h scoredHitHeap
			skips := 0
			for j := lo; j < hi; j++ {
				pos := positions[j]
				if pos >= n {
					continue
				}
				code := corpus.codeAt(pos)
				if h.Len() == k {
					bound, prunable := pq.ScoreUpperBound(code.Norm, code.ResNorm)
					if prunable && bound <= h[0].Score {
						skips++
						continue
					}
				}
				score := s.scoreCode(code, pq)
				pushHit(&h, k, pos, score)
			}
			results[wi] = workerRes{hits: h, skips: skips}
		}(w, start, end)
	}
	wg.Wait()

	merged := &scoredHitHeap{}
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	out := make([]ScoredHit, merged.Len())
	copy(out, *merged)
	sortScoredHits(out)
	return out
}

// scoreFastScanParallel executes a two-stage SIMD FastScan ADC search over idx's
// lazily cached 32-vector transposed FastScanCorpus:
//   - Stage 1: multi-core AVX2 VPSHUFB / NEON VTBL ScoreRangeTo across all blocks
//   - Stage 2: exact InnerProductPreparedTrusted rescoring of the top shortlist
//
// Returns (nil, false) when FastScan is not applicable (tiny corpus, unsupported
// bit width > 5, or highly selective filter where direct bitset iteration is faster).
// Caller holds idx.mu.RLock().
func (s *defaultScorer) scoreFastScanParallel(
	idx *index,
	query []float32,
	pq turboquant.PreparedQuery,
	k int,
	filterBits *roaringBitset,
	totalLive int,
) ([]ScoredHit, bool) {
	if k <= 0 {
		return nil, true
	}
	// Highly selective filters (< 20% live) are faster via sparse bitset iteration.
	if filterBits != nil && totalLive > 0 && float64(filterBits.Count())/float64(totalLive) < 0.20 {
		return nil, false
	}
	fs, rowToSlot := idx.ensureFastScanLocked()
	if fs == nil || fs.Len() == 0 {
		return nil, false
	}

	fq := idx.quantizer.PrepareFastScanQuery(query)
	n := fs.Len()
	scores := idx.acquireScoreBuf(n)
	defer idx.releaseScoreBuf(scores)

	numBlocks := fs.NumBlocks()
	workers := runtime.GOMAXPROCS(0)
	if numBlocks >= 16 && workers > 1 {
		if workers > numBlocks/4 {
			workers = numBlocks / 4
			if workers < 1 {
				workers = 1
			}
		}
		blocksPerWorker := (numBlocks + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			sb := w * blocksPerWorker
			if sb >= numBlocks {
				break
			}
			eb := sb + blocksPerWorker
			if eb > numBlocks {
				eb = numBlocks
			}
			wg.Add(1)
			go func(startB, endB int) {
				defer wg.Done()
				startIdx := startB * turboquant.FastScanBlockSize
				endIdx := endB * turboquant.FastScanBlockSize
				if endIdx > n {
					endIdx = n
				}
				fs.ScoreRangeTo(scores[startIdx:endIdx], fq, startB, endB)
			}(sb, eb)
		}
		wg.Wait()
	} else {
		fs.ScorePreparedTo(scores, fq)
	}

	// Shortlist top candidates from FastScan scores, then refine with exact
	// InnerProductPreparedTrusted so returned scores match certified float32 IP.
	shortlistK := k * 4
	if shortlistK < 64 {
		shortlistK = 64
	}
	if shortlistK > n {
		shortlistK = n
	}

	shortHeap := &scoredHitHeap{}
	if filterBits != nil {
		for row := 0; row < n; row++ {
			slot := rowToSlot[row]
			if !filterBits.Contains(slot) {
				continue
			}
			pushHit(shortHeap, shortlistK, slot, scores[row])
		}
	} else {
		for row := 0; row < n; row++ {
			pushHit(shortHeap, shortlistK, rowToSlot[row], scores[row])
		}
	}

	exactHeap := &scoredHitHeap{}
	for _, cand := range *shortHeap {
		sc := s.scoreCode(&idx.entries[cand.Index].qv, pq)
		pushHit(exactHeap, k, cand.Index, sc)
	}
	out := make([]ScoredHit, exactHeap.Len())
	copy(out, *exactHeap)
	sortScoredHits(out)
	return out, true
}

// ScoreTopKMulti scores all queries in a single corpus pass: one batched
// InnerProductPreparedBatchTo per row produces every query's score, and per-query
// heaps are updated from that. accept is evaluated once per row (§7.4). The safe
// (non-Trusted) batch variant byte-matches InnerProductPrepared, so each per-query
// result is identical to an independent ScoreTopK (the equivalence lock).
func (s *defaultScorer) ScoreTopKMulti(pqs []turboquant.PreparedQuery, k int, accept func(i int) bool) [][]ScoredHit {
	if k <= 0 || len(pqs) == 0 {
		return make([][]ScoredHit, len(pqs))
	}
	heaps := make([]*scoredHitHeap, len(pqs))
	for qi := range heaps {
		heaps[qi] = &scoredHitHeap{}
	}
	dst := make([]float32, len(pqs)) // reused per row
	for i := range s.corpus {
		if accept != nil && !accept(i) { // §7.4 pushdown, once per row
			continue
		}
		// Row prune (D3): skip the whole row only when EVERY query's own bound says
		// it cannot displace that query's k-th member. Any prunable==false query, or
		// any not-yet-full heap, forces the row to be scored — preserving each
		// query's exactness (a query is skipped on a row only when its OWN bound says so).
		skipRow := true
		for qi := range pqs {
			if heaps[qi].Len() < k {
				skipRow = false
				break
			}
			b, prunable := pqs[qi].ScoreUpperBound(s.corpus[i].Norm, s.corpus[i].ResNorm)
			if !prunable || b > (*heaps[qi])[0].Score {
				skipRow = false
				break
			}
		}
		if skipRow {
			s.pruneSkips++
			continue
		}
		s.quantizer.InnerProductPreparedBatchTo(dst, s.corpus[i], pqs)
		for qi := range pqs {
			pushHit(heaps[qi], k, i, dst[qi])
		}
	}
	out := make([][]ScoredHit, len(pqs))
	for qi := range pqs {
		res := make([]ScoredHit, heaps[qi].Len())
		copy(res, *heaps[qi])
		sortScoredHits(res)
		out[qi] = res
	}
	return out
}

func (s *defaultScorer) Close() error { return nil }

// autoGPUScorer lazily initializes a CUDA GPU scorer on first use and
// transparently degrades (returning nil -> caller falls back to parallel CPU
// scorer) when CUDA is unavailable or unsupported for the collection config.
type autoGPUScorer struct {
	mu          sync.Mutex
	quantizer   *turboquant.IPQuantizer
	inner       Scorer
	unavailable bool
}

func newAutoGPUScorer(q *turboquant.IPQuantizer) *autoGPUScorer {
	return &autoGPUScorer{quantizer: q}
}

func (a *autoGPUScorer) SetCorpus(corpus []turboquant.IPQuantized) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.unavailable || len(corpus) == 0 {
		return
	}
	if a.inner == nil {
		sc, err := newGPUScorer(a.quantizer, corpus)
		if err != nil {
			a.unavailable = true
			return
		}
		a.inner = sc
		return
	}
	if cs, ok := a.inner.(corpusSetter); ok {
		cs.SetCorpus(corpus)
	}
}

func (a *autoGPUScorer) ScoreTopK(pq turboquant.PreparedQuery, k int, accept func(i int) bool) []ScoredHit {
	a.mu.Lock()
	inner := a.inner
	a.mu.Unlock()
	if inner == nil {
		return nil
	}
	return inner.ScoreTopK(pq, k, accept)
}

func (a *autoGPUScorer) ScoreTopKMulti(pqs []turboquant.PreparedQuery, k int, accept func(i int) bool) [][]ScoredHit {
	a.mu.Lock()
	inner := a.inner
	a.mu.Unlock()
	if inner == nil {
		return make([][]ScoredHit, len(pqs))
	}
	return inner.ScoreTopKMulti(pqs, k, accept)
}

func (a *autoGPUScorer) Close() error {
	a.mu.Lock()
	inner := a.inner
	a.inner = nil
	a.mu.Unlock()
	if inner != nil {
		return inner.Close()
	}
	return nil
}

// NOTE: there is no write-time ScoreBound. The §7.3 two-tier prune is a
// query-time computation deferred to the Performance plan; it reuses the
// already-stored turboquant.IPQuantized.ResNorm and bounds the sign-stage
// contribution by q_factor*ResNorm at query time. No field is persisted here.

type scoredHitHeap []ScoredHit

func (h scoredHitHeap) Len() int           { return len(h) }
func (h scoredHitHeap) Less(i, j int) bool { return h[i].Score < h[j].Score }
func (h scoredHitHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *scoredHitHeap) Push(x any)        { *h = append(*h, x.(ScoredHit)) }
func (h *scoredHitHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func sortScoredHits(hits []ScoredHit) {
	for i := 1; i < len(hits); i++ { // small k: insertion sort, stable by (score desc, index asc)
		for j := i; j > 0 && (hits[j].Score > hits[j-1].Score ||
			(hits[j].Score == hits[j-1].Score && hits[j].Index < hits[j-1].Index)); j-- {
			hits[j], hits[j-1] = hits[j-1], hits[j]
		}
	}
}
