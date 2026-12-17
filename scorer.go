package corkscrewdb

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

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
	fsCorpus  *turboquant.FastScanCorpus
	// pruneSkips counts candidates skipped by the query-time two-tier prune (D3).
	// Test-only instrumentation; zero in normal use.
	pruneSkips int
}

// validatePreparedQueries checks every prepared query once against the
// quantizer dimension so hot scoring loops can use the Trusted batch API.
func (s *defaultScorer) validatePreparedQueries(pqs []turboquant.PreparedQuery) error {
	dim := s.quantizer.Dim()
	for i := range pqs {
		if err := turboquant.ValidatePreparedQuery(dim, pqs[i]); err != nil {
			return fmt.Errorf("corkscrewdb: prepared query %d: %w", i, err)
		}
	}
	return nil
}

// pruneByBound reports whether a row can be skipped: its upper bound cannot
// beat the heap root (when full) nor reach the optional minScore floor.
func pruneByBound(pq turboquant.PreparedQuery, norm, resNorm float32, h scoredHitHeap, k int, minScore float32) bool {
	bound, prunable := pq.ScoreUpperBound(norm, resNorm)
	if !prunable {
		return false
	}
	if bound < minScore {
		return true
	}
	return len(h) == k && k > 0 && bound <= h[0].Score
}

func newDefaultScorer(q *turboquant.IPQuantizer) *defaultScorer {
	return &defaultScorer{quantizer: q}
}

// SetCorpus installs the row-ordered quantized corpus the scorer scans.
func (s *defaultScorer) SetCorpus(corpus []turboquant.IPQuantized) {
	s.corpus = corpus
	s.fsCorpus = nil
}

func (s *defaultScorer) fastScanCorpus() *turboquant.FastScanCorpus {
	if s.quantizer == nil || s.quantizer.BitWidth() > 5 || len(s.corpus) < fastScanMinRows {
		return nil
	}
	if s.fsCorpus != nil && s.fsCorpus.Len() == len(s.corpus) {
		return s.fsCorpus
	}
	fs := turboquant.NewFastScanCorpusCap(s.quantizer, len(s.corpus))
	for i := range s.corpus {
		fs.Append(s.corpus[i])
	}
	s.fsCorpus = fs
	return fs
}

// scoreTopKMultiFastScan routes raw-query multi scoring through
// FastScanCorpus.TopKBatch (SIMD ADC shortlist) with exact rescoring.
// Returns (nil, false) when FastScan is not eligible.
func (s *defaultScorer) scoreTopKMultiFastScan(queries [][]float32, pqs []turboquant.PreparedQuery, k int, accept func(i int) bool) ([][]ScoredHit, bool) {
	if accept != nil || k <= 0 || len(queries) == 0 {
		return nil, false
	}
	fs := s.fastScanCorpus()
	if fs == nil {
		return nil, false
	}
	fqs := make([]turboquant.FastScanQuery, len(queries))
	for i, q := range queries {
		fq := s.quantizer.AllocFastScanQuery()
		s.quantizer.PrepareFastScanQueryTo(&fq, q)
		fqs[i] = fq
	}
	shortlistK := k * 4
	if shortlistK < 64 {
		shortlistK = 64
	}
	if shortlistK > fs.Len() {
		shortlistK = fs.Len()
	}
	hits := fs.TopKBatch(fqs, shortlistK)
	out := make([][]ScoredHit, len(queries))
	for qi := range queries {
		h := newScoredHitHeap(k)
		for _, cand := range hits[qi] {
			if cand.Index < 0 || cand.Index >= len(s.corpus) {
				continue
			}
			sc := s.scoreCode(&s.corpus[cand.Index], pqs[qi])
			pushHit(h, k, cand.Index, sc)
		}
		sortScoredHits(*h)
		out[qi] = []ScoredHit(*h)
	}
	return out, true
}

// pushHit inserts (idx, score) into a bounded top-k typed min-heap (worst on root).
func pushHit(h *scoredHitHeap, k int, idx int, score float32) {
	hit := ScoredHit{Index: idx, Score: score}
	if h.Len() < k {
		*h = append(*h, hit)
		h.siftUp(len(*h) - 1)
	} else if k > 0 && (score > (*h)[0].Score || (score == (*h)[0].Score && idx < (*h)[0].Index)) {
		(*h)[0] = hit
		h.siftDown(0)
	}
}

func newScoredHitHeap(k int) *scoredHitHeap {
	if k < 0 {
		k = 0
	}
	h := make(scoredHitHeap, 0, k)
	return &h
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
	h := newScoredHitHeap(k)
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
	sortScoredHits(*h)
	return []ScoredHit(*h)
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
		h := newScoredHitHeap(k)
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
		sortScoredHits(*h)
		return []ScoredHit(*h)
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
			h := make(scoredHitHeap, 0, k)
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

	merged := newScoredHitHeap(k)
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	sortScoredHits(*merged)
	return []ScoredHit(*merged)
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
		h := newScoredHitHeap(k)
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
		sortScoredHits(*h)
		return []ScoredHit(*h)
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
			h := make(scoredHitHeap, 0, k)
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

	merged := newScoredHitHeap(k)
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	sortScoredHits(*merged)
	return []ScoredHit(*merged)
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
			h := make(scoredHitHeap, 0, k)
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

	merged := newScoredHitHeap(k)
	for wi := range results {
		s.pruneSkips += results[wi].skips
		for _, hit := range results[wi].hits {
			pushHit(merged, k, hit.Index, hit.Score)
		}
	}
	sortScoredHits(*merged)
	return []ScoredHit(*merged)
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
	if filterBits != nil && totalLive > 0 && float64(filterBits.Count())/float64(totalLive) < 0.20 {
		return nil, false
	}
	fs, rowToSlot := idx.ensureFastScanLocked()
	if fs == nil || fs.Len() == 0 {
		return nil, false
	}
	fqPtr := idx.prepareFastScanQueryPooled(query)
	defer idx.releaseFastScanQuery(fqPtr)
	fq := *fqPtr
	n := fs.Len()
	shortlistK := k * 4
	if shortlistK < 64 {
		shortlistK = 64
	}
	if shortlistK > n {
		shortlistK = n
	}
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
		type tileRes struct {
			heap scoredHitHeap
		}
		results := make([]tileRes, workers)
		backing := make([]ScoredHit, workers*shortlistK)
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
			go func(wi, startB, endB int) {
				defer wg.Done()
				const fastScanTileBlocks = 8
				var tile [fastScanTileBlocks * turboquant.FastScanBlockSize]float32
				base := wi * shortlistK
				h := scoredHitHeap(backing[base : base : base+shortlistK])
				for tb := startB; tb < endB; tb += fastScanTileBlocks {
					te := tb + fastScanTileBlocks
					if te > endB {
						te = endB
					}
					startIdx := tb * turboquant.FastScanBlockSize
					endIdx := te * turboquant.FastScanBlockSize
					if endIdx > n {
						endIdx = n
					}
					chunk := tile[:endIdx-startIdx]
					fs.ScoreRangeTo(chunk, fq, tb, te)
					if filterBits == nil {
						for off, sc := range chunk {
							if len(h) == shortlistK && sc <= h[0].Score {
								continue
							}
							pushHit(&h, shortlistK, rowToSlot[startIdx+off], sc)
						}
					} else {
						for off, sc := range chunk {
							slot := rowToSlot[startIdx+off]
							if !filterBits.Contains(slot) {
								continue
							}
							if len(h) == shortlistK && sc <= h[0].Score {
								continue
							}
							pushHit(&h, shortlistK, slot, sc)
						}
					}
				}
				results[wi] = tileRes{heap: h}
			}(w, sb, eb)
		}
		wg.Wait()
		mergedShort := newScoredHitHeap(shortlistK)
		for wi := range results {
			for _, cand := range results[wi].heap {
				if mergedShort.Len() == shortlistK && cand.Score <= (*mergedShort)[0].Score {
					continue
				}
				pushHit(mergedShort, shortlistK, cand.Index, cand.Score)
			}
		}
		exactHeap := newScoredHitHeap(k)
		for _, cand := range *mergedShort {
			sc := s.scoreCode(&idx.entries[cand.Index].qv, pq)
			pushHit(exactHeap, k, cand.Index, sc)
		}
		sortScoredHits(*exactHeap)
		return []ScoredHit(*exactHeap), true
	}
	scores := idx.acquireScoreBuf(n)
	defer idx.releaseScoreBuf(scores)
	fs.ScorePreparedTo(scores, fq)
	shortHeap := newScoredHitHeap(shortlistK)
	if filterBits != nil {
		for row := 0; row < n; row++ {
			slot := rowToSlot[row]
			if !filterBits.Contains(slot) {
				continue
			}
			sc := scores[row]
			if shortHeap.Len() == shortlistK && sc <= (*shortHeap)[0].Score {
				continue
			}
			pushHit(shortHeap, shortlistK, slot, sc)
		}
	} else {
		for row := 0; row < n; row++ {
			sc := scores[row]
			if shortHeap.Len() == shortlistK && sc <= (*shortHeap)[0].Score {
				continue
			}
			pushHit(shortHeap, shortlistK, rowToSlot[row], sc)
		}
	}
	exactHeap := newScoredHitHeap(k)
	for _, cand := range *shortHeap {
		sc := s.scoreCode(&idx.entries[cand.Index].qv, pq)
		pushHit(exactHeap, k, cand.Index, sc)
	}
	sortScoredHits(*exactHeap)
	return []ScoredHit(*exactHeap), true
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
	if err := s.validatePreparedQueries(pqs); err != nil {
		panic(err)
	}
	n := len(s.corpus)
	workers := runtime.GOMAXPROCS(0)
	if accept == nil && n >= parallelScanThreshold && workers > 1 {
		if workers > n/512 {
			workers = n / 512
			if workers < 1 {
				workers = 1
			}
		}
		type tile struct {
			heaps []*scoredHitHeap
			skips int
		}
		results := make([]tile, workers)
		chunk := (n + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			lo := w * chunk
			if lo >= n {
				break
			}
			hi := lo + chunk
			if hi > n {
				hi = n
			}
			wg.Add(1)
			go func(wi, lo, hi int) {
				defer wg.Done()
				heaps := make([]*scoredHitHeap, len(pqs))
				for qi := range heaps {
					heaps[qi] = newScoredHitHeap(k)
				}
				dst := make([]float32, len(pqs))
				skips := 0
				for i := lo; i < hi; i++ {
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
						skips++
						continue
					}
					s.quantizer.InnerProductPreparedBatchToTrusted(dst, s.corpus[i], pqs)
					for qi := range pqs {
						pushHit(heaps[qi], k, i, dst[qi])
					}
				}
				results[wi] = tile{heaps: heaps, skips: skips}
			}(w, lo, hi)
		}
		wg.Wait()
		for wi := range results {
			s.pruneSkips += results[wi].skips
		}
		out := make([][]ScoredHit, len(pqs))
		for qi := range pqs {
			merged := newScoredHitHeap(k)
			for wi := range results {
				if results[wi].heaps == nil {
					continue
				}
				for _, hit := range *results[wi].heaps[qi] {
					pushHit(merged, k, hit.Index, hit.Score)
				}
			}
			sortScoredHits(*merged)
			out[qi] = []ScoredHit(*merged)
		}
		return out
	}
	heaps := make([]*scoredHitHeap, len(pqs))
	for qi := range heaps {
		heaps[qi] = newScoredHitHeap(k)
	}
	dst := make([]float32, len(pqs))
	for i := range s.corpus {
		if accept != nil && !accept(i) {
			continue
		}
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
		s.quantizer.InnerProductPreparedBatchToTrusted(dst, s.corpus[i], pqs)
		for qi := range pqs {
			pushHit(heaps[qi], k, i, dst[qi])
		}
	}
	out := make([][]ScoredHit, len(pqs))
	for qi := range pqs {
		sortScoredHits(*heaps[qi])
		out[qi] = []ScoredHit(*heaps[qi])
	}
	return out
}

func (s *defaultScorer) Close() error { return nil }

// autoGPUScorer lazily initializes a CUDA GPU scorer on first use and
// transparently degrades (returning nil -> caller falls back to parallel CPU
// scorer) when CUDA is unavailable or unsupported for the collection config.
// generationCorpusSetter is the generation-aware corpus seam: SetCorpusIfChanged
// only invokes build when gen differs from the last applied generation, so
// callers can pass a cheap snapshot builder without paying for it per query.
type generationCorpusSetter interface {
	SetCorpusIfChanged(gen uint64, build func() ([]turboquant.IPQuantized, []int))
}

type autoGPUScorer struct {
	mu        sync.Mutex
	quantizer *turboquant.IPQuantizer
	inner     Scorer
	// unavailable mirrors unavailableAtomic for collection.go, which reads
	// ag.unavailable (bool) under ag.mu in searchVectorLocal. The atomic is
	// authoritative for lock-free checks; both are set together under mu.
	unavailable       bool
	unavailableAtomic atomic.Bool
	lastGen           uint64
	hasGen            bool
}

func (a *autoGPUScorer) setUnavailableLocked() {
	a.unavailable = true
	a.unavailableAtomic.Store(true)
}

func newAutoGPUScorer(q *turboquant.IPQuantizer) *autoGPUScorer {
	return &autoGPUScorer{quantizer: q}
}

func (a *autoGPUScorer) SetCorpus(corpus []turboquant.IPQuantized) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.unavailableAtomic.Load() || len(corpus) == 0 {
		return
	}
	if a.inner == nil {
		sc, err := newGPUScorer(a.quantizer, corpus)
		if err != nil {
			a.setUnavailableLocked()
			return
		}
		a.inner = sc
		return
	}
	if cs, ok := a.inner.(corpusSetter); ok {
		cs.SetCorpus(corpus)
	}
}

func (a *autoGPUScorer) SetCorpusIfChanged(gen uint64, build func() ([]turboquant.IPQuantized, []int)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.unavailableAtomic.Load() {
		return
	}
	if a.hasGen && a.lastGen == gen {
		return
	}
	if a.inner != nil {
		if gs, ok := a.inner.(generationCorpusSetter); ok {
			gs.SetCorpusIfChanged(gen, build)
			a.lastGen, a.hasGen = gen, true
			return
		}
	}
	corpus, _ := build()
	if len(corpus) == 0 {
		return
	}
	if a.inner == nil {
		sc, err := newGPUScorer(a.quantizer, corpus)
		if err != nil {
			a.setUnavailableLocked()
			return
		}
		a.inner = sc
	} else if cs, ok := a.inner.(corpusSetter); ok {
		cs.SetCorpus(corpus)
	}
	a.lastGen, a.hasGen = gen, true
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

func (h scoredHitHeap) Len() int { return len(h) }
func (h scoredHitHeap) Less(i, j int) bool {
	return h[i].Score < h[j].Score || (h[i].Score == h[j].Score && h[i].Index > h[j].Index)
}
func (h scoredHitHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *scoredHitHeap) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !h.Less(i, p) {
			break
		}
		h.Swap(i, p)
		i = p
	}
}

func (h *scoredHitHeap) siftDown(i int) {
	n := len(*h)
	for {
		smallest := i
		if l := 2*i + 1; l < n && h.Less(l, smallest) {
			smallest = l
		}
		if r := 2*i + 2; r < n && h.Less(r, smallest) {
			smallest = r
		}
		if smallest == i {
			break
		}
		h.Swap(i, smallest)
		i = smallest
	}
}

func sortScoredHits(hits []ScoredHit) {
	for i := 1; i < len(hits); i++ { // small k: insertion sort, stable by (score desc, index asc)
		for j := i; j > 0 && (hits[j].Score > hits[j-1].Score ||
			(hits[j].Score == hits[j-1].Score && hits[j].Index < hits[j-1].Index)); j-- {
			hits[j], hits[j-1] = hits[j-1], hits[j]
		}
	}
}
