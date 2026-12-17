package corkscrewdb

import (
	"slices"
	"strings"
)

// FusionPolicy combines one or more positionally-ordered rankings
// (rankings[0] = dense, rankings[1] = sparse) into a single fused ranking.
// fuse is unexported: there is no exported fusion entry point; fusion is reached
// only through SearchMulti. The returned ranking is sorted score-desc, id-asc;
// an all-empty input yields nil.
type FusionPolicy interface {
	fuse(rankings ...[]SearchResult) []SearchResult
}

// RRFFusion implements Reciprocal Rank Fusion. For each ranking r (sorted
// best-first), the candidate at 0-based position p adds 1/(K + p + 1) to its
// id's fused score. K == 0 is treated as 60 (the conventional default).
type RRFFusion struct {
	K int
}

// WeightedFusion linearly combines per-ranking min-max-normalized scores.
// Positional weights: Dense -> dense channel, Sparse -> sparse channel,
// BM25 -> native BM25F channel (for 2-channel dense+BM25F queries where BM25
// is 0, Sparse is used as the second-channel weight for backward compatibility).
// Weights need not sum to 1; 0 drops a channel; negatives are allowed.
type WeightedFusion struct {
	Dense  float32
	Sparse float32
	BM25   float32
}

// fusedAccumulator collects per-id fused scores plus the first-seen
// Text/Metadata/Version (first ranking, in argument order, that contained the
// id). One pre-sized idxByID map plus flat parallel slices: first[i] is the
// first-seen result for the id at scores[i], and its ID is the insertion-order
// key, so no separate order/score/first maps are needed.
type fusedAccumulator struct {
	idxByID map[string]int
	scores  []float64
	first   []SearchResult
}

func newFusedAccumulator() *fusedAccumulator {
	return newFusedAccumulatorSized(0)
}

func newFusedAccumulatorSized(capacityHint int) *fusedAccumulator {
	if capacityHint < 0 {
		capacityHint = 0
	}
	return &fusedAccumulator{
		idxByID: make(map[string]int, capacityHint),
		scores:  make([]float64, 0, capacityHint),
		first:   make([]SearchResult, 0, capacityHint),
	}
}

func (a *fusedAccumulator) add(r SearchResult, contribution float64) {
	if idx, seen := a.idxByID[r.ID]; seen {
		a.scores[idx] += contribution
		return
	}
	a.idxByID[r.ID] = len(a.scores)
	a.scores = append(a.scores, contribution)
	a.first = append(a.first, r)
}

func (a *fusedAccumulator) materialize() []SearchResult {
	if len(a.scores) == 0 {
		return nil
	}
	// Rewrite first[] in place: it is never read again after materialize, so
	// no second slice is allocated.
	out := a.first
	for i := range out {
		out[i].Score = float32(a.scores[i])
	}
	slices.SortFunc(out, func(x, y SearchResult) int {
		if x.Score != y.Score {
			if x.Score > y.Score {
				return -1
			}
			return 1
		}
		return strings.Compare(x.ID, y.ID)
	})
	return out
}

func fusedCapacity(rankings [][]SearchResult) int {
	total := 0
	for _, r := range rankings {
		total += len(r)
	}
	return total
}

func allEmpty(rankings [][]SearchResult) bool {
	for _, r := range rankings {
		if len(r) > 0 {
			return false
		}
	}
	return true
}

func (p RRFFusion) fuse(rankings ...[]SearchResult) []SearchResult {
	if allEmpty(rankings) {
		return nil
	}
	k := p.K
	if k <= 0 {
		k = 60
	}
	acc := newFusedAccumulatorSized(fusedCapacity(rankings))
	for _, ranking := range rankings {
		for pos, r := range ranking {
			acc.add(r, 1.0/float64(k+pos+1))
		}
	}
	return acc.materialize()
}

func (p WeightedFusion) fuse(rankings ...[]SearchResult) []SearchResult {
	if allEmpty(rankings) {
		return nil
	}
	weights := [3]float64{float64(p.Dense), float64(p.Sparse), float64(p.BM25)}
	acc := newFusedAccumulatorSized(fusedCapacity(rankings))
	for slot, ranking := range rankings {
		var w float64
		if slot < len(weights) {
			w = weights[slot]
		}
		norms := minMaxNormalize(ranking)
		for i, r := range ranking {
			acc.add(r, w*norms[i])
		}
	}
	return acc.materialize()
}

// minMaxNormalize returns per-element min-max-normalized scores for one ranking.
// If hi > lo: (s-lo)/(hi-lo). If hi == lo (non-empty): all 1 (never NaN).
func minMaxNormalize(ranking []SearchResult) []float64 {
	n := len(ranking)
	if n == 0 {
		return nil
	}
	lo := float64(ranking[0].Score)
	hi := lo
	for _, r := range ranking {
		s := float64(r.Score)
		if s < lo {
			lo = s
		}
		if s > hi {
			hi = s
		}
	}
	out := make([]float64, n)
	span := hi - lo
	for i, r := range ranking {
		if span > 0 {
			out[i] = (float64(r.Score) - lo) / span
		} else {
			out[i] = 1
		}
	}
	return out
}
