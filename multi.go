package corkscrewdb

import (
	"errors"
	"fmt"
	"strings"
)

// multiOverfetch is the per-channel candidate depth used before fusion. It is a
// tunable (§4.3, R4): max(k, 100). Correctness is depth-independent.
const multiOverfetch = 100

// MultiQuery describes a hybrid retrieval request across the dense, sparse,
// and native BM25F channels. At least one of Dense, Sparse, or Text must be
// present. Text, when Dense is empty, is encoded into Dense via the
// collection's provider and — when the collection was created WithAutoBM25() —
// also scored against the per-collection code-aware BM25F inverted index.
// Fusion selects the policy used to combine channels; nil defaults to
// RRFFusion{K:60}.
type MultiQuery struct {
	Text    string
	Dense   []float32
	Sparse  *SparseVector
	Filters []FilterOption
	Fusion  FusionPolicy
}

// SearchBM25 runs a direct lexical search against the collection's native
// code-aware BM25F inverted index. Returns an error if the collection was not
// created WithAutoBM25().
func (c *Collection) SearchBM25(query string, k int, filters ...FilterOption) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil || c.db.shouldFederate() {
		return nil, errMultiVectorRemoteUnsupported
	}
	c.mu.RLock()
	autoBM25 := c.autoBM25
	bm25 := c.bm25
	c.mu.RUnlock()
	if !autoBM25 || bm25 == nil {
		return nil, errors.New("corkscrewdb: SearchBM25 requires a collection created WithAutoBM25")
	}
	if k <= 0 || strings.TrimSpace(query) == "" {
		return nil, nil
	}
	return c.bm25SearchAndHydrate(bm25, query, k, filters), nil
}

// SearchMulti runs a hybrid (dense + sparse / auto-BM25F) retrieval and ALWAYS
// returns the fused ranking; SearchResult.Score is always the fused score, even
// for a single present channel.
func (c *Collection) SearchMulti(q MultiQuery, k int) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil || c.db.shouldFederate() {
		return nil, errMultiVectorRemoteUnsupported
	}

	c.mu.RLock()
	idx := c.index
	dim := c.dim
	sparseEnabled := c.sparseEnabled
	autoBM25 := c.autoBM25
	bm25 := c.bm25
	snapColdTier := c.coldTier
	snapRerankDepth := c.rerankDepth
	c.mu.RUnlock()

	if q.Sparse != nil {
		if err := validateSparseVector(q.Sparse); err != nil {
			return nil, err
		}
		if !sparseEnabled {
			return nil, errors.New("corkscrewdb: sparse query supplied but collection was not created WithSparse")
		}
	}
	sparsePresent := q.Sparse != nil && len(q.Sparse.Indices) > 0
	bm25Present := autoBM25 && bm25 != nil && strings.TrimSpace(q.Text) != ""

	// Resolve Text -> Dense via the provider when Dense is absent.
	// When WithAutoBM25() is active and no embedding provider is configured,
	// allow BM25-only SearchMulti instead of failing on nil provider.
	dense := q.Dense
	if len(dense) == 0 && q.Text != "" {
		if c.encoder != nil && c.encoder.provider != nil {
			encoded, err := c.encoder.EncodeQuery(q.Text)
			if err != nil {
				return nil, err
			}
			dense = encoded
		} else if !bm25Present {
			return nil, errors.New("corkscrewdb: no embedding provider configured")
		}
	}

	densePresent := len(dense) > 0
	if densePresent && idx != nil && len(dense) != dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(dense), dim)
	}
	if !densePresent && !sparsePresent && !bm25Present {
		return nil, errors.New("corkscrewdb: SearchMulti requires at least one of Dense, Sparse, or Text")
	}
	if k <= 0 {
		return nil, nil
	}

	depth := k
	if depth < multiOverfetch {
		depth = multiOverfetch
	}

	// 1. Dense channel (with exact rerank when coldRecompute and rerankDepth > 1).
	var denseRanking []SearchResult
	if densePresent && idx != nil {
		if snapRerankDepth > 1 && snapColdTier == coldRecompute {
			var err error
			denseRanking, err = c.SearchVector(dense, depth, q.Filters...)
			if err != nil {
				return nil, err
			}
		} else {
			var err error
			denseRanking, err = c.searchVectorLocal(dense, depth, q.Filters)
			if err != nil {
				return nil, err
			}
		}
	}

	// 2. Sparse channel: score directly under RLock without O(N) map or metadata
	// cloning; only the surviving <= depth winners are hydrated.
	var sparseRanking []SearchResult
	if sparsePresent {
		sparseRanking = c.sparseSearchLocked(q.Sparse, depth, q.Filters)
	}

	// 3. Native code-aware BM25F inverted index channel: O(sum of query posting
	// list lengths), zero O(N) map copy; only the top <= depth hits are hydrated.
	var bm25Ranking []SearchResult
	if bm25Present {
		bm25Ranking = c.bm25SearchAndHydrate(bm25, q.Text, depth, q.Filters)
	}

	return fuseMultiRankings(q.Fusion, denseRanking, sparseRanking, bm25Ranking, sparsePresent, bm25Present, k), nil
}

func (c *Collection) sparseSearchLocked(query *SparseVector, depth int, filters []FilterOption) []SearchResult {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.sparseSet) == 0 {
		return nil
	}
	accept := func(id string) bool {
		versions := c.history[id]
		if len(versions) == 0 {
			return false
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			return false
		}
		return matchesFilters(latest.Metadata, filters)
	}
	hydrate := func(id string) (string, map[string]string, uint64) {
		versions := c.history[id]
		if len(versions) == 0 {
			return "", nil, 0
		}
		latest := versions[len(versions)-1]
		return latest.Text, cloneMetadata(latest.Metadata), latest.LamportClock
	}
	return sparseSearch(c.sparseSet, query, depth, accept, hydrate)
}

func (c *Collection) bm25SearchAndHydrate(bm25 *bm25Index, query string, depth int, filters []FilterOption) []SearchResult {
	var accept func(id string) bool
	if len(filters) > 0 {
		// Hold a read lock while checking metadata on posting-list candidates only.
		// Never clones metadata during filtering; only top-depth winners hydrate below.
		c.mu.RLock()
		accept = func(id string) bool {
			versions := c.history[id]
			if len(versions) == 0 {
				return false
			}
			latest := versions[len(versions)-1]
			if latest.Tombstone {
				return false
			}
			return matchesFilters(latest.Metadata, filters)
		}
		hits := bm25.Search(query, depth, accept)
		out := hydrateBM25HitsLocked(c.history, hits)
		c.mu.RUnlock()
		return out
	}

	// Unfiltered BM25F: run inverted-index scoring completely outside c.mu, then
	// hydrate ONLY the top-depth hits under a brief RLock.
	hits := bm25.Search(query, depth, nil)
	if len(hits) == 0 {
		return nil
	}
	c.mu.RLock()
	out := hydrateBM25HitsLocked(c.history, hits)
	c.mu.RUnlock()
	return out
}

func hydrateBM25HitsLocked(history map[string][]Version, hits []bm25Hit) []SearchResult {
	if len(hits) == 0 {
		return nil
	}
	out := make([]SearchResult, 0, len(hits))
	for _, h := range hits {
		versions := history[h.Key]
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			continue
		}
		out = append(out, SearchResult{
			ID:       h.Key,
			Score:    h.Score,
			Text:     latest.Text,
			Metadata: cloneMetadata(latest.Metadata),
			Version:  latest.LamportClock,
		})
	}
	return out
}

func fuseMultiRankings(
	policy FusionPolicy,
	denseRanking, sparseRanking, bm25Ranking []SearchResult,
	sparsePresent, bm25Present bool,
	k int,
) []SearchResult {
	if policy == nil {
		policy = RRFFusion{K: 60}
	}
	var fused []SearchResult
	switch {
	case sparsePresent && bm25Present:
		fused = policy.fuse(denseRanking, sparseRanking, bm25Ranking)
	case sparsePresent:
		fused = policy.fuse(denseRanking, sparseRanking)
	case bm25Present:
		fused = policy.fuse(denseRanking, bm25Ranking)
	default:
		fused = policy.fuse(denseRanking, nil)
	}
	if len(fused) > k {
		fused = fused[:k]
	}
	return fused
}

// SearchMulti runs a hybrid (dense + sparse / auto-BM25F) retrieval against the
// point-in-time view and ALWAYS returns the fused ranking; SearchResult.Score
// is always the fused score. This is an additive sibling of Collection.SearchMulti.
//
// When the view is a coldRecompute collection with rerankDepth > 1 the dense
// channel is reranked (drift-check exact rerank) before fusion; the sparse/BM25
// channels are untouched (Task 7). Remote views fall back to errMultiVectorRemoteUnsupported.
func (v *CollectionView) SearchMulti(q MultiQuery, k int) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return nil, errMultiVectorRemoteUnsupported
	}

	if q.Sparse != nil {
		if err := validateSparseVector(q.Sparse); err != nil {
			return nil, err
		}
		if !v.sparseEnabled {
			return nil, errors.New("corkscrewdb: sparse query supplied but collection was not created WithSparse")
		}
	}
	sparsePresent := q.Sparse != nil && len(q.Sparse.Indices) > 0
	bm25Present := v.autoBM25 && v.bm25 != nil && strings.TrimSpace(q.Text) != ""

	dense := q.Dense
	if len(dense) == 0 && q.Text != "" {
		if v.encoder != nil && v.encoder.provider != nil {
			encoded, err := v.encoder.EncodeQuery(q.Text)
			if err != nil {
				return nil, err
			}
			dense = encoded
		} else if !bm25Present {
			return nil, errors.New("corkscrewdb: no embedding provider configured")
		}
	}

	densePresent := len(dense) > 0
	if densePresent && v.index != nil && len(dense) != v.dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(dense), v.dim)
	}
	if !densePresent && !sparsePresent && !bm25Present {
		return nil, errors.New("corkscrewdb: SearchMulti requires at least one of Dense, Sparse, or Text")
	}
	if k <= 0 {
		return nil, nil
	}

	depth := k
	if depth < multiOverfetch {
		depth = multiOverfetch
	}

	var denseRanking []SearchResult
	if densePresent && v.index != nil {
		if v.rerankDepth > 1 && v.coldTier == coldRecompute {
			var err error
			denseRanking, err = v.SearchVector(dense, depth, q.Filters...)
			if err != nil {
				return nil, err
			}
		} else {
			denseRanking = v.index.Search(dense, depth, q.Filters)
		}
	}

	var sparseRanking []SearchResult
	if sparsePresent {
		accept := func(id string) bool {
			versions := v.history[id]
			if len(versions) == 0 {
				return false
			}
			latest := versions[len(versions)-1]
			if latest.Tombstone {
				return false
			}
			return matchesFilters(latest.Metadata, q.Filters)
		}
		hydrate := func(id string) (string, map[string]string, uint64) {
			versions := v.history[id]
			if len(versions) == 0 {
				return "", nil, 0
			}
			latest := versions[len(versions)-1]
			return latest.Text, cloneMetadata(latest.Metadata), latest.LamportClock
		}
		sparseRanking = sparseSearch(v.sparseSet, q.Sparse, depth, accept, hydrate)
	}

	var bm25Ranking []SearchResult
	if bm25Present {
		var accept func(id string) bool
		if len(q.Filters) > 0 {
			accept = func(id string) bool {
				versions := v.history[id]
				if len(versions) == 0 {
					return false
				}
				latest := versions[len(versions)-1]
				if latest.Tombstone {
					return false
				}
				return matchesFilters(latest.Metadata, q.Filters)
			}
		}
		hits := v.bm25.Search(q.Text, depth, accept)
		bm25Ranking = hydrateBM25HitsLocked(v.history, hits)
	}

	return fuseMultiRankings(q.Fusion, denseRanking, sparseRanking, bm25Ranking, sparsePresent, bm25Present, k), nil
}
