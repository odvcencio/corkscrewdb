package corkscrewdb

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

// multiOverfetch is the per-channel candidate depth used before fusion. It is a
// tunable (§4.3, R4): max(k, 100). Correctness is depth-independent.
const multiOverfetch = 100

// MultiQuery describes a hybrid retrieval request across the dense, sparse,
// and native BM25F channels, optionally followed by a second-stage Reranker.
// At least one of Dense, Sparse, or Text must be present. Text, when Dense is
// empty, is encoded into Dense via the collection's provider and — when the
// collection was created WithAutoBM25() — also scored against the per-collection
// code-aware BM25F inverted index. Fusion selects the policy used to combine
// channels; nil defaults to RRFFusion{K:60}.
type MultiQuery struct {
	Text             string
	Dense            []float32
	Sparse           *SparseVector
	Filters          []FilterOption
	Fusion           FusionPolicy
	Reranker         Reranker
	RerankCandidates int
}

// SearchBM25 runs a direct lexical search against the collection's native
// code-aware BM25F inverted index. Returns an error if the collection was not
// created WithAutoBM25().
func (c *Collection) SearchBM25(query string, k int, filters ...FilterOption) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.SearchBM25(c.name, query, k, filters, false, 0, false)
	}
	if c.db.shouldFederate() {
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
	if c.remote != nil {
		if q.Reranker == nil && c.db != nil {
			q.Reranker = c.db.Reranker()
		}
		return searchMultiRemote(c.remote, c.name, q, k, false, 0)
	}
	if c.db.shouldFederate() {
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
	snapRawStoreEnabled := c.rawStoreEnabled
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

	activeReranker := q.Reranker
	if activeReranker == nil && c.db != nil {
		activeReranker = c.db.Reranker()
	}
	rerankActive := activeReranker != nil && strings.TrimSpace(q.Text) != ""
	fuseK := k
	if rerankActive {
		candDepth := q.RerankCandidates
		if candDepth <= 0 {
			candDepth = max(k*4, 20)
		}
		if candDepth < k {
			candDepth = k
		}
		fuseK = candDepth
	}
	// Per-channel overfetch is bounded relative to the fused depth (fuseK), not a
	// fixed multiOverfetch*rerankDepth, so exact-rerank cost tracks what fusion keeps.
	depth := fuseK
	if depth < multiOverfetch {
		depth = multiOverfetch
	}
	if depth > 2*fuseK {
		depth = 2 * fuseK
	}

	// Run the Dense, Sparse and BM25F channels concurrently. Each channel is
	// independent until fusion, so the wall-clock cost is the slowest channel.
	var (
		denseRanking  []SearchResult
		sparseRanking []SearchResult
		bm25Ranking   []SearchResult
		denseErr      error
		wg            sync.WaitGroup
	)
	// 1. Dense channel (with exact rerank when coldRecompute or coldRaw+rawStore and rerankDepth > 1).
	if densePresent && idx != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if snapRerankDepth > 1 && (snapColdTier == coldRecompute || (snapColdTier == coldRaw && snapRawStoreEnabled)) {
				denseRanking, denseErr = c.SearchVector(dense, depth, q.Filters...)
			} else {
				// SearchMulti defers metadata cloning to fused winners (cloneFusedMetadata).
				denseRanking, denseErr = c.searchVectorLocalOpts(dense, depth, q.Filters, vectorScanOpts{cloneMeta: false})
			}
		}()
	}
	// 2. Sparse channel: score directly under RLock without O(N) map or metadata
	// cloning; only the surviving <= depth winners are hydrated.
	if sparsePresent {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sparseRanking = c.sparseSearchLocked(q.Sparse, depth, q.Filters)
		}()
	}
	// 3. Native code-aware BM25F inverted index channel: O(sum of query posting
	// list lengths), zero O(N) map copy; only the top <= depth hits are hydrated.
	if bm25Present {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bm25Ranking = c.bm25SearchAndHydrateMode(bm25, q.Text, depth, q.Filters, false)
		}()
	}
	wg.Wait()
	if denseErr != nil {
		return nil, denseErr
	}

	fused := fuseMultiRankings(q.Fusion, denseRanking, sparseRanking, bm25Ranking, sparsePresent, bm25Present, fuseK)
	if rerankActive && len(fused) > 0 {
		fused = cloneFusedMetadata(fused)
		reranked, err := activeReranker.Rerank(q.Text, fused)
		if err != nil {
			return nil, err
		}
		if len(reranked) > k {
			reranked = reranked[:k]
		}
		return cloneFusedMetadata(reranked), nil
	}
	return cloneFusedMetadata(fused), nil
}

// cloneFusedMetadata deep-clones metadata for the fused winners that escape to
// the caller. Channels hydrate metadata by reference, so the per-candidate clone
// cost is paid only for the (<= fuseK) survivors instead of every candidate.
// metaOrAlias returns a deep clone of m when clone is true, otherwise m itself.
func metaOrAlias(m map[string]string, clone bool) map[string]string {
	if clone {
		return cloneMetadata(m)
	}
	return m
}

func cloneFusedMetadata(rs []SearchResult) []SearchResult {
	for i := range rs {
		rs[i].Metadata = cloneMetadata(rs[i].Metadata)
	}
	return rs
}

func searchMultiRemote(remote remoteClient, collection string, q MultiQuery, k int, useAt bool, atClock uint64) ([]SearchResult, error) {
	if k <= 0 {
		return nil, nil
	}
	rerankActive := q.Reranker != nil && strings.TrimSpace(q.Text) != ""
	fetchK := k
	if rerankActive {
		candDepth := q.RerankCandidates
		if candDepth <= 0 {
			candDepth = max(k*4, 20)
		}
		if candDepth < k {
			candDepth = k
		}
		fetchK = candDepth
	}
	results, err := remote.SearchMulti(RPCSearchMultiRequest{
		Collection:        collection,
		Text:              q.Text,
		Dense:             cloneVector(q.Dense),
		Sparse:            cloneSparseVector(q.Sparse),
		Filters:           toRPCFilters(q.Filters),
		Fusion:            toRPCFusionConfig(q.Fusion),
		K:                 fetchK,
		UseAt:             useAt,
		AtLamport:         atClock,
		UseServerReranker: !rerankActive,
		RerankCandidates:  q.RerankCandidates,
	})
	if err != nil {
		return nil, err
	}
	if rerankActive && len(results) > 0 {
		reranked, err := q.Reranker.Rerank(q.Text, results)
		if err != nil {
			return nil, err
		}
		if len(reranked) > k {
			reranked = reranked[:k]
		}
		return reranked, nil
	}
	if len(results) > k {
		results = results[:k]
	}
	return results, nil
}

func (c *Collection) sparseSearchLocked(query *SparseVector, depth int, filters []FilterOption) []SearchResult {
	c.mu.RLock()
	if len(c.sparseSet) == 0 {
		c.mu.RUnlock()
		return nil
	}
	idx := c.sparseIdx
	if idx == nil || len(idx.ids) != len(c.sparseSet) {
		// Lazily (re)build the persistent inverted index once; it is then kept
		// current by applyVersionLocked, so subsequent queries skip the O(N) build.
		c.mu.RUnlock()
		c.mu.Lock()
		if c.sparseIdx == nil || len(c.sparseIdx.ids) != len(c.sparseSet) {
			c.sparseIdx = newSparseInvertedIndex(c.sparseSet)
		}
		idx = c.sparseIdx
		c.mu.Unlock()
		c.mu.RLock()
	}
	defer c.mu.RUnlock()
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
	// Metadata is NOT cloned here: hydration is deferred until fusion has chosen
	// the surviving winners (see hydrateFusedMetadata), so only fuseK clones occur.
	hydrate := func(id string) (string, map[string]string, uint64) {
		versions := c.history[id]
		if len(versions) == 0 {
			return "", nil, 0
		}
		latest := versions[len(versions)-1]
		return latest.Text, latest.Metadata, latest.LamportClock
	}
	return idx.search(query, depth, accept, hydrate)
}

func (c *Collection) bm25SearchAndHydrate(bm25 *bm25Index, query string, depth int, filters []FilterOption) []SearchResult {
	return c.bm25SearchAndHydrateMode(bm25, query, depth, filters, true)
}

// bm25SearchAndHydrateMode is bm25SearchAndHydrate with an explicit cloneMeta
// switch. SearchMulti passes cloneMeta=false and clones fused winners only.
func (c *Collection) bm25SearchAndHydrateMode(bm25 *bm25Index, query string, depth int, filters []FilterOption, cloneMeta bool) []SearchResult {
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
		out := hydrateBM25HitsLocked(c.history, hits, cloneMeta)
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
	out := hydrateBM25HitsLocked(c.history, hits, cloneMeta)
	c.mu.RUnlock()
	return out
}

// hydrateBM25HitsLocked resolves hits against history. When cloneMeta is false the
// returned Metadata aliases the stored map (caller must clone survivors before
// escaping); SearchMulti passes false and clones only post-fusion winners.
func hydrateBM25HitsLocked(history map[string][]Version, hits []bm25Hit, cloneMeta bool) []SearchResult {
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
			Metadata: metaOrAlias(latest.Metadata, cloneMeta),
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
	// Resolve pointer fusion policies once before dispatching.
	var wfVal *WeightedFusion
	switch p := policy.(type) {
	case WeightedFusion:
		copyWF := p
		wfVal = &copyWF
	case *WeightedFusion:
		if p == nil {
			policy = RRFFusion{K: 60}
		} else {
			copyWF := *p
			wfVal = &copyWF
			policy = copyWF
		}
	case *RRFFusion:
		if p == nil {
			policy = RRFFusion{K: 60}
		} else {
			policy = *p
		}
	}

	var fused []SearchResult
	switch {
	case sparsePresent && bm25Present:
		if wfVal != nil {
			if wfVal.Dense == 0 {
				denseRanking = nil
			}
			if wfVal.Sparse == 0 {
				sparseRanking = nil
			}
			if wfVal.BM25 == 0 {
				bm25Ranking = nil
			}
		}
		fused = policy.fuse(denseRanking, sparseRanking, bm25Ranking)
	case sparsePresent:
		if wfVal != nil {
			if wfVal.Dense == 0 {
				denseRanking = nil
			}
			if wfVal.Sparse == 0 {
				sparseRanking = nil
			}
		}
		fused = policy.fuse(denseRanking, sparseRanking)
	case bm25Present:
		if wfVal != nil {
			bm25Weight := wfVal.Sparse
			if wfVal.BM25 != 0 {
				bm25Weight = wfVal.BM25
				policy = WeightedFusion{Dense: wfVal.Dense, Sparse: wfVal.BM25}
			}
			if wfVal.Dense == 0 {
				denseRanking = nil
			}
			if bm25Weight == 0 {
				bm25Ranking = nil
			}
		}
		fused = policy.fuse(denseRanking, bm25Ranking)
	default:
		if wfVal != nil && wfVal.Dense == 0 {
			denseRanking = nil
		}
		fused = policy.fuse(denseRanking, nil)
	}
	if len(fused) > k {
		fused = fused[:k]
	}
	return fused
}

// SearchBM25 runs a direct lexical search against the point-in-time view's
// native code-aware BM25F inverted index.
func (v *CollectionView) SearchBM25(query string, k int, filters ...FilterOption) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.SearchBM25(v.name, query, k, filters, v.useAt, v.atClock, false)
	}
	if !v.autoBM25 || v.bm25 == nil {
		return nil, errors.New("corkscrewdb: SearchBM25 requires a collection created WithAutoBM25")
	}
	if k <= 0 || strings.TrimSpace(query) == "" {
		return nil, nil
	}
	var accept func(id string) bool
	if len(filters) > 0 {
		accept = func(id string) bool {
			versions := v.history[id]
			if len(versions) == 0 {
				return false
			}
			latest := versions[len(versions)-1]
			if latest.Tombstone {
				return false
			}
			return matchesFilters(latest.Metadata, filters)
		}
	}
	hits := v.bm25.Search(query, k, accept)
	return hydrateBM25HitsLocked(v.history, hits, true), nil
}

// SearchMulti runs a hybrid (dense + sparse / auto-BM25F) retrieval against the
// point-in-time view and ALWAYS returns the fused ranking; SearchResult.Score
// is always the fused score. This is an additive sibling of Collection.SearchMulti.
//
// When the view is a coldRecompute collection (or coldRaw with raw store enabled)
// and rerankDepth > 1, the dense channel is exact-reranked before fusion.
func (v *CollectionView) SearchMulti(q MultiQuery, k int) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		if q.Reranker == nil {
			q.Reranker = v.reranker
		}
		return searchMultiRemote(v.remote, v.name, q, k, v.useAt, v.atClock)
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

	activeReranker := q.Reranker
	if activeReranker == nil {
		activeReranker = v.reranker
	}
	rerankActive := activeReranker != nil && strings.TrimSpace(q.Text) != ""
	fuseK := k
	if rerankActive {
		candDepth := q.RerankCandidates
		if candDepth <= 0 {
			candDepth = max(k*4, 20)
		}
		if candDepth < k {
			candDepth = k
		}
		fuseK = candDepth
	}
	// Per-channel overfetch is bounded relative to the fused depth (fuseK), not a
	// fixed multiOverfetch*rerankDepth, so exact-rerank cost tracks what fusion keeps.
	depth := fuseK
	if depth < multiOverfetch {
		depth = multiOverfetch
	}
	if depth > 2*fuseK {
		depth = 2 * fuseK
	}

	var denseRanking []SearchResult
	if densePresent && v.index != nil {
		if v.rerankDepth > 1 && (v.coldTier == coldRecompute || (v.coldTier == coldRaw && v.rawStoreEnabled && v.rawStore != nil)) {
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
			return latest.Text, latest.Metadata, latest.LamportClock
		}
		v.sparseOnce.Do(func() {
			v.sparseIdx = newSparseInvertedIndex(v.sparseSet)
		})
		sparseRanking = v.sparseIdx.search(q.Sparse, depth, accept, hydrate)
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
		bm25Ranking = hydrateBM25HitsLocked(v.history, hits, true)
	}

	fused := fuseMultiRankings(q.Fusion, denseRanking, sparseRanking, bm25Ranking, sparsePresent, bm25Present, fuseK)
	if rerankActive && len(fused) > 0 {
		reranked, err := activeReranker.Rerank(q.Text, fused)
		if err != nil {
			return nil, err
		}
		if len(reranked) > k {
			reranked = reranked[:k]
		}
		return cloneFusedMetadata(reranked), nil
	}
	return cloneFusedMetadata(fused), nil
}
