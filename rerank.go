package corkscrewdb

import (
	"bytes"
	"errors"
	"math"
	"sort"
	"sync"

	"m31labs.dev/corkscrewdb/rawstore"
	"m31labs.dev/turboquant"
)

// Reranker scores and reorders search candidates by their relevance to a query.
// The returned results retain the candidate fields and carry the new scores.
type Reranker interface {
	Rerank(query string, candidates []SearchResult) ([]SearchResult, error)
}

// SearchReranked retrieves up to candidateDepth filtered candidates with Search,
// reranks them on the caller's side, and returns up to k results. The candidate
// depth is raised to k when needed.
func (c *Collection) SearchReranked(query string, k, candidateDepth int, reranker Reranker, filters ...FilterOption) ([]SearchResult, error) {
	if reranker == nil {
		return nil, errors.New("corkscrewdb: reranker is required")
	}
	if k <= 0 {
		return nil, nil
	}
	candidates, err := c.Search(query, max(k, candidateDepth), filters...)
	if err != nil || len(candidates) == 0 {
		return candidates, err
	}
	results, err := reranker.Rerank(query, candidates)
	if err != nil {
		return nil, err
	}
	return results[:min(k, len(results))], nil
}

// SearchMultiReranked executes a hybrid SearchMulti query against a
// point-in-time CollectionView and reranks the candidates with reranker.
func (v *CollectionView) SearchMultiReranked(q MultiQuery, k, candidateDepth int, reranker Reranker) ([]SearchResult, error) {
	if reranker == nil {
		return nil, errors.New("corkscrewdb: reranker is required")
	}
	if k <= 0 {
		return nil, nil
	}
	q.Reranker = reranker
	if candidateDepth > 0 {
		q.RerankCandidates = max(k, candidateDepth)
	}
	return v.SearchMulti(q, k)
}

// SearchMultiReranked executes a hybrid SearchMulti query to fetch up to
// candidateDepth fused candidates and reranks them with reranker, returning
// the top k results.
func (c *Collection) SearchMultiReranked(q MultiQuery, k, candidateDepth int, reranker Reranker) ([]SearchResult, error) {
	if reranker == nil {
		return nil, errors.New("corkscrewdb: reranker is required")
	}
	if k <= 0 {
		return nil, nil
	}
	q.Reranker = reranker
	if candidateDepth > 0 {
		q.RerankCandidates = max(k, candidateDepth)
	}
	return c.SearchMulti(q, k)
}

// SearchReranked retrieves up to candidateDepth filtered candidates from a
// point-in-time CollectionView, reranks them with reranker, and returns up to k
// results.
func (v *CollectionView) SearchReranked(query string, k, candidateDepth int, reranker Reranker, filters ...FilterOption) ([]SearchResult, error) {
	if reranker == nil {
		return nil, errors.New("corkscrewdb: reranker is required")
	}
	if k <= 0 {
		return nil, nil
	}
	candidates, err := v.Search(query, max(k, candidateDepth), filters...)
	if err != nil || len(candidates) == 0 {
		return candidates, err
	}
	results, err := reranker.Rerank(query, candidates)
	if err != nil {
		return nil, err
	}
	return results[:min(k, len(results))], nil
}

// candidate is a prospective search result carrying the stored quantized code
// and source text needed for the drift-check exact rerank (§5, Task 4).
// storedCode is a BY-VALUE copy of the IPQuantized struct. Copying the struct
// copies the MSE/Signs slice headers, which reference immutable byte arrays
// (re-quantize always makes NEW slices, never mutates in place). A by-value
// candidate is therefore self-contained and safe to use after all locks are
// released — no lock must be held during rerankExact.
type candidate struct {
	id             string
	storedCode     turboquant.IPQuantized // by-value copy; self-contained after construction
	text           string
	quantizedScore float32
	version        uint64
	metadata       map[string]string
}

// byteEqualQuantized compares two IPQuantized values for byte-level equality.
// ResNorm and Norm are compared BITWISE via math.Float32bits per §5.2 — this
// is load-bearing for NaN/-0 bit-pattern correctness. Two values are equal
// iff their MSE bytes, Signs bytes, ResNorm bit patterns, AND Norm bit
// patterns are all identical. Norm must be included: it is the true-MIPS
// magnitude scale (turboquant scales every score by qx.Norm), so a legacy
// stored code (Norm defaulted to 1 on load) must NOT be reported as matching
// a freshly re-quantized code carrying the real norm — doing so would mix a
// true-magnitude exact score into a top-k otherwise ranked in the legacy
// record's unit/cosine space.
func byteEqualQuantized(a, b *turboquant.IPQuantized) bool {
	return bytes.Equal(a.MSE, b.MSE) &&
		bytes.Equal(a.Signs, b.Signs) &&
		math.Float32bits(a.ResNorm) == math.Float32bits(b.ResNorm) &&
		math.Float32bits(a.Norm) == math.Float32bits(b.Norm)
}

// rerankContext is the minimal context that coldFloatsCollection and rerankExact need.
// Implemented by liveRerankCtx (live path) and viewRerankCtx (view path, Task 7).
// All implementations must be safe for concurrent use — no lock may be held
// during the coldTierRecomputeFloats call (it invokes EncodeBatch).
type rerankContext interface {
	// rerankColdTier returns the cold-tier mode for branching in coldFloatsCollection.
	rerankColdTier() coldTierMode
	// rerankDim / rerankBitWidth / rerankSeed are the quantizer parameters used
	// to re-quantize recomputed raws inside rerankExact.
	rerankDim() int
	rerankBitWidth() int
	rerankSeed() int64
	// rerankQuantizer returns a cached *turboquant.IPQuantizer matching the
	// snapshot's (dim, bitWidth, seed), or nil if uncached.
	rerankQuantizer() *turboquant.IPQuantizer
	// rerankFloats derives raw float32 vectors for the given candidates. Returns
	// (nil, err) on whole-batch failure; rerankExact falls back to quantized scores.
	rerankFloats(cands []candidate) ([][]float32, error)
}

// --- liveRerankCtx satisfies rerankContext for live Collection search paths ---

// liveRerankCtx is a value-snapshot of the mutable Collection parameters
// (coldTier, dim, bitWidth, seed) captured under c.mu.RLock() before the lock
// is released. Using a snapshot eliminates the data race with ReQuantize, which
// mutates c.bitWidth/c.seed under c.mu.Lock (B1b fix).
//
// rerankFloats delegates back to coldFloatsCollection via the live *Collection,
// which handles its own locking internally (the coldRaw branch takes c.mu.RLock
// to read c.history; coldRecompute calls EncodeBatch with no lock held).
// No c.mu lock may be held by the caller when liveRerankCtx is used (B1b / lock ordering).
type liveRerankCtx struct {
	c           *Collection
	coldTier    coldTierMode
	dim         int
	bitWidth    int
	seed        int64
	rerankDepth int
	quantizer   *turboquant.IPQuantizer
}

func (l *liveRerankCtx) rerankColdTier() coldTierMode             { return l.coldTier }
func (l *liveRerankCtx) rerankDim() int                           { return l.dim }
func (l *liveRerankCtx) rerankBitWidth() int                      { return l.bitWidth }
func (l *liveRerankCtx) rerankSeed() int64                        { return l.seed }
func (l *liveRerankCtx) rerankQuantizer() *turboquant.IPQuantizer { return l.quantizer }
func (l *liveRerankCtx) rerankFloats(cands []candidate) ([][]float32, error) {
	return coldFloatsCollection(l.c, cands)
}

// --- viewRerankCtx satisfies rerankContext for CollectionView ---

// viewRerankCtx is a lightweight adapter that lets the view search path call
// rerankExact without duplicating drift-check logic. The view history is a
// point-in-time snapshot copy made in At() — no lock is needed to read it.
type viewRerankCtx struct {
	encoder         *encoder
	coldTier        coldTierMode
	dim             int
	bitWidth        int
	seed            int64
	quantizer       *turboquant.IPQuantizer
	history         map[string][]Version // point-in-time snapshot; immutable after At()
	rawStore        *rawstore.Store
	rawStoreEnabled bool
}

func (v *viewRerankCtx) rerankColdTier() coldTierMode             { return v.coldTier }
func (v *viewRerankCtx) rerankDim() int                           { return v.dim }
func (v *viewRerankCtx) rerankBitWidth() int                      { return v.bitWidth }
func (v *viewRerankCtx) rerankSeed() int64                        { return v.seed }
func (v *viewRerankCtx) rerankQuantizer() *turboquant.IPQuantizer { return v.quantizer }

func (v *viewRerankCtx) rerankFloats(cands []candidate) ([][]float32, error) {
	switch v.coldTier {
	case coldRecompute:
		texts := make([]string, len(cands))
		for i, cand := range cands {
			texts[i] = cand.text
		}
		encoded, err := v.encoder.EncodeDocuments(texts)
		if err != nil {
			return nil, err
		}
		if len(encoded) == 0 {
			return nil, errors.New("corkscrewdb: EncodeBatch returned no vectors")
		}
		return encoded, nil
	case coldRaw:
		if !v.rawStoreEnabled || v.rawStore == nil {
			return nil, errors.New("corkscrewdb: view raw store is not enabled")
		}
		return lookupRawCandidateVectors(cands, v.history, v.rawStore)
	default:
		return nil, errors.New("corkscrewdb: view cold-tier mode does not support raw floats")
	}
}

func lookupRawCandidateVectors(cands []candidate, history map[string][]Version, store *rawstore.Store) ([][]float32, error) {
	hashes := latestRawHashesForCandidates(cands, history)
	return fetchRawVectors(cands, hashes, store), nil
}

// latestRawHashesForCandidates resolves each candidate's RawHash by walking the
// candidate's history BACKWARDS (latest-first), matching the exact LamportClock.
// Candidates are almost always the newest version, so the scan usually stops on
// the first probe. Tombstoned versions are skipped. Caller must hold c.mu (or own
// the history snapshot).
func latestRawHashesForCandidates(cands []candidate, history map[string][]Version) [][]byte {
	hashes := make([][]byte, len(cands))
	for i, cand := range cands {
		versions := history[cand.id]
		for j := len(versions) - 1; j >= 0; j-- {
			v := versions[j]
			if v.Tombstone {
				continue
			}
			if v.LamportClock == cand.version && len(v.RawHash) > 0 {
				hashes[i] = v.RawHash
				break
			}
		}
	}
	return hashes
}

// rawFetchParallelMin is the candidate count at which raw-store lookups fan out
// across goroutines. Below it the goroutine overhead outweighs the pread cost.
const rawFetchParallelMin = 16

// rawFetchBufPool recycles the byte buffers that GetInto decodes raw blobs into,
// so a rerank pass does not allocate one fresh frame buffer per candidate.
var rawFetchBufPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 4096)
	return &b
}}

// fetchRawVectors reads and decodes the raw float32 vectors for the resolved
// hashes. Missing or undecodable blobs leave a nil entry (quantized fallback).
// For len(cands) >= rawFetchParallelMin the lookups run concurrently.
func fetchRawVectors(cands []candidate, hashes [][]byte, store *rawstore.Store) [][]float32 {
	out := make([][]float32, len(cands))
	fetch := func(i int, hash []byte) {
		bp := rawFetchBufPool.Get().(*[]byte)
		raw, err := store.GetInto(hash, (*bp)[:0])
		if err == nil {
			if vec, derr := decodeRawFloat32(raw); derr == nil {
				out[i] = vec
			}
		}
		// Keep the (possibly grown) buffer for reuse; decodeRawFloat32 copies out,
		// so the pooled slice is never aliased by a returned vector.
		if cap(raw) > 0 {
			*bp = raw[:0]
		}
		rawFetchBufPool.Put(bp)
	}
	if len(cands) >= rawFetchParallelMin {
		var wg sync.WaitGroup
		for i, hash := range hashes {
			if len(hash) == 0 {
				continue
			}
			wg.Add(1)
			go func(i int, hash []byte) {
				defer wg.Done()
				fetch(i, hash)
			}(i, hash)
		}
		wg.Wait()
		return out
	}
	for i, hash := range hashes {
		if len(hash) == 0 {
			continue
		}
		fetch(i, hash)
	}
	return out
}

// coldFloatsCollection derives raw float32 vectors for the given candidates from a
// live Collection, branching on the collection's cold-tier mode:
//   - coldRecompute: one EncodeBatch call over all candidate texts (the SAME
//     graph entry point as the recompute write path — Resolution 1 / §5.6a).
//     No drift-check here; rerankExact does the per-candidate drift-check.
//   - coldRaw: read raw blobs from the raw store by each candidate's per-version
//     RawHash (looked up from history by ID+version). No drift-check needed:
//     raw bytes ARE the ground truth.
//   - coldNone: no raw floats available; returns an error. Callers fall back to
//     quantized scores for all candidates (§5.4).
//
// Returns (nil, err) on whole-batch failure so rerankExact can apply §5.4.
// The len(encoded)==0 guard is applied before indexing — a misbehaving provider
// returning (nil, nil) is treated as a failure.
func coldFloatsCollection(c *Collection, cands []candidate) ([][]float32, error) {
	switch c.coldTier {
	case coldRecompute:
		texts := make([]string, len(cands))
		for i, cand := range cands {
			texts[i] = cand.text
		}
		encoded, err := c.encoder.EncodeDocuments(texts)
		if err != nil {
			return nil, err
		}
		// Guard against a misbehaving provider returning (nil, nil).
		if len(encoded) == 0 {
			return nil, errors.New("corkscrewdb: EncodeBatch returned no vectors")
		}
		return encoded, nil

	case coldRaw:
		// Resolve hashes under c.mu.RLock (latest-first history walk), then release
		// the lock before any raw-store I/O. Missing blobs yield nil entries, which
		// the caller treats as a quantized-score fallback.
		c.mu.RLock()
		hashes := latestRawHashesForCandidates(cands, c.history)
		c.mu.RUnlock()
		if !c.rawStoreEnabled || c.rawStore == nil {
			return nil, ErrRawStoreRequired
		}
		return fetchRawVectors(cands, hashes, c.rawStore), nil

	default:
		return nil, errors.New("corkscrewdb: cold-tier mode does not support raw floats")
	}
}

// decodeRawFloat32 decodes a little-endian byte slice back to a float32 slice.
// Inverse of rawFloat32Bytes in vector_storage.go.
// l2Norm returns the Euclidean norm of v, used as a cheap drift pre-check.
func l2Norm(v []float32) float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	return float32(math.Sqrt(sum))
}

func decodeRawFloat32(raw []byte) ([]float32, error) {
	if len(raw)%4 != 0 {
		return nil, errors.New("corkscrewdb: raw blob length is not a multiple of 4")
	}
	n := len(raw) / 4
	out := make([]float32, n)
	for i := range out {
		bits := uint32(raw[i*4]) | uint32(raw[i*4+1])<<8 | uint32(raw[i*4+2])<<16 | uint32(raw[i*4+3])<<24
		out[i] = math.Float32frombits(bits)
	}
	return out, nil
}

// rerankExact performs the drift-check exact rerank:
//
//  1. Call ctx.rerankFloats once over ALL candidate texts (one EncodeBatch per query).
//  2. Per candidate: requantize the recomputed raw with the collection's own
//     quantizer and byteEqualQuantized against storedCode.
//     - MATCH ⇒ score = plain float dot Σ qvec[i]*raw[i] (exact).
//     - MISMATCH / empty text / zero vector / any failure ⇒ score = quantizedScore
//     (fallback — the stored quantized score).
//  3. Re-sort by score descending, truncate to k.
//
// On whole-batch rerankFloats failure (§5.4): re-sort candidates by quantizedScore
// and return codes-only top-k. No error is surfaced to the caller.
func rerankExact(ctx rerankContext, cands []candidate, qvec []float32, k int) []candidate {
	if len(cands) == 0 {
		return nil
	}

	raws, err := ctx.rerankFloats(cands)
	if err != nil {
		// §5.4 whole-batch failure: fall back to codes-only ranking.
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].quantizedScore != cands[j].quantizedScore {
				return cands[i].quantizedScore > cands[j].quantizedScore
			}
			return cands[i].id < cands[j].id
		})
		if len(cands) > k {
			cands = cands[:k]
		}
		return cands
	}
	// Whole-batch length mismatch from a misbehaving provider — treat as failure.
	if len(raws) != len(cands) {
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].quantizedScore != cands[j].quantizedScore {
				return cands[i].quantizedScore > cands[j].quantizedScore
			}
			return cands[i].id < cands[j].id
		})
		if len(cands) > k {
			cands = cands[:k]
		}
		return cands
	}

	q := ctx.rerankQuantizer()
	if q == nil {
		q = turboquant.NewIPWithSeed(ctx.rerankDim(), ctx.rerankBitWidth(), ctx.rerankSeed())
	}

	// Score each candidate.
	scores := make([]float32, len(cands))
	for i, cand := range cands {
		raw := raws[i]
		if len(raw) == 0 {
			// Empty text, zero vector, or missing raw — fallback.
			scores[i] = cand.quantizedScore
			continue
		}
		// Per-candidate wrong-length guard: a misbehaving provider could return a
		// vector of the wrong dimension. Don't index raw[j] on a wrong-length vector.
		if len(raw) != ctx.rerankDim() {
			scores[i] = cand.quantizedScore
			continue
		}
		// Check for zero vector.
		allZero := true
		for _, v := range raw {
			if v != 0 {
				allZero = false
				break
			}
		}
		if allZero {
			scores[i] = cand.quantizedScore
			continue
		}
		// Drift-check: requantize the recomputed raw and compare byte-for-byte.
		// Guard: an empty storedCode (zero MSE/Signs) means no stored code is
		// available — treat as MISMATCH / fallback, not a spurious MATCH.
		// Cheap pre-check: the stored Norm must equal the raw vector's L2 norm
		// bit-for-bit before paying for a full requantization.
		if len(cand.storedCode.MSE) == 0 || math.Float32bits(l2Norm(raw)) != math.Float32bits(cand.storedCode.Norm) {
			scores[i] = cand.quantizedScore
			continue
		}
		recomputed := q.Quantize(raw)
		if !byteEqualQuantized(&recomputed, &cand.storedCode) {
			// MISMATCH — fallback.
			scores[i] = cand.quantizedScore
			continue
		}
		// MATCH — plain float dot (NOT turboquant.InnerProduct).
		var dot float32
		for j, v := range qvec {
			dot += v * raw[j]
		}
		scores[i] = dot
	}

	// Re-sort by score descending (stable by ID for ties).
	type scoredCand struct {
		cand  candidate
		score float32
	}
	scored := make([]scoredCand, len(cands))
	for i, cand := range cands {
		scored[i] = scoredCand{cand: cand, score: scores[i]}
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].score != scored[j].score {
			return scored[i].score > scored[j].score
		}
		return scored[i].cand.id < scored[j].cand.id
	})

	// Build result slice with updated scores and truncate to k.
	if len(scored) > k {
		scored = scored[:k]
	}
	out := make([]candidate, len(scored))
	for i, sc := range scored {
		out[i] = sc.cand
		out[i].quantizedScore = sc.score // carry exact score through for result construction
	}
	return out
}
