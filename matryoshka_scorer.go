package corkscrewdb

import (
	"fmt"
	"sync"

	"m31labs.dev/turboquant"
)

// DefaultMatryoshkaSpec returns a recommended power-of-two Matryoshka band
// specification for common embedding dimensions (384, 256, 128).
func DefaultMatryoshkaSpec(dim int) (turboquant.MatryoshkaSpec, bool) {
	switch dim {
	case 384:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128, 256, 384}, []int{4, 4, 2, 2}), true
	case 256:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128, 256}, []int{4, 4, 2}), true
	case 128:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128}, []int{4, 2}), true
	default:
		return turboquant.MatryoshkaSpec{}, false
	}
}

// matryoshkaIndex maintains a band-major MatryoshkaCorpus (B0 -> B1..Bm)
// synchronized lazily or eagerly with a flat collection's live entries.
type matryoshkaIndex struct {
	mu              sync.Mutex
	spec            turboquant.MatryoshkaSpec
	shortlistFactor int
	quantizer       *turboquant.MatryoshkaIPQuantizer
	corpus          *turboquant.MatryoshkaCorpus
	rowToSlot       []int
	rawByID         map[string][]float32 // optional raw vectors recorded on live writes
	builtGen        uint64
}

func newMatryoshkaIndex(spec turboquant.MatryoshkaSpec, seed int64, shortlistFactor int) *matryoshkaIndex {
	if shortlistFactor <= 0 {
		shortlistFactor = 6
	}
	return &matryoshkaIndex{
		spec:            spec,
		shortlistFactor: shortlistFactor,
		quantizer:       turboquant.NewMatryoshkaIPWithSeed(spec, seed),
		rawByID:         make(map[string][]float32),
	}
}

func (m *matryoshkaIndex) recordRaw(id string, vec []float32) {
	if m == nil || len(vec) != m.spec.Dim() {
		return
	}
	cp := make([]float32, len(vec))
	copy(cp, vec)
	m.mu.Lock()
	m.rawByID[id] = cp
	m.mu.Unlock()
}

func (m *matryoshkaIndex) deleteRaw(id string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.rawByID, id)
	m.mu.Unlock()
}

// ensureBuiltLocked ensures the band-major MatryoshkaCorpus matches flat's
// current mutation generation. Caller holds flat.mu.RLock().
func (m *matryoshkaIndex) ensureBuiltLocked(flat *index) (*turboquant.MatryoshkaCorpus, []int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.corpus != nil && m.builtGen == flat.mutationGen {
		return m.corpus, m.rowToSlot
	}
	liveCount := 0
	for i := range flat.entries {
		if !flat.entries[i].child && !flat.entries[i].dead {
			liveCount++
		}
	}
	if liveCount == 0 {
		m.corpus = nil
		m.rowToSlot = nil
		m.builtGen = flat.mutationGen
		return nil, nil
	}
	corpus := turboquant.NewMatryoshkaCorpusCap(m.quantizer, liveCount)
	rowToSlot := make([]int, 0, liveCount)
	for i := range flat.entries {
		e := &flat.entries[i]
		if e.child || e.dead {
			continue
		}
		vec, ok := m.rawByID[e.id]
		if !ok || len(vec) != m.spec.Dim() {
			vec = flat.quantizer.Dequantize(e.qv)
		}
		corpus.AppendVec(vec)
		rowToSlot = append(rowToSlot, i)
	}
	m.corpus = corpus
	m.rowToSlot = rowToSlot
	m.builtGen = flat.mutationGen
	return corpus, rowToSlot
}

// search executes the two-stage Matryoshka prefix funnel (Stage 1: L1-resident
// SIMD FastScan over B0 -> Stage 2: exact expansion across B1..Bm). Supports
// full-dim queries as well as any valid prefix dimension in spec.PrefixDims().
// Caller holds flat.mu.RLock().
func (m *matryoshkaIndex) search(flat *index, query []float32, k int, filterBits *roaringBitset) ([]ScoredHit, error) {
	if k <= 0 {
		return nil, nil
	}
	numBands, ok := m.quantizer.PrefixBandCount(len(query))
	if !ok {
		return nil, fmt.Errorf("corkscrewdb: query dim %d is not a valid Matryoshka prefix in %v", len(query), m.quantizer.PrefixDims())
	}
	corpus, rowToSlot := m.ensureBuiltLocked(flat)
	if corpus == nil || corpus.Len() == 0 {
		return nil, nil
	}

	mpq := m.quantizer.PrepareQuery(query)
	shortlistK := k * m.shortlistFactor
	if shortlistK < 64 {
		shortlistK = 64
	}
	if shortlistK > corpus.Len() {
		shortlistK = corpus.Len()
	}

	var hits []turboquant.FastScanHit
	if filterBits != nil {
		acceptRow := func(row int) bool {
			return filterBits.Contains(rowToSlot[row])
		}
		if numBands == 1 {
			hits = corpus.ShortlistPrefixFiltered(mpq, 1, k, acceptRow)
		} else {
			cands := corpus.ShortlistPrefixFiltered(mpq, 1, shortlistK, acceptRow)
			hits = corpus.ExpandTopK(cands, mpq, k)
		}
	} else {
		if numBands == 1 {
			hits = corpus.ShortlistPrefix(mpq, 1, k)
		} else {
			hits = corpus.TopK(mpq, k, shortlistK)
		}
	}

	out := make([]ScoredHit, len(hits))
	for i, h := range hits {
		out[i] = ScoredHit{Index: rowToSlot[h.Index], Score: h.Score}
	}
	sortScoredHits(out)
	return out, nil
}
