package corkscrewdb

import (
	"fmt"
	"runtime"
	"sync"

	"m31labs.dev/turboquant"
)

// DefaultMatryoshkaSpec returns a recommended power-of-two Matryoshka band
// specification for common embedding dimensions (128, 256, 384, 512, 768, 1024, 1536, 2048).
func DefaultMatryoshkaSpec(dim int) (turboquant.MatryoshkaSpec, bool) {
	switch dim {
	case 128:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128}, []int{4, 2}), true
	case 256:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128, 256}, []int{4, 4, 2}), true
	case 384:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128, 256, 384}, []int{4, 4, 2, 2}), true
	case 512:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{64, 128, 256, 512}, []int{4, 4, 2, 2}), true
	case 768:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{128, 256, 512, 768}, []int{4, 4, 2, 2}), true
	case 1024:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{128, 256, 512, 1024}, []int{4, 4, 2, 2}), true
	case 1536:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{128, 256, 512, 1024, 1536}, []int{4, 4, 2, 2, 2}), true
	case 2048:
		return turboquant.MatryoshkaSpecFromPrefixes([]int{128, 256, 512, 1024, 2048}, []int{4, 4, 2, 2, 2}), true
	default:
		return turboquant.MatryoshkaSpec{}, false
	}
}

// matryoshkaIndex maintains an incremental band-major MatryoshkaCorpus
// (B0 -> B1..Bm) backed by compact MatryoshkaIPQuantized codes (never retaining
// raw float32 vectors in RAM).
type matryoshkaIndex struct {
	mu              sync.RWMutex
	spec            turboquant.MatryoshkaSpec
	shortlistFactor int
	quantizer       *turboquant.MatryoshkaIPQuantizer
	corpus          *turboquant.MatryoshkaCorpus
	rowToID         []string
	rowToSlot       []int // corpus row -> flat entry slot, synced with flat.mutationGen (flatGen)
	flatGen         uint64
	deadRows        []bool
	deadCount       int
	idToRow         map[string]int
	codesByID       map[string]turboquant.MatryoshkaIPQuantized
	dirty           bool
	pqPool          sync.Pool // *turboquant.MatryoshkaPreparedQuery
}

func newMatryoshkaIndex(spec turboquant.MatryoshkaSpec, seed int64, shortlistFactor int) *matryoshkaIndex {
	if shortlistFactor <= 0 {
		shortlistFactor = 6
	}
	mi := &matryoshkaIndex{
		spec:            spec,
		shortlistFactor: shortlistFactor,
		quantizer:       turboquant.NewMatryoshkaIPWithSeed(spec, seed),
		idToRow:         make(map[string]int),
		codesByID:       make(map[string]turboquant.MatryoshkaIPQuantized),
	}
	q := mi.quantizer
	mi.pqPool.New = func() any {
		mpq := q.AllocPreparedQuery()
		return &mpq
	}
	return mi
}

func (m *matryoshkaIndex) markDirty() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.dirty = true
	m.mu.Unlock()
}

func (m *matryoshkaIndex) isDirty() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	d := m.dirty
	m.mu.RUnlock()
	return d
}

func (m *matryoshkaIndex) getShortlistFactor() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	f := m.shortlistFactor
	m.mu.RUnlock()
	return f
}

func (m *matryoshkaIndex) setShortlistFactor(factor int) {
	if m == nil || factor <= 0 {
		return
	}
	m.mu.Lock()
	m.shortlistFactor = factor
	m.mu.Unlock()
}

func (m *matryoshkaIndex) hasCorpus() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	ok := m.corpus != nil
	m.mu.RUnlock()
	return ok
}

func (m *matryoshkaIndex) recordRaw(id string, vec []float32) {
	if m == nil || len(vec) != m.spec.Dim() {
		return
	}
	qx := m.quantizer.Quantize(vec)
	m.recordCode(id, qx)
}

func (m *matryoshkaIndex) recordCode(id string, qx turboquant.MatryoshkaIPQuantized) {
	if m == nil || id == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.codesByID[id] = qx
	if m.corpus != nil {
		if oldRow, ok := m.idToRow[id]; ok && oldRow < len(m.deadRows) && !m.deadRows[oldRow] {
			m.deadRows[oldRow] = true
			m.deadCount++
		}
		newRow := m.corpus.Len()
		m.corpus.Append(qx)
		m.rowToID = append(m.rowToID, id)
		m.rowToSlot = append(m.rowToSlot, -1) // unknown until next search syncs with flat
		m.deadRows = append(m.deadRows, false)
		m.idToRow[id] = newRow
	}
}

func (m *matryoshkaIndex) deleteRaw(id string) {
	if m == nil || id == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.codesByID, id)
	if oldRow, ok := m.idToRow[id]; ok {
		if oldRow < len(m.deadRows) && !m.deadRows[oldRow] {
			m.deadRows[oldRow] = true
			m.deadCount++
		}
		delete(m.idToRow, id)
	}
}

func (m *matryoshkaIndex) invalidateCodes(id string) {
	if m == nil || id == "" {
		return
	}
	m.mu.Lock()
	delete(m.codesByID, id)
	if m.corpus != nil {
		if oldRow, ok := m.idToRow[id]; ok && oldRow < len(m.deadRows) && !m.deadRows[oldRow] {
			m.deadRows[oldRow] = true
			m.deadCount++
		}
		delete(m.idToRow, id)
	}
	m.mu.Unlock()
}

func (m *matryoshkaIndex) loadCachedCodes(codes map[string]turboquant.MatryoshkaIPQuantized) {
	if m == nil || len(codes) == 0 {
		return
	}
	m.mu.Lock()
	for id, qx := range codes {
		m.codesByID[id] = qx
	}
	m.corpus = nil
	m.rowToID = nil
	m.rowToSlot = nil
	m.flatGen = 0
	m.deadRows = nil
	m.deadCount = 0
	m.idToRow = make(map[string]int, len(codes))
	m.mu.Unlock()
}

func (m *matryoshkaIndex) cloneForView(visibleIDs map[string]struct{}) *matryoshkaIndex {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := newMatryoshkaIndex(m.spec, m.quantizer.Seed(), m.shortlistFactor)
	for id := range visibleIDs {
		if qx, ok := m.codesByID[id]; ok {
			cp.codesByID[id] = qx
		}
	}
	return cp
}

func (m *matryoshkaIndex) missingCodeIDsLocked(flat *index) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var missing []string
	for i := range flat.entries {
		e := &flat.entries[i]
		if e.child || e.dead {
			continue
		}
		if _, ok := m.codesByID[e.id]; !ok {
			missing = append(missing, e.id)
		}
	}
	return missing
}

func (m *matryoshkaIndex) snapshotCodes() (map[string]turboquant.MatryoshkaIPQuantized, turboquant.MatryoshkaSpec, int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]turboquant.MatryoshkaIPQuantized, len(m.codesByID))
	for id, qx := range m.codesByID {
		out[id] = qx
	}
	return out, m.spec, m.quantizer.Seed()
}

func (m *matryoshkaIndex) shouldRebuildLocked() bool {
	if m.corpus == nil || m.dirty {
		return true
	}
	if m.deadCount >= 64 && m.deadCount*4 >= m.corpus.Len() {
		return true
	}
	return false
}

// rebuildLocked compacts/rebuilds the band-major MatryoshkaCorpus from flat's
// live entries, reusing cached MatryoshkaIPQuantized codes where present and
// quantizing Dequantize(e.qv) only as a fallback. Caller holds m.mu and flat.mu.RLock().
func (m *matryoshkaIndex) rebuildLocked(flat *index) {
	liveCount := 0
	for i := range flat.entries {
		if !flat.entries[i].child && !flat.entries[i].dead {
			liveCount++
		}
	}
	if liveCount == 0 {
		m.corpus = nil
		m.rowToID = nil
		m.rowToSlot = nil
		m.flatGen = flat.mutationGen
		m.deadRows = nil
		m.deadCount = 0
		m.idToRow = make(map[string]int)
		m.dirty = false
		return
	}
	corpus := turboquant.NewMatryoshkaCorpusCap(m.quantizer, liveCount)
	rowToID := make([]string, 0, liveCount)
	rowToSlot := make([]int, 0, liveCount)
	deadRows := make([]bool, 0, liveCount)
	idToRow := make(map[string]int, liveCount)
	for i := range flat.entries {
		e := &flat.entries[i]
		if e.child || e.dead {
			continue
		}
		qx, ok := m.codesByID[e.id]
		if !ok {
			if flat.Dim() != m.spec.Dim() {
				continue
			}
			vec := flat.quantizer.Dequantize(e.qv)
			if len(vec) != m.spec.Dim() {
				continue
			}
			qx = m.quantizer.Quantize(vec)
			m.codesByID[e.id] = qx
		}
		row := corpus.Len()
		corpus.Append(qx)
		rowToID = append(rowToID, e.id)
		rowToSlot = append(rowToSlot, i)
		deadRows = append(deadRows, false)
		idToRow[e.id] = row
	}
	m.corpus = corpus
	m.rowToID = rowToID
	m.rowToSlot = rowToSlot
	m.flatGen = flat.mutationGen
	m.deadRows = deadRows
	m.deadCount = 0
	m.idToRow = idToRow
	m.dirty = false
}

// search executes the two-stage Matryoshka prefix funnel (Stage 1: L1-resident
// SIMD FastScan over B0 -> Stage 2: exact expansion across B1..Bm). Supports
// full-dim queries as well as any valid prefix dimension in spec.PrefixDims().
// Caller holds flat.mu.RLock().
// ensureRowToSlotLocked syncs rowToSlot with flat.mutationGen. Caller holds
// m.mu (write) and flat.mu.RLock(). After this, row->slot is O(1) indexing
// instead of a flat.idIndex string-map lookup per row.
func (m *matryoshkaIndex) ensureRowToSlotLocked(flat *index) {
	if len(m.rowToSlot) == len(m.rowToID) && m.flatGen == flat.mutationGen {
		return
	}
	slotOf := make([]int, len(m.rowToID))
	for row, id := range m.rowToID {
		if slot, ok := flat.idIndex[id]; ok {
			slotOf[row] = slot
		} else {
			slotOf[row] = -1
		}
	}
	m.rowToSlot = slotOf
	m.flatGen = flat.mutationGen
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

	m.mu.RLock()
	if m.shouldRebuildLocked() {
		m.mu.RUnlock()
		m.mu.Lock()
		if m.shouldRebuildLocked() {
			m.rebuildLocked(flat)
		}
		m.mu.Unlock()
		m.mu.RLock()
	}
	defer m.mu.RUnlock()
	corpus := m.corpus
	if corpus == nil || corpus.Len() == 0 {
		return nil, nil
	}
	// Sync rowToSlot under write lock if flat mutated since last search.
	// Upgrade only when stale to keep the common path on RLock.
	if len(m.rowToSlot) != len(m.rowToID) || m.flatGen != flat.mutationGen {
		m.mu.RUnlock()
		m.mu.Lock()
		m.ensureRowToSlotLocked(flat)
		m.mu.Unlock()
		m.mu.RLock()
		corpus = m.corpus
		if corpus == nil || corpus.Len() == 0 {
			return nil, nil
		}
	}

	// Pool the MatryoshkaPreparedQuery (AllocPreparedQuery + PrepareQueryTo).
	var mpqPtr *turboquant.MatryoshkaPreparedQuery
	if pooled := m.pqPool.Get(); pooled != nil {
		mpqPtr = pooled.(*turboquant.MatryoshkaPreparedQuery)
	} else {
		fresh := m.quantizer.AllocPreparedQuery()
		mpqPtr = &fresh
	}
	m.quantizer.PrepareQueryTo(mpqPtr, query)
	mpq := *mpqPtr
	defer m.pqPool.Put(mpqPtr)

	shortlistK := k * m.shortlistFactor
	if shortlistK < 64 {
		shortlistK = 64
	}
	if shortlistK > corpus.Len() {
		shortlistK = corpus.Len()
	}
	stage1K := shortlistK
	if numBands == 1 {
		stage1K = k
	}

	acceptRow := func(row int) bool {
		if row < 0 || row >= len(m.deadRows) || m.deadRows[row] {
			return false
		}
		if row >= len(m.rowToSlot) {
			return false
		}
		slot := m.rowToSlot[row]
		if slot < 0 || slot >= len(flat.entries) {
			return false
		}
		e := &flat.entries[slot]
		if e.child || e.dead {
			return false
		}
		if filterBits != nil && !filterBits.Contains(slot) {
			return false
		}
		return true
	}

	var hits []turboquant.FastScanHit
	// Parallel Stage-1 B0 via BandFastScan(0).ScoreRangeTo across workers.
	if fs := corpus.BandFastScan(0); fs != nil && len(mpq.BandFast) > 0 && fs.Len() == corpus.Len() {
		n := corpus.Len()
		scores := make([]float32, n)
		fq := mpq.BandFast[0]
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
		} else if numBlocks > 0 {
			fs.ScoreRangeTo(scores, fq, 0, numBlocks)
		}
		heap := &scoredHitHeap{}
		for row := 0; row < n; row++ {
			if (filterBits != nil || m.deadCount > 0) && !acceptRow(row) {
				continue
			}
			pushHit(heap, stage1K, row, scores[row])
		}
		cands := make([]turboquant.FastScanHit, heap.Len())
		for i, hh := range *heap {
			cands[i] = turboquant.FastScanHit{Index: hh.Index, Score: hh.Score}
		}
		if numBands == 1 {
			hits = cands
		} else {
			hits = corpus.ExpandTopK(cands, mpq, k)
		}
	} else if filterBits != nil || m.deadCount > 0 {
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

	out := make([]ScoredHit, 0, len(hits))
	for _, h := range hits {
		if h.Index < 0 || h.Index >= len(m.rowToSlot) {
			continue
		}
		slot := m.rowToSlot[h.Index]
		if slot < 0 || slot >= len(flat.entries) {
			continue
		}
		e := &flat.entries[slot]
		if e.child || e.dead {
			continue
		}
		out = append(out, ScoredHit{Index: slot, Score: h.Score})
	}
	sortScoredHits(out)
	return out, nil
}
