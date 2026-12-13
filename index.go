package corkscrewdb

import (
	"errors"
	"sort"
	"sync"

	"m31labs.dev/turboquant"
)

// indexer is the common interface implemented by flat and HNSW indices.
type indexer interface {
	Add(id string, vec []float32, text string, metadata map[string]string, version uint64)
	Remove(id string) bool
	Search(query []float32, k int, filters []FilterOption) []SearchResult
	Len() int
	Dim() int
	BitWidth() int
}

var _ indexer = (*index)(nil)

type indexEntry struct {
	id             string
	qv             turboquant.IPQuantized
	text           string
	metadata       map[string]string
	version        uint64
	parentID       string
	parentText     string
	parentMetadata map[string]string
	childID        string
	childText      string
	childMetadata  map[string]string
	child          bool
	// dead marks a slot tombstoned by the HNSW graph (Performance phase D2). The
	// row stays in place (skipped by Len/Search/snapshotEntries) until the graph
	// reuses the slot. Flat-only collections never set this (they swap-remove).
	dead bool
}

const fastScanMinRows = 256

type index struct {
	mu          sync.RWMutex
	quantizer   *turboquant.IPQuantizer
	entries     []indexEntry
	idIndex     map[string]int
	metaIdx     *metaIndex
	mutationGen uint64 // incremented under mu.Lock() on every mutation

	// Lazily packed 32-vector transposed FastScanCorpus for SIMD ADC scans.
	// Lock order invariant: always idx.mu -> idx.fsMu (never reversed).
	fsMu        sync.Mutex
	fsGen       uint64
	fsCorpus    *turboquant.FastScanCorpus
	fsRowToSlot []int
	fsScorePool sync.Pool
}

func (idx *index) ensureFastScanLocked() (*turboquant.FastScanCorpus, []int) {
	if idx.quantizer == nil || idx.quantizer.BitWidth() > 5 {
		return nil, nil
	}
	idx.fsMu.Lock()
	defer idx.fsMu.Unlock()
	if idx.fsCorpus != nil && idx.fsGen == idx.mutationGen {
		return idx.fsCorpus, idx.fsRowToSlot
	}
	liveCount := 0
	for i := range idx.entries {
		if !idx.entries[i].child && !idx.entries[i].dead {
			liveCount++
		}
	}
	if liveCount < fastScanMinRows {
		idx.fsCorpus = nil
		idx.fsRowToSlot = nil
		idx.fsGen = idx.mutationGen
		return nil, nil
	}
	fs := turboquant.NewFastScanCorpusCap(idx.quantizer, liveCount)
	rowToSlot := make([]int, 0, liveCount)
	for i := range idx.entries {
		e := &idx.entries[i]
		if e.child || e.dead {
			continue
		}
		fs.Append(e.qv)
		rowToSlot = append(rowToSlot, i)
	}
	idx.fsCorpus = fs
	idx.fsRowToSlot = rowToSlot
	idx.fsGen = idx.mutationGen
	return fs, rowToSlot
}

func (idx *index) acquireScoreBuf(n int) []float32 {
	if raw := idx.fsScorePool.Get(); raw != nil {
		buf := raw.([]float32)
		if cap(buf) >= n {
			return buf[:n]
		}
	}
	return make([]float32, n)
}

func (idx *index) releaseScoreBuf(buf []float32) {
	if buf != nil {
		idx.fsScorePool.Put(buf)
	}
}

func newIndex(dim, bitWidth int, seed int64) *index {
	return newIndexWithQuantizer(turboquant.NewIPWithSeed(dim, bitWidth, seed))
}

func newIndexWithQuantizer(q *turboquant.IPQuantizer) *index {
	return &index{
		quantizer: q,
		entries:   make([]indexEntry, 0),
		idIndex:   make(map[string]int),
		metaIdx:   newMetaIndex(),
	}
}

func (idx *index) Dim() int      { return idx.quantizer.Dim() }
func (idx *index) BitWidth() int { return idx.quantizer.BitWidth() }

func (idx *index) Add(id string, vec []float32, text string, metadata map[string]string, version uint64) {
	qv := idx.quantizer.Quantize(vec)
	idx.addQuantized(id, qv, text, metadata, version)
}

func (idx *index) AddBatch(ids []string, vecs [][]float32, texts []string, metas []map[string]string, versions []uint64) {
	qvs := make([]turboquant.IPQuantized, len(ids))
	for i := range ids {
		qvs[i] = idx.quantizer.Quantize(vecs[i])
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for i, id := range ids {
		entry := indexEntry{
			id:       id,
			qv:       qvs[i],
			text:     texts[i],
			metadata: cloneMetadata(metas[i]),
			version:  versions[i],
		}
		if pos, ok := idx.idIndex[id]; ok {
			if !idx.entries[pos].child && !idx.entries[pos].dead {
				idx.metaIdx.ClearSlot(pos, idx.entries[pos].metadata)
			}
			idx.entries[pos] = entry
			idx.metaIdx.SetSlot(pos, entry.metadata)
			continue
		}
		pos := len(idx.entries)
		idx.idIndex[id] = pos
		idx.entries = append(idx.entries, entry)
		idx.metaIdx.SetSlot(pos, entry.metadata)
	}
	idx.mutationGen++
}

func (idx *index) Remove(id string) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	pos, ok := idx.idIndex[id]
	if !ok {
		return false
	}
	idx.removeAtLocked(pos)
	return true
}

func (idx *index) removePackedChildren(parentID string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for i := 0; i < len(idx.entries); {
		if idx.entries[i].child && idx.entries[i].parentID == parentID {
			idx.removeAtLocked(i)
			continue
		}
		i++
	}
}

func (idx *index) removeAtLocked(pos int) {
	last := len(idx.entries) - 1
	removedID := idx.entries[pos].id
	if !idx.entries[pos].child && !idx.entries[pos].dead {
		idx.metaIdx.ClearSlot(pos, idx.entries[pos].metadata)
	}
	if pos != last {
		if !idx.entries[last].child && !idx.entries[last].dead {
			idx.metaIdx.ClearSlot(last, idx.entries[last].metadata)
		}
		idx.entries[pos] = idx.entries[last]
		idx.idIndex[idx.entries[pos].id] = pos
		if !idx.entries[pos].child && !idx.entries[pos].dead {
			idx.metaIdx.SetSlot(pos, idx.entries[pos].metadata)
		}
	}
	idx.entries = idx.entries[:last]
	delete(idx.idIndex, removedID)
	idx.mutationGen++
}

func (idx *index) addQuantized(id string, qv turboquant.IPQuantized, text string, metadata map[string]string, version uint64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	entry := indexEntry{
		id:       id,
		qv:       cloneQuantized(qv),
		text:     text,
		metadata: cloneMetadata(metadata),
		version:  version,
	}
	if pos, ok := idx.idIndex[id]; ok {
		if !idx.entries[pos].child && !idx.entries[pos].dead {
			idx.metaIdx.ClearSlot(pos, idx.entries[pos].metadata)
		}
		idx.entries[pos] = entry
		idx.metaIdx.SetSlot(pos, entry.metadata)
		idx.mutationGen++
		return
	}
	pos := len(idx.entries)
	idx.idIndex[id] = pos
	idx.entries = append(idx.entries, entry)
	idx.metaIdx.SetSlot(pos, entry.metadata)
	idx.mutationGen++
}

func (idx *index) addPackedChild(parentID string, parent Version, child ChildVector) {
	if child.Quantized == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	id := packedChildIndexID(parentID, child.ID)
	entry := indexEntry{
		id:             id,
		qv:             cloneQuantized(*child.Quantized),
		text:           child.Text,
		metadata:       cloneMetadata(child.Metadata),
		version:        parent.LamportClock,
		parentID:       parentID,
		parentText:     parent.Text,
		parentMetadata: cloneMetadata(parent.Metadata),
		childID:        child.ID,
		childText:      child.Text,
		childMetadata:  cloneMetadata(child.Metadata),
		child:          true,
	}
	if pos, ok := idx.idIndex[id]; ok {
		idx.entries[pos] = entry
		return
	}
	idx.idIndex[id] = len(idx.entries)
	idx.entries = append(idx.entries, entry)
}

func packedChildIndexID(parentID, childID string) string {
	return parentID + "\x00" + childID
}

// snapshotEntries returns a compacted clone of the LIVE entries (tombstoned slots
// skipped). The output is dense and row-ordered, so callers can rebuild a fresh
// index whose slots line up positionally. compactedLayers() must use the SAME
// skip-dead ordering so saved graph layers match these node IDs.
func (idx *index) snapshotEntries() []indexEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	out := make([]indexEntry, 0, len(idx.entries))
	for _, entry := range idx.entries {
		if entry.dead {
			continue
		}
		out = append(out, indexEntry{
			id:             entry.id,
			qv:             cloneQuantized(entry.qv),
			text:           entry.text,
			metadata:       cloneMetadata(entry.metadata),
			version:        entry.version,
			parentID:       entry.parentID,
			parentText:     entry.parentText,
			parentMetadata: cloneMetadata(entry.parentMetadata),
			childID:        entry.childID,
			childText:      entry.childText,
			childMetadata:  cloneMetadata(entry.childMetadata),
			child:          entry.child,
		})
	}
	return out
}

// corpusSnapshot returns the row-ordered quantized codes of the live, non-child
// entries, plus a parallel slice mapping each corpus row back to its entry slot
// (so a scorer's ScoredHit.Index can be translated to a SearchResult). Child and
// tombstoned rows are excluded, matching the flat Search pushdown.
func (idx *index) corpusSnapshot() (corpus []turboquant.IPQuantized, rowToEntry []int) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.corpusSnapshotLocked()
}

func (idx *index) corpusSnapshotLocked() (corpus []turboquant.IPQuantized, rowToEntry []int) {
	corpus = make([]turboquant.IPQuantized, 0, len(idx.entries))
	rowToEntry = make([]int, 0, len(idx.entries))
	for i := range idx.entries {
		if idx.entries[i].child || idx.entries[i].dead {
			continue
		}
		corpus = append(corpus, idx.entries[i].qv)
		rowToEntry = append(rowToEntry, i)
	}
	return corpus, rowToEntry
}

// liveEntryCorpus is a zero-copy rowCorpus over the index's LIVE entries. Each
// row index IS the entry slot (identity mapping), so no per-query []IPQuantized
// or []int snapshot is allocated. Child/dead rows remain present as rows but are
// excluded by the caller's accept predicate (liveAccept), exactly reproducing the
// dense corpusSnapshot's exclusion without materializing a copy. The caller MUST
// hold idx.mu (R) for the lifetime of any scan over this view.
type liveEntryCorpus struct {
	entries []indexEntry
}

func (c liveEntryCorpus) len() int { return len(c.entries) }

func (c liveEntryCorpus) codeAt(i int) *turboquant.IPQuantized { return &c.entries[i].qv }

func cloneQuantized(qv turboquant.IPQuantized) turboquant.IPQuantized {
	return turboquant.IPQuantized{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
}

func (idx *index) Search(query []float32, k int, filters []FilterOption) []SearchResult {
	if k <= 0 {
		return nil
	}
	idx.mu.RLock()
	n := len(idx.entries)
	if n == 0 {
		idx.mu.RUnlock()
		return nil
	}
	pq := idx.quantizer.PrepareQuery(query)
	ds := newDefaultScorer(idx.quantizer)
	corpus := liveEntryCorpus{entries: idx.entries}
	var hits []ScoredHit
	if len(filters) > 0 && idx.metaIdx != nil {
		matched, totalLive := idx.metaIdx.Match(filters)
		if matched.Count() == 0 {
			idx.mu.RUnlock()
			return nil
		}
		if fsHits, ok := ds.scoreFastScanParallel(idx, query, pq, k, matched, totalLive); ok {
			hits = fsHits
		} else {
			hits = ds.scoreTopKFilteredBitset(corpus, pq, k, matched, totalLive)
		}
	} else {
		if fsHits, ok := ds.scoreFastScanParallel(idx, query, pq, k, nil, 0); ok {
			hits = fsHits
		} else {
			hits = ds.scoreTopKLiveUnfiltered(idx.entries, pq, k)
		}
	}
	results := make([]SearchResult, 0, len(hits))
	for _, h := range hits {
		entry := &idx.entries[h.Index]
		results = append(results, SearchResult{
			ID:       entry.id,
			Score:    h.Score,
			Text:     entry.text,
			Metadata: entry.metadata, // returned by reference; callers must not mutate
			Version:  entry.version,
		})
	}
	idx.mu.RUnlock()

	sortSearchResults(results)
	return results
}

func (idx *index) SearchParents(query []float32, k int, cfg parentSearchConfig) ([]ParentSearchResult, error) {
	if k <= 0 {
		return nil, nil
	}
	if cfg.childOverfetch > 0 {
		return nil, errors.New("corkscrewdb: WithChildOverfetch is unsupported for exact flat parent search in v1")
	}
	idx.mu.RLock()
	n := len(idx.entries)
	if n == 0 {
		idx.mu.RUnlock()
		return nil, nil
	}
	pq := idx.quantizer.PrepareQuery(query)
	best := make(map[string]ParentSearchResult)
	for i := 0; i < n; i++ {
		entry := idx.entries[i]
		if !entry.child || entry.dead {
			continue
		}
		if !matchesFilters(entry.parentMetadata, cfg.parentFilters) || !matchesFilters(entry.childMetadata, cfg.childFilters) {
			continue
		}
		score := idx.quantizer.InnerProductPrepared(entry.qv, pq)
		result := ParentSearchResult{
			ID:            entry.parentID,
			Score:         score,
			Text:          entry.parentText,
			Metadata:      cloneMetadata(entry.parentMetadata),
			Version:       entry.version,
			ChildID:       entry.childID,
			ChildScore:    score,
			ChildText:     entry.childText,
			ChildMetadata: cloneMetadata(entry.childMetadata),
		}
		current, ok := best[entry.parentID]
		if !ok || parentResultLess(current, result) {
			best[entry.parentID] = result
		}
	}
	idx.mu.RUnlock()

	results := make([]ParentSearchResult, 0, len(best))
	for _, result := range best {
		results = append(results, result)
	}
	sortParentSearchResults(results)
	if len(results) > k {
		results = results[:k]
	}
	return results, nil
}

func sortParentSearchResults(results []ParentSearchResult) {
	sort.Slice(results, func(i, j int) bool {
		return parentResultLess(results[j], results[i])
	})
}

func parentResultLess(a, b ParentSearchResult) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	if a.ID != b.ID {
		return a.ID > b.ID
	}
	return a.ChildID > b.ChildID
}

func (idx *index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	n := 0
	for i := range idx.entries {
		if !idx.entries[i].dead {
			n++
		}
	}
	return n
}

// putAt writes a quantized row at an explicit slot, growing the entries slice as
// needed and reviving a previously tombstoned slot. Used by the HNSW graph (D2)
// which owns slot assignment via the free-list. The slot's previous id (if any)
// is dropped from idIndex.
func (idx *index) putAt(pos int, id string, qv turboquant.IPQuantized, text string, metadata map[string]string, version uint64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for len(idx.entries) <= pos {
		idx.entries = append(idx.entries, indexEntry{dead: true})
	}
	if !idx.entries[pos].child && !idx.entries[pos].dead {
		idx.metaIdx.ClearSlot(pos, idx.entries[pos].metadata)
	}
	if old := idx.entries[pos].id; old != "" {
		if p, ok := idx.idIndex[old]; ok && p == pos {
			delete(idx.idIndex, old)
		}
	}
	idx.entries[pos] = indexEntry{
		id:       id,
		qv:       cloneQuantized(qv),
		text:     text,
		metadata: cloneMetadata(metadata),
		version:  version,
	}
	idx.idIndex[id] = pos
	idx.metaIdx.SetSlot(pos, idx.entries[pos].metadata)
	idx.mutationGen++
}

// tombstoneAt marks the slot at pos dead and removes its id from idIndex. The row
// (codes/metadata) stays in place until putAt overwrites it on reuse.
func (idx *index) tombstoneAt(pos int) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if pos < 0 || pos >= len(idx.entries) {
		return
	}
	if !idx.entries[pos].child && !idx.entries[pos].dead {
		idx.metaIdx.ClearSlot(pos, idx.entries[pos].metadata)
	}
	id := idx.entries[pos].id
	if p, ok := idx.idIndex[id]; ok && p == pos {
		delete(idx.idIndex, id)
	}
	idx.entries[pos].dead = true
	idx.mutationGen++
}

type searchHeap []SearchResult

func (h searchHeap) Len() int           { return len(h) }
func (h searchHeap) Less(i, j int) bool { return h[i].Score < h[j].Score }
func (h searchHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *searchHeap) Push(x any)        { *h = append(*h, x.(SearchResult)) }
func (h *searchHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
