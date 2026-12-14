package corkscrewdb

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"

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

type fastScanState struct {
	gen       uint64
	corpus    *turboquant.FastScanCorpus
	rowToSlot []int
}

type index struct {
	mu               sync.RWMutex
	quantizer        *turboquant.IPQuantizer
	entries          []indexEntry
	idIndex          map[string]int
	metaIdx          *metaIndex
	mutationGen      uint64 // incremented under mu.Lock() on every mutation
	liveCount        int    // number of entries with !dead (Len is O(1))
	childCount       int    // number of child entries (dead or live)
	childrenByParent map[string][]string

	// Lazily packed 32-vector transposed FastScanCorpus for SIMD ADC scans.
	// Lock order invariant: always idx.mu -> idx.fsMu (never reversed).
	// fsState is published via atomic.Pointer for lock-free reads; fsRebuildGen
	// is bumped only on update/remove (not pure appends, which Append incrementally).
	fsMu              sync.Mutex
	fsState           atomic.Pointer[fastScanState]
	fsRebuildGen      uint64
	fsBuiltRebuildGen uint64
	fsScorePool       sync.Pool
	pqPool            sync.Pool
	fqPool            sync.Pool

	// rowToEntry/liveCount cache for corpusRowMapLocked, keyed by mutationGen.
	// Guarded by idx.mu (write-held when refreshed, see corpusRowMapLocked).
	rowToEntry  []int
	rowMapGen   uint64
	rowMapValid bool
}

func (idx *index) ensureFastScanLocked() (*turboquant.FastScanCorpus, []int) {
	if idx.quantizer == nil || idx.quantizer.BitWidth() > 5 {
		return nil, nil
	}
	idx.fsMu.Lock()
	defer idx.fsMu.Unlock()
	if cur := idx.fsState.Load(); cur != nil && cur.gen == idx.mutationGen && idx.fsBuiltRebuildGen == idx.fsRebuildGen {
		return cur.corpus, cur.rowToSlot
	}
	live := 0
	for i := range idx.entries {
		if !idx.entries[i].child && !idx.entries[i].dead {
			live++
		}
	}
	if live < fastScanMinRows {
		idx.fsState.Store(&fastScanState{gen: idx.mutationGen})
		idx.fsBuiltRebuildGen = idx.fsRebuildGen
		return nil, nil
	}
	fs := turboquant.NewFastScanCorpusCap(idx.quantizer, live)
	rowToSlot := make([]int, 0, live)
	for i := range idx.entries {
		e := &idx.entries[i]
		if e.child || e.dead {
			continue
		}
		fs.Append(e.qv)
		rowToSlot = append(rowToSlot, i)
	}
	idx.fsState.Store(&fastScanState{gen: idx.mutationGen, corpus: fs, rowToSlot: rowToSlot})
	idx.fsBuiltRebuildGen = idx.fsRebuildGen
	return fs, rowToSlot
}

// fastScanBumpRebuildLocked marks the cached FastScan corpus stale. Caller holds mu.Lock.
func (idx *index) fastScanBumpRebuildLocked() { idx.fsRebuildGen++ }

// fastScanAppendLocked incrementally appends one row to the cached FastScan
// corpus on a pure-append write. No-op when no corpus is built or a rebuild
// is pending. Caller holds mu.Lock and has already bumped mutationGen.
func (idx *index) fastScanAppendLocked(qv turboquant.IPQuantized, slot int) {
	if idx.quantizer == nil || idx.quantizer.BitWidth() > 5 {
		return
	}
	idx.fsMu.Lock()
	defer idx.fsMu.Unlock()
	cur := idx.fsState.Load()
	if cur == nil || cur.corpus == nil || idx.fsBuiltRebuildGen != idx.fsRebuildGen {
		return
	}
	cur.corpus.Append(qv)
	// Amortized O(1): append in place. cur.rowToSlot is only read under fsMu
	// (via ensureFastScanLocked) and under idx.mu, and writers hold idx.mu.Lock.
	rowToSlot := append(cur.rowToSlot, slot)
	idx.fsState.Store(&fastScanState{gen: idx.mutationGen, corpus: cur.corpus, rowToSlot: rowToSlot})
}

// fastScanAppendBatchLocked appends many rows to the cached FastScan corpus in
// one pass (single state publish). Caller holds mu.Lock.
func (idx *index) fastScanAppendBatchLocked(qvs []turboquant.IPQuantized, slots []int) {
	if len(qvs) == 0 || idx.quantizer == nil || idx.quantizer.BitWidth() > 5 {
		return
	}
	idx.fsMu.Lock()
	defer idx.fsMu.Unlock()
	cur := idx.fsState.Load()
	if cur == nil || cur.corpus == nil || idx.fsBuiltRebuildGen != idx.fsRebuildGen {
		return
	}
	for i := range qvs {
		cur.corpus.Append(qvs[i])
	}
	rowToSlot := append(cur.rowToSlot, slots...)
	idx.fsState.Store(&fastScanState{gen: idx.mutationGen, corpus: cur.corpus, rowToSlot: rowToSlot})
}

// corpusRowMapLocked returns the cached row->entry-slot map and live (non-child,
// non-dead) row count, keyed by mutationGen. Caller holds idx.mu (R or W).
// The cache is refreshed lazily; callers can skip the O(N) corpusSnapshotLocked
// copy whenever mutationGen has not changed.
func (idx *index) corpusRowMapLocked() ([]int, int) {
	if idx.rowMapGen == idx.mutationGen && idx.rowMapValid {
		return idx.rowToEntry, idx.liveCount
	}
	rows := make([]int, 0, idx.liveCount)
	for i := range idx.entries {
		if idx.entries[i].child || idx.entries[i].dead {
			continue
		}
		rows = append(rows, i)
	}
	idx.rowToEntry = rows
	idx.rowMapGen = idx.mutationGen
	idx.rowMapValid = true
	return rows, len(rows)
}

func (idx *index) prepareQueryPooled(query []float32) *turboquant.PreparedQuery {
	var pq *turboquant.PreparedQuery
	if v := idx.pqPool.Get(); v != nil {
		pq = v.(*turboquant.PreparedQuery)
	} else {
		p := idx.quantizer.AllocPreparedQuery()
		pq = &p
	}
	idx.quantizer.PrepareQueryTo(pq, query)
	return pq
}

func (idx *index) releasePreparedQuery(pq *turboquant.PreparedQuery) {
	if pq != nil {
		idx.pqPool.Put(pq)
	}
}

func (idx *index) prepareFastScanQueryPooled(query []float32) *turboquant.FastScanQuery {
	var fq *turboquant.FastScanQuery
	if v := idx.fqPool.Get(); v != nil {
		fq = v.(*turboquant.FastScanQuery)
	} else {
		f := idx.quantizer.AllocFastScanQuery()
		fq = &f
	}
	idx.quantizer.PrepareFastScanQueryTo(fq, query)
	return fq
}

func (idx *index) releaseFastScanQuery(fq *turboquant.FastScanQuery) {
	if fq != nil {
		idx.fqPool.Put(fq)
	}
}

func (idx *index) childTrackAddLocked(parentID, entryID string) {
	if idx.childrenByParent == nil {
		idx.childrenByParent = make(map[string][]string)
	}
	idx.childrenByParent[parentID] = append(idx.childrenByParent[parentID], entryID)
	idx.childCount++
}

func (idx *index) childTrackRemoveLocked(parentID, entryID string) {
	list := idx.childrenByParent[parentID]
	for i, id := range list {
		if id == entryID {
			list[i] = list[len(list)-1]
			idx.childrenByParent[parentID] = list[:len(list)-1]
			if len(list)-1 == 0 {
				delete(idx.childrenByParent, parentID)
			}
			break
		}
	}
	idx.childCount--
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
		quantizer:        q,
		entries:          make([]indexEntry, 0),
		idIndex:          make(map[string]int),
		metaIdx:          newMetaIndex(),
		childrenByParent: make(map[string][]string),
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
	var appQVs []turboquant.IPQuantized
	var appSlots []int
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
			if idx.entries[pos].child {
				idx.childTrackRemoveLocked(idx.entries[pos].parentID, idx.entries[pos].id)
			}
			if idx.entries[pos].dead {
				idx.liveCount++
			}
			idx.entries[pos] = entry
			idx.metaIdx.SetSlot(pos, entry.metadata)
			idx.mutationGen++
			idx.fastScanBumpRebuildLocked()
			continue
		}
		pos := len(idx.entries)
		idx.idIndex[id] = pos
		idx.entries = append(idx.entries, entry)
		idx.liveCount++
		idx.metaIdx.SetSlot(pos, entry.metadata)
		idx.mutationGen++
		appQVs = append(appQVs, entry.qv)
		appSlots = append(appSlots, pos)
	}
	// Batch-append new rows into the cached FastScan corpus once. Updates to
	// existing slots bump the rebuild generation inside the loop above, which
	// makes this a no-op so the cache is rebuilt lazily instead.
	idx.fastScanAppendBatchLocked(appQVs, appSlots)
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
	if idx.childCount == 0 {
		return
	}
	childIDs := append([]string(nil), idx.childrenByParent[parentID]...)
	delete(idx.childrenByParent, parentID)
	for _, cid := range childIDs {
		if pos, ok := idx.idIndex[cid]; ok {
			idx.removeAtLocked(pos)
		}
	}
}

func (idx *index) removeAtLocked(pos int) {
	last := len(idx.entries) - 1
	removed := idx.entries[pos]
	removedID := removed.id
	if removed.child {
		idx.childTrackRemoveLocked(removed.parentID, removed.id)
	}
	if !removed.dead {
		idx.liveCount--
	}
	if !removed.child && !removed.dead {
		idx.metaIdx.ClearSlot(pos, removed.metadata)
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
	idx.fastScanBumpRebuildLocked()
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
		if idx.entries[pos].child {
			idx.childTrackRemoveLocked(idx.entries[pos].parentID, idx.entries[pos].id)
		}
		if idx.entries[pos].dead {
			idx.liveCount++
		}
		idx.entries[pos] = entry
		idx.metaIdx.SetSlot(pos, entry.metadata)
		idx.mutationGen++
		idx.fastScanBumpRebuildLocked()
		return
	}
	pos := len(idx.entries)
	idx.idIndex[id] = pos
	idx.entries = append(idx.entries, entry)
	idx.liveCount++
	idx.metaIdx.SetSlot(pos, entry.metadata)
	idx.mutationGen++
	idx.fastScanAppendLocked(entry.qv, pos)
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
		if !idx.entries[pos].child {
			idx.childTrackAddLocked(parentID, id)
		} else if idx.entries[pos].parentID != parentID {
			idx.childTrackRemoveLocked(idx.entries[pos].parentID, idx.entries[pos].id)
			idx.childTrackAddLocked(parentID, id)
		}
		if idx.entries[pos].dead {
			idx.liveCount++
		}
		idx.entries[pos] = entry
		return
	}
	idx.idIndex[id] = len(idx.entries)
	idx.entries = append(idx.entries, entry)
	idx.liveCount++
	idx.childTrackAddLocked(parentID, id)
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
	pqPtr := idx.prepareQueryPooled(query)
	defer idx.releasePreparedQuery(pqPtr)
	pq := *pqPtr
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
	defer idx.mu.RUnlock()
	n := len(idx.entries)
	if n == 0 {
		return nil, nil
	}
	pqPtr := idx.prepareQueryPooled(query)
	defer idx.releasePreparedQuery(pqPtr)
	pq := *pqPtr
	type cand struct {
		slot  int
		score float32
	}
	best := make(map[string]cand)
	for i := 0; i < n; i++ {
		entry := idx.entries[i]
		if !entry.child || entry.dead {
			continue
		}
		if !matchesFilters(entry.parentMetadata, cfg.parentFilters) || !matchesFilters(entry.childMetadata, cfg.childFilters) {
			continue
		}
		if cur, ok := best[entry.parentID]; ok {
			if bound, prunable := pq.ScoreUpperBound(entry.qv.Norm, entry.qv.ResNorm); prunable && bound < cur.score {
				continue
			}
		}
		var score float32
		if len(entry.qv.MSE) > 0 || len(entry.qv.Signs) > 0 {
			score = idx.quantizer.InnerProductPreparedTrusted(entry.qv, pq)
		} else {
			score = idx.quantizer.InnerProductPrepared(entry.qv, pq)
		}
		cur, ok := best[entry.parentID]
		if !ok || score > cur.score || (score == cur.score && entry.childID < idx.entries[cur.slot].childID) {
			best[entry.parentID] = cand{slot: i, score: score}
		}
	}
	type pair struct {
		res  ParentSearchResult
		slot int
	}
	pairs := make([]pair, 0, len(best))
	for parentID, c := range best {
		pairs = append(pairs, pair{res: ParentSearchResult{ID: parentID, Score: c.score, ChildID: idx.entries[c.slot].childID, ChildScore: c.score}, slot: c.slot})
	}
	sort.Slice(pairs, func(i, j int) bool { return parentResultLess(pairs[j].res, pairs[i].res) })
	if len(pairs) > k {
		pairs = pairs[:k]
	}
	results := make([]ParentSearchResult, 0, len(pairs))
	for _, p := range pairs {
		entry := &idx.entries[p.slot]
		r := p.res
		r.Text = entry.parentText
		r.Metadata = cloneMetadata(entry.parentMetadata)
		r.Version = entry.version
		r.ChildText = entry.childText
		r.ChildMetadata = cloneMetadata(entry.childMetadata)
		results = append(results, r)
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
	return idx.liveCount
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
	oldEntry := idx.entries[pos]
	if !oldEntry.child && !oldEntry.dead {
		idx.metaIdx.ClearSlot(pos, oldEntry.metadata)
	}
	if oldEntry.child {
		idx.childTrackRemoveLocked(oldEntry.parentID, oldEntry.id)
	}
	if !oldEntry.dead {
		idx.liveCount--
	}
	if old := oldEntry.id; old != "" {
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
	idx.liveCount++
	idx.idIndex[id] = pos
	idx.metaIdx.SetSlot(pos, idx.entries[pos].metadata)
	idx.mutationGen++
	idx.fastScanBumpRebuildLocked()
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
	if !idx.entries[pos].dead {
		idx.liveCount--
	}
	id := idx.entries[pos].id
	if p, ok := idx.idIndex[id]; ok && p == pos {
		delete(idx.idIndex, id)
	}
	idx.entries[pos].dead = true
	idx.mutationGen++
	idx.fastScanBumpRebuildLocked()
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
