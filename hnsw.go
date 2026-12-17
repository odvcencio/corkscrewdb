package corkscrewdb

import (
	"math"
	"math/rand"
	"sort"
	"sync"

	"m31labs.dev/turboquant"
)

func defaultHNSWParams() HNSWParams {
	return HNSWParams{M: 16, EfConstruction: 200, EfSearch: 50}
}

// hnswIndex wraps a flat index with an HNSW graph for sub-linear search.
type hnswIndex struct {
	mu        sync.RWMutex
	flat      *index      // stores all vectors + quantized data
	layers    [][][]int32 // layers[level][node] = neighbor indices
	maxLevel  int
	entryNode int
	params    HNSWParams
	rng       *rand.Rand
	degree    []int32 // layer-0 degree per node (LEANN hub detection)
	hubFactor float32 // a node is a hub when degree >= hubFactor*M

	// D2: tombstone delete + free-list + inbound-adjacency keyed on stable slots.
	freeList  []int32          // recycled (tombstoned) node slots, LIFO
	tombstone []bool           // parallel to nodes: logically removed
	idToNode  map[string]int32 // graph-owned identity (not borrowed from flat)
	nodeToID  []string         // node slot -> string ID
	inbound   [][]int32        // inbound[b] = nodes holding an out-edge to b (runtime only)

	// Zero-alloc generation-stamped visited buffers pooled across concurrent searches.
	visitedPool sync.Pool
}

type hnswVisited struct {
	marks []uint32
	gen   uint32
}

func (h *hnswIndex) acquireVisited(n int) *hnswVisited {
	var v *hnswVisited
	if raw := h.visitedPool.Get(); raw != nil {
		v = raw.(*hnswVisited)
	} else {
		v = &hnswVisited{}
	}
	if len(v.marks) < n {
		v.marks = make([]uint32, n)
		v.gen = 0
	}
	v.gen++
	if v.gen == 0 {
		clear(v.marks)
		v.gen = 1
	}
	return v
}

func (h *hnswIndex) releaseVisited(v *hnswVisited) {
	if v != nil {
		h.visitedPool.Put(v)
	}
}

// visit marks idx as visited in the current generation and returns true if it
// was already visited.
func (v *hnswVisited) visit(idx int32) bool {
	i := int(idx)
	if i < 0 {
		return true
	}
	if i >= len(v.marks) {
		grow := make([]uint32, i+1)
		copy(grow, v.marks)
		v.marks = grow
	}
	if v.marks[i] == v.gen {
		return true
	}
	v.marks[i] = v.gen
	return false
}

var _ indexer = (*hnswIndex)(nil)

func newHNSWIndex(dim, bitWidth int, seed int64, params HNSWParams) *hnswIndex {
	return newHNSWIndexWithQuantizer(turboquant.NewIPWithSeed(dim, bitWidth, seed), params)
}

func newHNSWIndexWithQuantizer(q *turboquant.IPQuantizer, params HNSWParams) *hnswIndex {
	if params.M <= 0 {
		params.M = 16
	}
	if params.EfConstruction <= 0 {
		params.EfConstruction = 200
	}
	if params.EfSearch <= 0 {
		params.EfSearch = 50
	}
	return &hnswIndex{
		flat:      newIndexWithQuantizer(q),
		layers:    nil,
		maxLevel:  -1,
		entryNode: -1,
		params:    params,
		rng:       rand.New(rand.NewSource(q.Seed())),
		hubFactor: 1.5,
		idToNode:  make(map[string]int32),
	}
}

// ensureTombstoneSlot grows tombstone/nodeToID/inbound so index i is addressable.
func (h *hnswIndex) ensureTombstoneSlot(i int) {
	for len(h.tombstone) <= i {
		h.tombstone = append(h.tombstone, false)
	}
	for len(h.nodeToID) <= i {
		h.nodeToID = append(h.nodeToID, "")
	}
	for len(h.inbound) <= i {
		h.inbound = append(h.inbound, nil)
	}
}

func (h *hnswIndex) addInbound(b, src int32) {
	h.ensureTombstoneSlot(int(b))
	h.inbound[b] = append(h.inbound[b], src)
}

func (h *hnswIndex) dropInbound(b, src int32) {
	if int(b) >= len(h.inbound) {
		return
	}
	// Remove exactly ONE occurrence: the same (src,b) edge can exist at multiple
	// layers, so inbound[b] holds src once per layer-edge. Dropping all would wipe
	// a sibling-layer edge's back-ref and corrupt the inverse-of-out-edges invariant.
	h.inbound[b] = removeOneFromSlice(h.inbound[b], src)
}

// setNeighbors replaces node a's neighbor list at level, updating inbound back-refs
// for every added/removed edge so inbound stays the exact inverse of out-edges.
func (h *hnswIndex) setNeighbors(level int, a int32, list []int32) {
	h.ensureLayerSlots(level, int(a))
	old := h.layers[level][a]
	for _, dst := range old {
		h.dropInbound(dst, a)
	}
	h.layers[level][a] = list
	for _, dst := range list {
		h.addInbound(dst, a)
	}
	if level == 0 {
		h.recomputeDegree(int(a))
	}
}

// addEdge appends a single out-edge a->b at level and records the inbound back-ref.
func (h *hnswIndex) addEdge(level int, a, b int32) {
	h.ensureLayerSlots(level, int(a))
	h.layers[level][a] = append(h.layers[level][a], b)
	h.addInbound(b, a)
	if level == 0 {
		h.recomputeDegree(int(a))
	}
}

// pickLiveEntry scans from the top layer down for any non-tombstoned node present
// at that layer; returns -1 (and the caller resets maxLevel) if none.
func (h *hnswIndex) pickLiveEntry() int {
	for level := len(h.layers) - 1; level >= 0; level-- {
		for node := range h.layers[level] {
			if int(node) < len(h.tombstone) && h.tombstone[node] {
				continue
			}
			if _, live := h.idToNode[h.nodeID(int32(node))]; live {
				return node
			}
		}
	}
	return -1
}

func (h *hnswIndex) nodeID(node int32) string {
	if int(node) < len(h.nodeToID) {
		return h.nodeToID[node]
	}
	return ""
}

func (h *hnswIndex) isTombstoned(node int) bool {
	return node < len(h.tombstone) && h.tombstone[node]
}

// scrubInbound removes all stale inbound edges into node (O(in-degree)) before the
// slot becomes live again — prevents phantom edges the heuristic never built.
func (h *hnswIndex) scrubInbound(node int32) {
	if int(node) >= len(h.inbound) {
		h.ensureTombstoneSlot(int(node))
		return
	}
	for _, src := range h.inbound[node] {
		for level := range h.layers {
			if int(src) < len(h.layers[level]) {
				h.layers[level][src] = removeFromSlice(h.layers[level][src], node)
			}
		}
		if int(src) < len(h.degree) && len(h.layers) > 0 && int(src) < len(h.layers[0]) {
			h.degree[src] = int32(len(h.layers[0][src]))
		}
	}
	h.inbound[node] = h.inbound[node][:0]
	h.tombstone[node] = false
	h.nodeToID[node] = "" // reassigned by caller
}

// allocSlot returns a slot for a new node: a scrubbed recycled slot from the
// free-list (O(in-degree) scrub) or a brand-new appended slot.
func (h *hnswIndex) allocSlot() int32 {
	if len(h.freeList) > 0 {
		node := h.freeList[len(h.freeList)-1]
		h.freeList = h.freeList[:len(h.freeList)-1]
		h.scrubInbound(node)
		return node
	}
	h.flat.mu.RLock()
	node := int32(len(h.flat.entries))
	h.flat.mu.RUnlock()
	h.ensureTombstoneSlot(int(node))
	return node
}

// ensureDegreeSlot grows the degree slice so that degree[nodeIdx] is addressable.
func (h *hnswIndex) ensureDegreeSlot(nodeIdx int) {
	for len(h.degree) <= nodeIdx {
		h.degree = append(h.degree, 0)
	}
}

// recomputeDegree resets a node's layer-0 degree from its current neighbor list.
func (h *hnswIndex) recomputeDegree(nodeIdx int) {
	h.ensureDegreeSlot(nodeIdx)
	if len(h.layers) > 0 && nodeIdx < len(h.layers[0]) {
		h.degree[nodeIdx] = int32(len(h.layers[0][nodeIdx]))
	} else {
		h.degree[nodeIdx] = 0
	}
}

func (h *hnswIndex) Dim() int      { return h.flat.Dim() }
func (h *hnswIndex) BitWidth() int { return h.flat.BitWidth() }

func (h *hnswIndex) Len() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.flat.Len()
}

// randomLevel returns a random level for a new node using a geometric
// distribution with parameter 1/ln(M).
func (h *hnswIndex) randomLevel() int {
	ml := 1.0 / math.Log(float64(h.params.M))
	level := int(-math.Log(h.rng.Float64()+1e-18) * ml)
	if level < 0 {
		level = 0
	}
	return level
}

// maxNeighbors returns the max neighbor count for a given level.
// Level 0 gets 2*M connections; higher levels get M.
func (h *hnswIndex) maxNeighbors(level int) int {
	if level == 0 {
		return h.params.M * 2
	}
	return h.params.M
}

// ensureLayerSlots grows layers and per-layer slices so that layers[level][nodeIdx] is valid.
func (h *hnswIndex) ensureLayerSlots(level, nodeIdx int) {
	for len(h.layers) <= level {
		h.layers = append(h.layers, nil)
	}
	for len(h.layers[level]) <= nodeIdx {
		h.layers[level] = append(h.layers[level], nil)
	}
}

func (h *hnswIndex) Add(id string, vec []float32, text string, metadata map[string]string, version uint64) {
	qv := h.flat.quantizer.Quantize(vec)
	h.mu.Lock()
	defer h.mu.Unlock()

	h.addQuantizedLocked(id, qv, text, metadata, version, vec)
}

// AddQuantized inserts a node from stored codes only (no raw vector). The
// graph-positioning query is reconstructed from the codes via Dequantize, so
// construction never touches the raw store. Traversal already scores neighbors
// on codes, so graph quality is unchanged versus the raw path.
func (h *hnswIndex) AddQuantized(id string, qv turboquant.IPQuantized, text string, metadata map[string]string, version uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.addQuantizedLocked(id, qv, text, metadata, version, nil)
}

// addQuantizedLocked is the shared insert path. The GRAPH owns slot assignment:
// updates tombstone the old slot (so the update also flows through the scrub
// path), then a fresh/recycled slot is allocated, the flat row written at that
// slot via putAt, and the node wired into the graph. queryVec, when non-nil, is
// the raw positioning vector; otherwise it is reconstructed from the codes.
func (h *hnswIndex) addQuantizedLocked(id string, qv turboquant.IPQuantized, text string, metadata map[string]string, version uint64, queryVec []float32) {
	if _, isUpdate := h.idToNode[id]; isUpdate {
		h.removeLocked(id)
	}

	node := h.allocSlot()
	h.flat.putAt(int(node), id, qv, text, metadata, version)

	h.ensureTombstoneSlot(int(node))
	h.idToNode[id] = node
	h.nodeToID[node] = id
	h.tombstone[node] = false

	if queryVec == nil {
		queryVec = h.flat.quantizer.Dequantize(qv) // code-only positioning vector
	}
	h.insertNode(int(node), queryVec)
}

// insertNode wires nodeIdx into the graph using queryVec to position it.
func (h *hnswIndex) insertNode(nodeIdx int, queryVec []float32) {
	nodeLevel := h.randomLevel()

	// Ensure all layers up to nodeLevel have a slot for this node.
	for level := 0; level <= nodeLevel; level++ {
		h.ensureLayerSlots(level, nodeIdx)
	}
	// Layer 0 always needs a slot.
	h.ensureLayerSlots(0, nodeIdx)

	if h.entryNode < 0 {
		h.entryNode = nodeIdx
		h.maxLevel = nodeLevel
		return
	}

	pqPtr := h.flat.prepareQueryPooled(queryVec)
	defer h.flat.releasePreparedQuery(pqPtr)
	pq := *pqPtr

	// Greedy traverse from top level down to nodeLevel+1.
	current := h.entryNode
	for level := h.maxLevel; level > nodeLevel; level-- {
		current = h.greedyClosest(current, pq, level)
	}

	// Insert at each level from min(nodeLevel, maxLevel) down to 0.
	topInsert := nodeLevel
	if topInsert > h.maxLevel {
		topInsert = h.maxLevel
	}
	for level := topInsert; level >= 0; level-- {
		cands := h.searchLayerCandidates(current, pq, h.params.EfConstruction, level)
		selected := h.selectNeighborsHeuristic(cands, h.maxNeighbors(level))

		// Forward edges nodeIdx -> selected (setNeighbors maintains inbound+degree).
		h.setNeighbors(level, int32(nodeIdx), selected)

		// Add back-edges selected -> nodeIdx and prune if over limit.
		maxN := h.maxNeighbors(level)
		for _, neighbor := range selected {
			ni := int(neighbor)
			h.addEdge(level, neighbor, int32(nodeIdx))
			if len(h.layers[level][ni]) > maxN {
				pruned := h.pruneNeighborsHeuristic(ni, h.layers[level][ni], maxN)
				h.setNeighbors(level, neighbor, pruned)
			}
		}

		if len(cands) > 0 {
			current = int(cands[0].idx)
		}
	}

	if nodeLevel > h.maxLevel {
		h.maxLevel = nodeLevel
		h.entryNode = nodeIdx
	}
}

// greedyClosest walks level's graph from start, greedily moving to the
// neighbor with the highest inner product until no improvement.
func (h *hnswIndex) greedyClosest(start int, pq turboquant.PreparedQuery, level int) int {
	if level >= len(h.layers) || start >= len(h.layers[level]) {
		return start
	}
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()
	return h.greedyClosestLocked(start, pq, level)
}

// greedyClosestLocked is greedyClosest for callers that ALREADY hold
// h.flat.mu.RLock(). It must not acquire the lock itself: a reentrant RLock can
// deadlock against a pending writer.
func (h *hnswIndex) greedyClosestLocked(start int, pq turboquant.PreparedQuery, level int) int {
	if level >= len(h.layers) || start >= len(h.layers[level]) {
		return start
	}
	current := start
	if current >= len(h.flat.entries) {
		return start
	}
	bestScore := h.flat.quantizer.InnerProductPreparedTrusted(h.flat.entries[current].qv, pq)
	for {
		improved := false
		for _, ni := range h.layers[level][current] {
			n := int(ni)
			if n >= len(h.flat.entries) || h.isTombstoned(n) {
				continue
			}
			score := h.flat.quantizer.InnerProductPreparedTrusted(h.flat.entries[n].qv, pq)
			if score > bestScore {
				bestScore = score
				current = n
				improved = true
			}
		}
		if !improved {
			break
		}
	}
	return current
}

// hnswCandidate is used internally by searchLayer and the candidate heaps.
type hnswCandidate struct {
	idx   int32
	score float32
}

// hnswHeapPool recycles the candidate/result heap backing arrays across searches.
var hnswHeapPool = sync.Pool{New: func() any { return &hnswHeaps{} }}

// hnswHeaps holds the concrete typed heaps used by one beam search.
type hnswHeaps struct {
	cand []hnswCandidate // max-heap by score (best on top)
	res  []hnswCandidate // min-heap by score (worst on top)
}

func (hp *hnswHeaps) candPush(c hnswCandidate) {
	hp.cand = append(hp.cand, c)
	i := len(hp.cand) - 1
	for i > 0 {
		p := (i - 1) / 2
		if hp.cand[p].score >= hp.cand[i].score {
			break
		}
		hp.cand[p], hp.cand[i] = hp.cand[i], hp.cand[p]
		i = p
	}
}

func (hp *hnswHeaps) candPop() hnswCandidate {
	top := hp.cand[0]
	last := len(hp.cand) - 1
	hp.cand[0] = hp.cand[last]
	hp.cand = hp.cand[:last]
	i, n := 0, last
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < n && hp.cand[l].score > hp.cand[m].score {
			m = l
		}
		if r < n && hp.cand[r].score > hp.cand[m].score {
			m = r
		}
		if m == i {
			break
		}
		hp.cand[i], hp.cand[m] = hp.cand[m], hp.cand[i]
		i = m
	}
	return top
}

func (hp *hnswHeaps) resPush(c hnswCandidate) {
	hp.res = append(hp.res, c)
	i := len(hp.res) - 1
	for i > 0 {
		p := (i - 1) / 2
		if hp.res[p].score <= hp.res[i].score {
			break
		}
		hp.res[p], hp.res[i] = hp.res[i], hp.res[p]
		i = p
	}
}

func (hp *hnswHeaps) resPop() hnswCandidate {
	top := hp.res[0]
	last := len(hp.res) - 1
	hp.res[0] = hp.res[last]
	hp.res = hp.res[:last]
	i, n := 0, last
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < n && hp.res[l].score < hp.res[m].score {
			m = l
		}
		if r < n && hp.res[r].score < hp.res[m].score {
			m = r
		}
		if m == i {
			break
		}
		hp.res[i], hp.res[m] = hp.res[m], hp.res[i]
		i = m
	}
	return top
}

// beamSearchLocked runs the layer-level beam search. The caller MUST hold
// h.flat.mu.RLock(). When filterBits is non-nil, every neighbor is still expanded
// for graph connectivity, but only nodes that are in filterBits and are not
// child entries are admitted to the result set. Results are returned as
// (idx, score) sorted by descending score.
func (h *hnswIndex) beamSearchLocked(entry int, pq turboquant.PreparedQuery, ef int, level int, filterBits *roaringBitset) []hnswCandidate {
	if level >= len(h.layers) || entry >= len(h.flat.entries) {
		return nil
	}
	visited := h.acquireVisited(len(h.flat.entries))
	defer h.releaseVisited(visited)
	visited.visit(int32(entry))

	hp := hnswHeapPool.Get().(*hnswHeaps)
	hp.cand = hp.cand[:0]
	hp.res = hp.res[:0]
	defer hnswHeapPool.Put(hp)

	admit := func(idx int) bool {
		if h.isTombstoned(idx) {
			return false
		}
		if filterBits != nil {
			return !h.flat.entries[idx].child && filterBits.Contains(idx)
		}
		return true
	}

	entryScore := h.flat.quantizer.InnerProductPreparedTrusted(h.flat.entries[entry].qv, pq)
	hp.candPush(hnswCandidate{int32(entry), entryScore})
	if admit(entry) {
		hp.resPush(hnswCandidate{int32(entry), entryScore})
	}

	for len(hp.cand) > 0 {
		c := hp.candPop()
		if len(hp.res) >= ef && c.score < hp.res[0].score {
			break
		}
		ni := int(c.idx)
		if ni >= len(h.layers[level]) {
			continue
		}
		for _, neighbor := range h.layers[level][ni] {
			if visited.visit(neighbor) {
				continue
			}
			n := int(neighbor)
			if n >= len(h.flat.entries) || h.isTombstoned(n) {
				continue
			}
			score := h.flat.quantizer.InnerProductPreparedTrusted(h.flat.entries[n].qv, pq)
			// Always expand (connectivity); admission to results is filtered.
			if len(hp.res) < ef || score > hp.res[0].score {
				hp.candPush(hnswCandidate{neighbor, score})
				if admit(n) {
					hp.resPush(hnswCandidate{neighbor, score})
					if len(hp.res) > ef {
						hp.resPop()
					}
				}
			}
		}
	}

	out := make([]hnswCandidate, len(hp.res))
	for i := len(out) - 1; i >= 0; i-- {
		out[i] = hp.resPop()
	}
	return out
}

// searchLayer runs a beam search on the given layer, returning up to ef
// candidate node indices sorted by descending similarity.
func (h *hnswIndex) searchLayer(entry int, pq turboquant.PreparedQuery, ef int, level int) []int32 {
	if level >= len(h.layers) {
		return nil
	}
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()
	cands := h.beamSearchLocked(entry, pq, ef, level, nil)
	out := make([]int32, len(cands))
	for i, c := range cands {
		out[i] = c.idx
	}
	return out
}

// searchLayerCandidates is searchLayer that returns (idx, score) candidates sorted
// by descending similarity, for use by the RNG selection heuristic (build path,
// no filter).
func (h *hnswIndex) searchLayerCandidates(entry int, pq turboquant.PreparedQuery, ef int, level int) []hnswCandidate {
	if level >= len(h.layers) {
		return nil
	}
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()
	return h.beamSearchLocked(entry, pq, ef, level, nil)
}

// selectNeighborsHeuristic implements Malkov–Yashunin Algorithm 4: relative-
// neighborhood-graph pruning over candidates already sorted by descending sim
// to the inserted node q. A candidate c is dropped when some already-kept r is
// closer to c than q is to c (r "covers" c), keeping diverse/long-range edges.
// extendCandidates backfills from the discarded set to reach m so a node is never
// less connected than the old top-M for the same candidate set. Distances are
// code-only via InnerProductPrepared (no raw store).
//
// The selector reads h.flat.entries; callers do NOT hold h.flat.mu, so it takes
// the read lock internally.
func (h *hnswIndex) selectNeighborsHeuristic(candidates []hnswCandidate, m int) []int32 {
	if len(candidates) <= m {
		out := make([]int32, len(candidates))
		for i, c := range candidates {
			out[i] = c.idx
		}
		return out
	}
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()

	type kept struct {
		idx int32
		pq  *turboquant.PreparedQuery
	}
	keptList := make([]kept, 0, m)
	discarded := make([]int32, 0, len(candidates))
	var pqs []*turboquant.PreparedQuery
	defer func() {
		for _, p := range pqs {
			h.flat.releasePreparedQuery(p)
		}
	}()
	prepFor := func(idx int32) *turboquant.PreparedQuery {
		approx := h.flat.quantizer.Dequantize(h.flat.entries[int(idx)].qv)
		p := h.flat.prepareQueryPooled(approx)
		pqs = append(pqs, p)
		return p
	}
	for _, c := range candidates {
		if len(keptList) >= m {
			discarded = append(discarded, c.idx)
			continue
		}
		if int(c.idx) >= len(h.flat.entries) {
			continue
		}
		keep := true
		for _, r := range keptList {
			// sim(c, r): score c's codes against r's prepared query.
			simCR := h.flat.quantizer.InnerProductPrepared(h.flat.entries[int(c.idx)].qv, *r.pq)
			if simCR > c.score { // r is closer to c than q is to c → c is redundant
				keep = false
				break
			}
		}
		if keep {
			var pq *turboquant.PreparedQuery
			if len(keptList)+1 < m {
				pq = prepFor(c.idx)
			}
			keptList = append(keptList, kept{idx: c.idx, pq: pq})
		} else {
			discarded = append(discarded, c.idx)
		}
	}
	// extendCandidates: backfill from discarded (closest-first order preserved) to m.
	for _, idx := range discarded {
		if len(keptList) >= m {
			break
		}
		keptList = append(keptList, kept{idx: idx})
	}
	out := make([]int32, len(keptList))
	for i, k := range keptList {
		out[i] = k.idx
	}
	return out
}

// pruneNeighborsHeuristic re-prunes an overflowing layer-0 (or any-layer) neighbor
// list of nodeIdx back to maxN using the RNG heuristic against nodeIdx as the query,
// with LEANN hub protection: an edge to a hub neighbor is exempt from the RNG
// domination test and only dropped if the list still exceeds maxN after all non-hub
// edges are considered. Callers do NOT hold h.flat.mu.
//
// Note: hub protection is applied here (overflow re-prune) but NOT in
// selectNeighborsHeuristic (initial neighbor selection). This is a known
// recall/quality limitation: a hub that would be dominated at insert time may
// gain the edge only after the first overflow re-prune. Exact rescoring at
// query time compensates; graph recall is not materially affected.
func (h *hnswIndex) pruneNeighborsHeuristic(nodeIdx int, neighbors []int32, maxN int) []int32 {
	if len(neighbors) <= maxN {
		return neighbors
	}
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()
	if nodeIdx >= len(h.flat.entries) {
		return neighbors
	}
	approx := h.flat.quantizer.Dequantize(h.flat.entries[nodeIdx].qv)
	pqNodePtr := h.flat.prepareQueryPooled(approx)
	defer h.flat.releasePreparedQuery(pqNodePtr)
	pqNode := *pqNodePtr
	// Score each neighbor vs nodeIdx, sort descending (closest first).
	cands := make([]hnswCandidate, 0, len(neighbors))
	for _, ni := range neighbors {
		if int(ni) >= len(h.flat.entries) {
			continue
		}
		s := h.flat.quantizer.InnerProductPrepared(h.flat.entries[int(ni)].qv, pqNode)
		cands = append(cands, hnswCandidate{idx: ni, score: s})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score > cands[j].score
		}
		return cands[i].idx < cands[j].idx // deterministic tie-break
	})
	isHub := func(idx int32) bool {
		return int(idx) < len(h.degree) && float32(h.degree[idx]) >= h.hubFactor*float32(h.params.M)
	}
	type kept struct {
		idx int32
		pq  *turboquant.PreparedQuery
	}
	keptList := make([]kept, 0, maxN)
	var pqs []*turboquant.PreparedQuery
	defer func() {
		for _, p := range pqs {
			h.flat.releasePreparedQuery(p)
		}
	}()
	// prepFor is only invoked when the kept entry may still be compared against,
	// i.e. not for the last slot we can fill (no later candidate will read it).
	prepFor := func(idx int32) *turboquant.PreparedQuery {
		a := h.flat.quantizer.Dequantize(h.flat.entries[int(idx)].qv)
		p := h.flat.prepareQueryPooled(a)
		pqs = append(pqs, p)
		return p
	}
	for _, c := range cands {
		if len(keptList) >= maxN {
			break
		}
		last := len(keptList)+1 >= maxN
		if isHub(c.idx) { // hub edges exempt from RNG domination
			var pq *turboquant.PreparedQuery
			if !last {
				pq = prepFor(c.idx)
			}
			keptList = append(keptList, kept{idx: c.idx, pq: pq})
			continue
		}
		keep := true
		for _, r := range keptList {
			simCR := h.flat.quantizer.InnerProductPrepared(h.flat.entries[int(c.idx)].qv, *r.pq)
			if simCR > c.score {
				keep = false
				break
			}
		}
		if keep {
			var pq *turboquant.PreparedQuery
			if !last {
				pq = prepFor(c.idx)
			}
			keptList = append(keptList, kept{idx: c.idx, pq: pq})
		}
	}
	out := make([]int32, len(keptList))
	for i, k := range keptList {
		out[i] = k.idx
	}
	return out
}

func (h *hnswIndex) Remove(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.removeLocked(id)
}

// compactedLayers returns the graph layers with tombstoned slots dropped and all
// node indices remapped to the dense live ordering. The remap is identical to the
// one snapshotEntries() produces (iterate slots in order, skip dead), so the saved
// positional layers line up with the saved node IDs. Caller holds h.mu (read is
// fine for marshalling). hasTomb reports whether any compaction was needed.
func (h *hnswIndex) compactedLayers() (layers [][][]int32, entryNode int, maxLevel int, hasTomb bool) {
	// Build oldSlot -> newIndex over live slots in slot order.
	liveCount := 0
	maxSlot := 0
	if len(h.layers) > 0 {
		maxSlot = len(h.layers[0])
	}
	if len(h.tombstone) > maxSlot {
		maxSlot = len(h.tombstone)
	}
	remap := make([]int32, maxSlot)
	for i := range remap {
		remap[i] = -1
	}
	// Authority: a slot is live iff its flat row exists and is not dead. This
	// matches snapshotEntries() exactly so saved layers line up with saved IDs.
	h.flat.mu.RLock()
	flatLen := len(h.flat.entries)
	deadAt := func(slot int) bool {
		if slot >= flatLen {
			return true
		}
		return h.flat.entries[slot].dead
	}
	for slot := 0; slot < maxSlot; slot++ {
		if deadAt(slot) {
			hasTomb = true
			continue
		}
		remap[slot] = int32(liveCount)
		liveCount++
	}
	h.flat.mu.RUnlock()
	if !hasTomb {
		// No tombstones: return layers verbatim (no copy needed for marshalling).
		return h.layers, h.entryNode, h.maxLevel, false
	}

	out := make([][][]int32, len(h.layers))
	for level := range h.layers {
		// Determine the highest remapped index present at this level so the level
		// slice keeps its original (sparse, shorter-for-higher-levels) shape.
		maxIdx := -1
		for slot := range h.layers[level] {
			if ni := remap[slot]; ni >= 0 && int(ni) > maxIdx {
				maxIdx = int(ni)
			}
		}
		dense := make([][]int32, maxIdx+1)
		for slot := range h.layers[level] {
			ni := remap[slot]
			if ni < 0 {
				continue // tombstoned source dropped
			}
			var nbrs []int32
			for _, dst := range h.layers[level][slot] {
				if int(dst) < len(remap) && remap[dst] >= 0 {
					nbrs = append(nbrs, remap[dst])
				}
			}
			dense[ni] = nbrs
		}
		out[level] = dense
	}
	en := -1
	if h.entryNode >= 0 && h.entryNode < len(remap) {
		en = int(remap[h.entryNode])
	}
	ml := h.maxLevel
	if en < 0 || (ml >= 0 && (ml >= len(out) || en >= len(out[ml]))) {
		// Entry node was tombstoned or no longer present at maxLevel: pick the
		// topmost live node as the new entry, matching pickLiveEntry semantics in
		// the remapped space.
		en, ml = -1, -1
		for level := len(out) - 1; level >= 0 && en < 0; level-- {
			for ni := range out[level] {
				en = ni
				ml = level
				break
			}
		}
		if en < 0 {
			en, ml = 0, 0
		}
	}
	return out, en, ml, true
}

// removeLocked tombstones a node: O(out-degree) drop of its own out-edges and the
// matching inbound back-refs, then frees the slot. The flat row stays in place
// (skipped at traversal) and is overwritten when the slot is reused (scrubInbound
// removes the surviving stale inbound edges at that point). Inbound back-refs from
// other live sources to this slot are deliberately left until reuse-scrub.
func (h *hnswIndex) removeLocked(id string) bool {
	node, ok := h.idToNode[id]
	if !ok {
		return false
	}

	// O(out-degree): drop node's own out-edges and the matching inbound back-refs.
	for level := range h.layers {
		if int(node) >= len(h.layers[level]) {
			continue
		}
		for _, dst := range h.layers[level][node] {
			h.dropInbound(dst, node)
		}
		h.layers[level][node] = nil
	}
	if int(node) < len(h.degree) {
		h.degree[node] = 0
	}

	h.ensureTombstoneSlot(int(node))
	h.tombstone[node] = true
	delete(h.idToNode, id)
	h.flat.tombstoneAt(int(node))
	h.freeList = append(h.freeList, node)

	// Re-pick a live entry if we tombstoned the entry node.
	if h.entryNode == int(node) {
		h.entryNode = h.pickLiveEntry()
		if h.entryNode < 0 {
			h.maxLevel = -1
		}
	}
	return true
}

func removeFromSlice(s []int32, val int32) []int32 {
	out := s[:0]
	for _, v := range s {
		if v != val {
			out = append(out, v)
		}
	}
	return out
}

// removeOneFromSlice removes the first occurrence of val, preserving the rest
// (including any duplicate occurrences). Used for inbound multiplicity.
func removeOneFromSlice(s []int32, val int32) []int32 {
	for i, v := range s {
		if v == val {
			last := len(s) - 1
			s[i] = s[last]
			return s[:last]
		}
	}
	return s
}

// searchCandidates runs the same HNSW traversal as Search but emits []candidate
// carrying each surviving hit's stored qv (BY-VALUE copy), text, and
// quantizedScore (the InnerProductPrepared it computes anyway), along with the
// prepared query source vector so rerankExact does not re-encode it.
//
// This helper exists because the public Search discards qv and text, which are
// needed for the drift-check exact rerank (Task 4 / §5). Keep Search itself
// UNCHANGED for the non-rerank path.
//
// The returned []candidate slice is self-contained: storedCode is copied by
// value under h.flat.mu.RLock() before the lock is released. The caller
// (collection.go searchVectorLocal HNSW branch) calls rerankExact with NO lock
// held — this is correct and safe.
func (h *hnswIndex) searchCandidates(query []float32, k int, filters []FilterOption) ([]candidate, []float32) {
	if k <= 0 {
		return nil, query
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := len(h.idToNode)
	if n == 0 || h.entryNode < 0 {
		return nil, query
	}

	// Small datasets: flat scan. flat.Search takes its own RLock; we do not hold it here.
	if n <= h.params.EfSearch {
		results := h.flat.Search(query, k, filters)
		return searchResultsToCandidates(h, results), query
	}

	pqPtr := h.flat.prepareQueryPooled(query)
	defer h.flat.releasePreparedQuery(pqPtr)
	pq := *pqPtr

	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()

	var filterBits *roaringBitset
	var filterTotalLive int
	if len(filters) > 0 && h.flat.metaIdx != nil {
		filterBits, filterTotalLive = h.flat.metaIdx.Match(filters)
		matchedCount := filterBits.Count()
		if matchedCount == 0 {
			return nil, query
		}
		fallbackCutoff := h.params.EfSearch
		if k*4 > fallbackCutoff {
			fallbackCutoff = k * 4
		}
		if matchedCount <= fallbackCutoff || (filterTotalLive > 0 && float64(matchedCount)/float64(filterTotalLive) < 0.05) {
			ds := newDefaultScorer(h.flat.quantizer)
			hits := ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: h.flat.entries}, pq, k, filterBits, filterTotalLive)
			return h.candidatesFromHitsLocked(hits), query
		}
	}

	current := h.entryNode
	if h.isTombstoned(current) {
		current = h.pickLiveEntry()
		if current < 0 {
			return nil, query
		}
	}
	for level := h.maxLevel; level >= 1; level-- {
		current = h.greedyClosestLocked(current, pq, level)
	}

	ef := h.searchEf(k, len(filters) > 0)
	raw := h.beamSearchLocked(current, pq, ef, 0, filterBits)

	resultHeap := make([]SearchResult, 0, k)
	slots := make([]int32, 0, k) // flat slot per admitted result (no idIndex re-lookup)
	for _, c := range raw {
		idx := int(c.idx)
		entry := &h.flat.entries[idx]
		if filterBits == nil && !matchesFilters(entry.metadata, filters) {
			continue
		}
		if len(resultHeap) < k {
			resultHeap = append(resultHeap, SearchResult{ID: entry.id, Score: c.score, Version: entry.version})
			slots = append(slots, c.idx)
		}
	}

	if filterBits != nil && len(resultHeap) < k && filterBits.Count() > len(resultHeap) {
		ds := newDefaultScorer(h.flat.quantizer)
		hits := ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: h.flat.entries}, pq, k, filterBits, filterTotalLive)
		return h.candidatesFromHitsLocked(hits), query
	}

	cands := make([]candidate, 0, len(resultHeap))
	for i, r := range resultHeap {
		pos := int(slots[i])
		entry := &h.flat.entries[pos]
		cands = append(cands, candidate{
			id:             entry.id,
			storedCode:     entry.qv,
			text:           entry.text,
			quantizedScore: r.Score,
			version:        entry.version,
			metadata:       cloneMetadata(entry.metadata),
		})
	}
	return cands, query
}

// searchWithOpts is Search with a per-call beam width override and an optional
// score floor. The graph is always traversed with full neighbor expansion for
// connectivity; only results with score >= minScore are admitted when
// hasMinScore is true. efOverride <= 0 uses the configured EfSearch (filtered
// searches still get the usual 4x widening).
func (h *hnswIndex) searchWithOpts(query []float32, k int, filters []FilterOption, efOverride int, minScore float32, hasMinScore bool) []SearchResult {
	if k <= 0 {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := len(h.idToNode)
	if n == 0 || h.entryNode < 0 {
		return nil
	}

	pqPtr := h.flat.prepareQueryPooled(query)
	defer h.flat.releasePreparedQuery(pqPtr)
	pq := *pqPtr

	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()

	admitScore := func(s float32) bool { return !hasMinScore || s >= minScore }

	var filterBits *roaringBitset
	if len(filters) > 0 && h.flat.metaIdx != nil {
		filterBits, _ = h.flat.metaIdx.Match(filters)
		if filterBits.Count() == 0 {
			return nil
		}
	}

	current := h.entryNode
	if h.isTombstoned(current) {
		current = h.pickLiveEntry()
		if current < 0 {
			return nil
		}
	}
	for level := h.maxLevel; level >= 1; level-- {
		current = h.greedyClosestLocked(current, pq, level)
	}

	ef := h.searchEf(k, len(filters) > 0)
	if efOverride > 0 {
		ef = efOverride
		if ef < k {
			ef = k
		}
	}
	raw := h.beamSearchLocked(current, pq, ef, 0, filterBits)

	out := make([]SearchResult, 0, k)
	for _, c := range raw {
		if len(out) >= k {
			break
		}
		if !admitScore(c.score) {
			continue
		}
		entry := &h.flat.entries[int(c.idx)]
		if filterBits == nil && !matchesFilters(entry.metadata, filters) {
			continue
		}
		out = append(out, SearchResult{
			ID:       entry.id,
			Score:    c.score,
			Text:     entry.text,
			Metadata: cloneMetadata(entry.metadata),
			Version:  entry.version,
		})
	}
	sortSearchResults(out)
	return out
}

// searchEf returns the beam width for a query.
func (h *hnswIndex) searchEf(k int, filtered bool) int {
	ef := h.params.EfSearch
	if filtered {
		ef *= 4
	}
	if ef < k {
		ef = k
	}
	return ef
}

// candidatesFromHitsLocked builds candidates from scored hits. Caller holds flat.mu.RLock.
func (h *hnswIndex) candidatesFromHitsLocked(hits []ScoredHit) []candidate {
	cands := make([]candidate, 0, len(hits))
	for _, hit := range hits {
		entry := &h.flat.entries[hit.Index]
		cands = append(cands, candidate{
			id:             entry.id,
			storedCode:     entry.qv,
			text:           entry.text,
			quantizedScore: hit.Score,
			version:        entry.version,
			metadata:       cloneMetadata(entry.metadata),
		})
	}
	return cands
}

// searchResultsToCandidates converts a []SearchResult (from flat scan fallback)
// into []candidate by copying qv BY VALUE from the flat index under its own
// RLock. It acquires h.flat.mu.RLock() internally, so it must be called WITHOUT
// h.flat.mu held (reentrant RLock can deadlock vs a pending writer). The
// returned candidates are self-contained; no lock needs to be held after return.
func searchResultsToCandidates(h *hnswIndex, results []SearchResult) []candidate {
	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()
	cands := make([]candidate, 0, len(results))
	for _, r := range results {
		pos, ok := h.flat.idIndex[r.ID]
		if !ok {
			continue
		}
		entry := &h.flat.entries[pos]
		cands = append(cands, candidate{
			id:             entry.id,
			storedCode:     entry.qv, // by-value copy; safe after lock release
			text:           entry.text,
			quantizedScore: r.Score,
			version:        entry.version,
			metadata:       cloneMetadata(entry.metadata),
		})
	}
	return cands
}

func (h *hnswIndex) Search(query []float32, k int, filters []FilterOption) []SearchResult {
	if k <= 0 {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := len(h.idToNode) // live count (tombstones excluded), O(1) under h.mu
	if n == 0 || h.entryNode < 0 {
		return nil
	}

	// For very small datasets, fall back to flat scan (skips dead rows internally).
	if n <= h.params.EfSearch {
		return h.flat.Search(query, k, filters)
	}

	pqPtr := h.flat.prepareQueryPooled(query)
	defer h.flat.releasePreparedQuery(pqPtr)
	pq := *pqPtr

	h.flat.mu.RLock()
	defer h.flat.mu.RUnlock()

	var filterBits *roaringBitset
	var filterTotalLive int
	if len(filters) > 0 && h.flat.metaIdx != nil {
		filterBits, filterTotalLive = h.flat.metaIdx.Match(filters)
		matchedCount := filterBits.Count()
		if matchedCount == 0 {
			return nil
		}
		fallbackCutoff := h.params.EfSearch
		if k*4 > fallbackCutoff {
			fallbackCutoff = k * 4
		}
		if matchedCount <= fallbackCutoff || (filterTotalLive > 0 && float64(matchedCount)/float64(filterTotalLive) < 0.05) {
			ds := newDefaultScorer(h.flat.quantizer)
			hits := ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: h.flat.entries}, pq, k, filterBits, filterTotalLive)
			return h.resultsFromHitsLocked(hits)
		}
	}

	current := h.entryNode
	if h.isTombstoned(current) {
		current = h.pickLiveEntry()
		if current < 0 {
			return nil
		}
	}
	for level := h.maxLevel; level >= 1; level-- {
		current = h.greedyClosestLocked(current, pq, level)
	}

	ef := h.searchEf(k, len(filters) > 0)
	raw := h.beamSearchLocked(current, pq, ef, 0, filterBits)

	resultHeap := make([]SearchResult, 0, k)
	for _, c := range raw {
		entry := &h.flat.entries[int(c.idx)]
		if filterBits == nil && !matchesFilters(entry.metadata, filters) {
			continue
		}
		if len(resultHeap) >= k {
			break
		}
		resultHeap = append(resultHeap, SearchResult{
			ID:       entry.id,
			Score:    c.score,
			Text:     entry.text,
			Metadata: cloneMetadata(entry.metadata),
			Version:  entry.version,
		})
	}

	if filterBits != nil && len(resultHeap) < k && filterBits.Count() > len(resultHeap) {
		ds := newDefaultScorer(h.flat.quantizer)
		hits := ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: h.flat.entries}, pq, k, filterBits, filterTotalLive)
		return h.resultsFromHitsLocked(hits)
	}

	sortSearchResults(resultHeap)
	return resultHeap
}

// resultsFromHitsLocked converts scored hits into sorted SearchResults. Caller holds flat.mu.RLock.
func (h *hnswIndex) resultsFromHitsLocked(hits []ScoredHit) []SearchResult {
	results := make([]SearchResult, 0, len(hits))
	for _, hit := range hits {
		entry := &h.flat.entries[hit.Index]
		results = append(results, SearchResult{
			ID:       entry.id,
			Score:    hit.Score,
			Text:     entry.text,
			Metadata: cloneMetadata(entry.metadata),
			Version:  entry.version,
		})
	}
	sortSearchResults(results)
	return results
}
