package corkscrewdb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"os"
	"path/filepath"
)

const (
	hnswMagic   = uint32(0x484E5357) // HNSW
	hnswVersion = uint8(2)

	// hnswIOBufSize is the streaming buffer size for .hnsw reads and writes.
	hnswIOBufSize = 256 << 10
)

func saveHNSWFile(path string, h *hnswIndex) error {
	if h == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	payload, err := marshalHNSWFile(h)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// hnswWriter streams little-endian primitives through a buffered writer while
// folding every emitted byte into a running CRC32. Codecs use a fixed [8]byte
// scratch array so no value is boxed into an interface.
type hnswWriter struct {
	w   *bufio.Writer
	crc uint32
	err error
	tmp [8]byte
}

func (s *hnswWriter) raw(p []byte) {
	if s.err != nil {
		return
	}
	if _, err := s.w.Write(p); err != nil {
		s.err = err
		return
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
}

func (s *hnswWriter) u32(v uint32) {
	binary.LittleEndian.PutUint32(s.tmp[:4], v)
	s.raw(s.tmp[:4])
}

func (s *hnswWriter) i32(v int32) { s.u32(uint32(v)) }

func marshalHNSWFile(h *hnswIndex) ([]byte, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	// Compact tombstoned slots out of the layers (D2). The remap is identical to
	// snapshotEntries() ordering, so the persisted positional layers line up with
	// the persisted node IDs. The runtime-only tombstone/free-list/inbound state is
	// NOT serialized (no format change).
	layers, entryNode, maxLevel, _ := h.compactedLayers()

	// Collect live node IDs directly under the flat index read lock, in the same
	// order snapshotEntries() would produce, without cloning full entries.
	h.flat.mu.RLock()
	liveIDs := make([]string, 0, len(h.flat.entries))
	for i := range h.flat.entries {
		if h.flat.entries[i].dead {
			continue
		}
		liveIDs = append(liveIDs, h.flat.entries[i].id)
	}
	h.flat.mu.RUnlock()

	var out bytes.Buffer
	w := &hnswWriter{w: bufio.NewWriterSize(&out, hnswIOBufSize)}

	// Header.
	w.u32(hnswMagic)
	w.raw([]byte{hnswVersion})

	// Params.
	w.i32(int32(h.params.M))
	w.i32(int32(h.params.EfConstruction))
	w.i32(int32(h.params.EfSearch))

	// Graph metadata.
	w.i32(int32(maxLevel))
	w.i32(int32(entryNode))

	// Node IDs in compacted live order.
	w.u32(uint32(len(liveIDs)))
	for _, id := range liveIDs {
		w.u32(uint32(len(id)))
		w.raw([]byte(id))
	}

	// Layers.
	w.i32(int32(len(layers)))
	for _, layer := range layers {
		w.i32(int32(len(layer)))
		for _, neighbors := range layer {
			w.i32(int32(len(neighbors)))
			for _, ni := range neighbors {
				w.i32(ni)
			}
		}
	}

	if w.err != nil {
		return nil, w.err
	}
	if err := w.w.Flush(); err != nil {
		return nil, err
	}
	// CRC32 trailer: appended directly, not folded into its own checksum.
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], w.crc)
	out.Write(trailer[:])
	return out.Bytes(), nil
}

// hnswReader streams little-endian primitives from a buffered reader, folding
// every consumed byte into a running CRC32.
type hnswReader struct {
	r   *bufio.Reader
	crc uint32
	tmp [8]byte
}

func (s *hnswReader) full(p []byte) error {
	if _, err := io.ReadFull(s.r, p); err != nil {
		return err
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	return nil
}

func (s *hnswReader) u32() (uint32, error) {
	if err := s.full(s.tmp[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(s.tmp[:4]), nil
}

func (s *hnswReader) i32() (int32, error) {
	v, err := s.u32()
	return int32(v), err
}

func loadHNSWFile(path string, flat *index, params HNSWParams) (*hnswIndex, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	br := bufio.NewReaderSize(file, hnswIOBufSize)
	rd := &hnswReader{r: br}

	magic, err := rd.u32()
	if err != nil {
		return nil, err
	}
	if magic != hnswMagic {
		return nil, fmt.Errorf("corkscrewdb: invalid HNSW magic %x", magic)
	}

	if err := rd.full(rd.tmp[:1]); err != nil {
		return nil, err
	}
	if version := rd.tmp[0]; version != hnswVersion {
		return nil, fmt.Errorf("%w: hnsw version %d", ErrFormatTooOld, version)
	}

	mVal, err := rd.i32()
	if err != nil {
		return nil, err
	}
	efConstruction, err := rd.i32()
	if err != nil {
		return nil, err
	}
	efSearch, err := rd.i32()
	if err != nil {
		return nil, err
	}
	maxLevel, err := rd.i32()
	if err != nil {
		return nil, err
	}
	entryNode, err := rd.i32()
	if err != nil {
		return nil, err
	}

	// Node IDs: read into the graph-owned identity map (D2). The count must match
	// the live flat index (which the cache loader rebuilds from live codes).
	nodeCount, err := rd.u32()
	if err != nil {
		return nil, err
	}
	if int(nodeCount) != flat.Len() {
		return nil, fmt.Errorf("corkscrewdb: hnsw node count mismatch: file has %d, flat index has %d", nodeCount, flat.Len())
	}
	// maxHNSWNodeIDBytes caps any single node ID length read from a .hnsw file.
	const maxHNSWNodeIDBytes = uint32(64 << 10) // 64 KiB
	// maxHNSWLayers / maxHNSWNeighbors bound layer and neighbour allocations.
	const maxHNSWLayers = int32(64)
	const maxHNSWNeighbors = int32(1 << 20) // 1 M neighbours per node

	n := int(nodeCount)
	nodeIDs := make([]string, n)
	idBuf := make([]byte, 0, 256)
	for i := 0; i < n; i++ {
		idLen, err := rd.u32()
		if err != nil {
			return nil, err
		}
		if idLen > maxHNSWNodeIDBytes {
			return nil, fmt.Errorf("corkscrewdb: hnsw node ID length too large %d (max %d)", idLen, maxHNSWNodeIDBytes)
		}
		if cap(idBuf) < int(idLen) {
			idBuf = make([]byte, idLen)
		}
		idBuf = idBuf[:idLen]
		if err := rd.full(idBuf); err != nil {
			return nil, err
		}
		nodeIDs[i] = string(idBuf)
	}

	numLayers, err := rd.i32()
	if err != nil {
		return nil, err
	}
	if numLayers < 0 || numLayers > maxHNSWLayers {
		return nil, fmt.Errorf("corkscrewdb: hnsw layer count out of range %d (max %d)", numLayers, maxHNSWLayers)
	}

	// Each layer's neighbours live in one contiguous []int32 slab; per-node
	// lists are capacity-capped sub-slices of that slab.
	layers := make([][][]int32, numLayers)
	for l := int32(0); l < numLayers; l++ {
		numNodes, err := rd.i32()
		if err != nil {
			return nil, err
		}
		if numNodes < 0 {
			return nil, fmt.Errorf("corkscrewdb: hnsw layer %d node count negative %d", l, numNodes)
		}
		lists := make([][]int32, numNodes)
		var slab []int32
		for nd := int32(0); nd < numNodes; nd++ {
			numNeighbors, err := rd.i32()
			if err != nil {
				return nil, err
			}
			if numNeighbors < 0 || numNeighbors > maxHNSWNeighbors {
				return nil, fmt.Errorf("corkscrewdb: hnsw layer %d node %d neighbor count out of range %d", l, nd, numNeighbors)
			}
			if numNeighbors == 0 {
				continue
			}
			start := len(slab)
			for k := int32(0); k < numNeighbors; k++ {
				v, err := rd.i32()
				if err != nil {
					return nil, err
				}
				slab = append(slab, v)
			}
			lists[nd] = slab[start:len(slab):len(slab)]
		}
		layers[l] = lists
	}

	computed := rd.crc
	var trailer [4]byte
	if _, err := io.ReadFull(br, trailer[:]); err != nil {
		return nil, err
	}
	stored := binary.LittleEndian.Uint32(trailer[:])
	if computed != stored {
		return nil, fmt.Errorf("corkscrewdb: HNSW crc mismatch: computed %x, stored %x", computed, stored)
	}

	// Use stored params, preferring the file's values.
	loadedParams := HNSWParams{
		M:              int(mVal),
		EfConstruction: int(efConstruction),
		EfSearch:       int(efSearch),
	}

	h := &hnswIndex{
		flat:      flat,
		layers:    layers,
		maxLevel:  int(maxLevel),
		entryNode: int(entryNode),
		params:    loadedParams,
		rng:       rand.New(rand.NewSource(flat.quantizer.Seed())),
		hubFactor: 1.5,
		idToNode:  make(map[string]int32, n),
	}

	// Rebuild graph-owned identity + runtime adjacency state (D2). All persisted
	// nodes are live (the save compacted tombstones out); free-list is empty.
	h.nodeToID = make([]string, n)
	h.tombstone = make([]bool, n)
	h.degree = make([]int32, n)
	h.inbound = make([][]int32, n)
	inboundCount := make([]int32, n)
	for level := range layers {
		for _, neighbors := range layers[level] {
			for _, dst := range neighbors {
				if int(dst) >= 0 && int(dst) < n {
					inboundCount[dst]++
				}
			}
		}
	}
	for i := 0; i < n; i++ {
		h.nodeToID[i] = nodeIDs[i]
		h.idToNode[nodeIDs[i]] = int32(i)
		if c := inboundCount[i]; c > 0 {
			h.inbound[i] = make([]int32, 0, c)
		}
	}
	for level := range h.layers {
		for node := range h.layers[level] {
			for _, dst := range h.layers[level][node] {
				if int(dst) < n {
					h.inbound[dst] = append(h.inbound[dst], int32(node))
				}
			}
		}
	}
	if len(h.layers) > 0 {
		for node := range h.layers[0] {
			if node < n {
				h.degree[node] = int32(len(h.layers[0][node]))
			}
		}
	}
	return h, nil
}
