package wal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"time"
)

const (
	walMagic   = uint16(0x4357)
	walVersion = uint8(6) // v6 adds QuantizedVector.Norm (true-MIPS migration)

	// walMinVersion is the oldest wire version ReadEntry still accepts.
	// Versions below this floor predate v0.3.0 and are rejected outright.
	walMinVersion = uint8(5)
)

// maxEntryFieldBytes bounds any single length-prefixed field (ActorID,
// CollectionID, VectorID, MSE, Signs, Text, Metadata, children, sparse blocks)
// read out of a WAL entry. No legitimate field can exceed the WAL segment max
// size (defaultSegmentBytes, ~8 MiB), so a declared length above this ceiling
// is interior corruption (an inflated length prefix), not a plausible
// crash-truncated tail. This mirrors snapshot/loader.go's max-readable-bytes
// defense and lets the reader distinguish corruption from a truncated tail
// before io.ReadFull can swallow the rest of the file as ErrUnexpectedEOF.
const maxEntryFieldBytes = uint32(defaultSegmentBytes)

const (
	EntryPut       = uint8(1)
	EntryTombstone = uint8(2)
)

// ErrFormatTooOld is returned when a WAL segment predates the v0.3.0 floor.
var ErrFormatTooOld = errors.New("wal: format older than v0.3.0 floor")

// Entry is one durable collection mutation in the append-only WAL.
type Entry struct {
	Kind         uint8
	CollectionID string
	VectorID     string
	Quantized    *QuantizedVector
	Dim          int
	RawHash      []byte
	Sparse       *SparseBlock
	Children     []ChildVector
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
}

// QuantizedVector stores a TurboQuant inner-product payload.
type QuantizedVector struct {
	MSE     []byte
	Signs   []byte
	ResNorm float32
	Norm    float32 // L2 norm of the original input vector (turboquant.IPQuantized.Norm)
}

// SparseBlock is a sparse channel persisted in the WAL/snapshot.
type SparseBlock struct {
	Indices []uint32
	Values  []float32
}

// ChildVector stores one packed child vector inside a parent WAL entry.
type ChildVector struct {
	ID        string
	Quantized *QuantizedVector
	Dim       int
	Text      string
	Metadata  map[string]string
}

func (e Entry) MarshalBinary() ([]byte, error) {
	return e.appendBinary(nil)
}

func (e Entry) Encode(w io.Writer) error {
	data, err := e.appendBinary(nil)
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

// appendBinary appends the full wire encoding of e (including the CRC32
// trailer) to dst and returns the extended slice. It is the single-buffer
// encode path: callers (MarshalBinary, Writer, Manager.AppendBatch) share one
// backing buffer instead of encoding to a temporary and copying it again.
// The CRC is computed in a single crc32.ChecksumIEEE pass over exactly the
// bytes appended for this entry (dst[start:]). Metadata JSON is marshaled
// before anything is appended, so a marshal failure leaves dst untouched.
func (e Entry) appendBinary(dst []byte) ([]byte, error) {
	start := len(dst)

	var (
		metaJSON []byte
		err      error
	)
	if len(e.Metadata) > 0 {
		metaJSON, err = json.Marshal(e.Metadata)
		if err != nil {
			return dst, err
		}
	}
	var childMetaJSONs [][]byte
	if len(e.Children) > 0 {
		childMetaJSONs = make([][]byte, len(e.Children))
		for i := range e.Children {
			if len(e.Children[i].Metadata) == 0 {
				continue
			}
			childMetaJSONs[i], err = json.Marshal(e.Children[i].Metadata)
			if err != nil {
				return dst, err
			}
		}
	}

	// Exact payload size (including the 4-byte CRC trailer) so a fresh
	// buffer is allocated once and an existing one does not grow repeatedly.
	size := 2 + 1 + 1 + 8 + // magic, version, kind, lamport
		(4 + len(e.ActorID)) + 8 + // actorID, wall clock
		(4 + len(e.CollectionID)) + (4 + len(e.VectorID)) +
		1 + 4 + 1 + 1 + // quantized presence, dim, raw-hash presence, sparse presence
		4 + // child count
		(4 + len(e.Text)) + (4 + len(metaJSON)) + 4 // text, metadata, CRC
	if e.Quantized != nil {
		size += 4 + len(e.Quantized.MSE) + 4 + len(e.Quantized.Signs) + 4 + 4
	}
	if len(e.RawHash) == 32 {
		size += 32
	}
	if e.Sparse != nil && len(e.Sparse.Indices) > 0 {
		size += 4 + 4*len(e.Sparse.Indices) + 4*len(e.Sparse.Values)
	}
	for i := range e.Children {
		child := &e.Children[i]
		size += (4 + len(child.ID)) + 1 + 4 + (4 + len(child.Text)) + (4 + len(childMetaJSONs[i]))
		if child.Quantized != nil {
			size += 4 + len(child.Quantized.MSE) + 4 + len(child.Quantized.Signs) + 4 + 4
		}
	}
	dst = slices.Grow(dst, size)

	appendU8 := func(v uint8) {
		dst = append(dst, v)
	}
	appendBytesField := func(b []byte) {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
		dst = append(dst, b...)
	}
	appendStringField := func(s string) {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
		dst = append(dst, s...)
	}
	appendQuantized := func(q *QuantizedVector) {
		if q == nil {
			appendU8(0)
			return
		}
		appendU8(1)
		appendBytesField(q.MSE)
		appendBytesField(q.Signs)
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(q.ResNorm))
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(q.Norm))
	}

	dst = binary.LittleEndian.AppendUint16(dst, walMagic)
	appendU8(walVersion)
	appendU8(e.Kind)
	dst = binary.LittleEndian.AppendUint64(dst, e.LamportClock)
	appendStringField(e.ActorID)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(e.WallClock.UnixNano()))
	appendStringField(e.CollectionID)
	appendStringField(e.VectorID)

	appendQuantized(e.Quantized)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(e.Dim))
	// RawHash block: presence byte + 32 bytes iff present.
	if len(e.RawHash) == 32 {
		appendU8(1)
		dst = append(dst, e.RawHash...)
	} else {
		appendU8(0)
	}
	// Sparse block: presence byte + count(u32) + indices + values.
	if e.Sparse != nil && len(e.Sparse.Indices) > 0 {
		appendU8(1)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.Sparse.Indices)))
		for _, idx := range e.Sparse.Indices {
			dst = binary.LittleEndian.AppendUint32(dst, idx)
		}
		for _, val := range e.Sparse.Values {
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(val))
		}
	} else {
		appendU8(0)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.Children)))
	for i := range e.Children {
		child := &e.Children[i]
		appendStringField(child.ID)
		appendQuantized(child.Quantized)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(child.Dim))
		appendStringField(child.Text)
		appendBytesField(childMetaJSONs[i])
	}
	appendStringField(e.Text)
	appendBytesField(metaJSON)

	crc := crc32.ChecksumIEEE(dst[start:])
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// entryDecoder is the streaming decode state for one entry: a CRC hasher fed
// with every payload byte read, a fixed [8]byte header scratch for the
// fixed-width little-endian helpers, and a reusable scratch buffer for
// length-prefixed strings (avoiding a fresh []byte allocation per string).
type entryDecoder struct {
	r       io.Reader
	h       hash.Hash32
	hdr     [8]byte
	scratch []byte
}

// readFull reads exactly len(p) bytes into p and folds them into the CRC.
// Error semantics mirror io.ReadFull: io.EOF when no byte was available, io.ErrUnexpectedEOF on a partial
// read. That mapping is what lets readEntryCounting tell a clean tail from a
// truncated one.
func (d *entryDecoder) readFull(p []byte) error {
	if _, err := io.ReadFull(d.r, p); err != nil {
		return err
	}
	_, _ = d.h.Write(p)
	return nil
}

func (d *entryDecoder) readU8() (uint8, error) {
	if err := d.readFull(d.hdr[:1]); err != nil {
		return 0, err
	}
	return d.hdr[0], nil
}

func (d *entryDecoder) readU16() (uint16, error) {
	if err := d.readFull(d.hdr[:2]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(d.hdr[:2]), nil
}

func (d *entryDecoder) readU32() (uint32, error) {
	if err := d.readFull(d.hdr[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(d.hdr[:4]), nil
}

func (d *entryDecoder) readU64() (uint64, error) {
	if err := d.readFull(d.hdr[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(d.hdr[:8]), nil
}

// readLength reads a u32 length prefix and bounds it before any allocation,
// so an inflated length prefix surfaces as corruption rather than being
// swallowed as a truncated tail when the payload read consumes the rest of
// the file.
func (d *entryDecoder) readLength() (uint32, error) {
	length, err := d.readU32()
	if err != nil {
		return 0, err
	}
	if length > maxEntryFieldBytes {
		return 0, fmt.Errorf("wal: field length too large %d (max %d)", length, maxEntryFieldBytes)
	}
	return length, nil
}

// readBytes reads one length-prefixed byte field into a fresh allocation
// (returned directly to the caller, no second copy). Zero-length fields
// return nil, matching the previous decode of MSE/Signs.
func (d *entryDecoder) readBytes() ([]byte, error) {
	length, err := d.readLength()
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return nil, nil
	}
	buf := make([]byte, length)
	if err := d.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// scratchBytes returns a[:n] of the reusable scratch buffer, growing it when
// needed. Callers must consume the bytes before the next scratchBytes call.
func (d *entryDecoder) scratchBytes(n int) []byte {
	if cap(d.scratch) < n {
		d.scratch = make([]byte, n)
	} else {
		d.scratch = d.scratch[:n]
	}
	return d.scratch
}

// readString reads one length-prefixed string through the reusable scratch
// buffer. The string conversion copies out of scratch, so later reuse cannot
// corrupt strings already stored on the entry.
func (d *entryDecoder) readString() (string, error) {
	length, err := d.readLength()
	if err != nil {
		return "", err
	}
	buf := d.scratchBytes(int(length))
	if err := d.readFull(buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

// readCount reads a u32 element count and bounds it against the segment
// ceiling so an inflated count cannot trigger a giant allocation or be
// swallowed as a truncated tail. Each element costs at least one byte, so no
// legitimate count can exceed maxEntryFieldBytes.
func (d *entryDecoder) readCount(what string) (uint32, error) {
	count, err := d.readU32()
	if err != nil {
		return 0, err
	}
	if count > maxEntryFieldBytes {
		return 0, fmt.Errorf("wal: %s count too large %d (max %d)", what, count, maxEntryFieldBytes)
	}
	return count, nil
}

// readQuantized reads one QuantizedVector payload (presence byte already
// consumed). v5 payloads predate Norm and default it to 1 (unit norm, legacy
// cosine semantics); v6 payloads have their Norm validated.
func (d *entryDecoder) readQuantized(hasNorm bool, isChild bool) (*QuantizedVector, error) {
	mse, err := d.readBytes()
	if err != nil {
		return nil, err
	}
	signs, err := d.readBytes()
	if err != nil {
		return nil, err
	}
	resNormBits, err := d.readU32()
	if err != nil {
		return nil, err
	}
	norm := float32(1) // v5 default: unit norm (legacy cosine semantics)
	if hasNorm {
		normBits, err := d.readU32()
		if err != nil {
			return nil, err
		}
		norm = math.Float32frombits(normBits)
		// m1: reject NaN/Inf/negative, matching turboquant's own wire codec
		// (wire.go:144). A negative norm silently inverts ScoreUpperBound into
		// a lower bound and drops real top-k members.
		if math.IsNaN(float64(norm)) || math.IsInf(float64(norm), 0) || norm < 0 {
			if isChild {
				return nil, fmt.Errorf("wal: invalid child norm %v", norm)
			}
			return nil, fmt.Errorf("wal: invalid norm %v", norm)
		}
	}
	return &QuantizedVector{
		MSE:     mse,
		Signs:   signs,
		ResNorm: math.Float32frombits(resNormBits),
		Norm:    norm,
	}, nil
}

func ReadEntry(r io.Reader) (Entry, error) {
	return (&entryDecoder{}).decode(r)
}

// decode reads one entry from r using d's state (scratch buffer and CRC
// hasher). d is reset for every call, so a single entryDecoder can be reused
// across entries without per-entry allocation of the hasher or scratch.
func (d *entryDecoder) decode(r io.Reader) (Entry, error) {
	d.r = r
	if d.h == nil {
		d.h = crc32.NewIEEE()
	} else {
		d.h.Reset()
	}

	var entry Entry
	magic, err := d.readU16()
	if err != nil {
		return entry, err
	}
	if magic != walMagic {
		return entry, fmt.Errorf("wal: invalid magic %x", magic)
	}

	version, err := d.readU8()
	if err != nil {
		return entry, err
	}
	if version < walMinVersion {
		return entry, fmt.Errorf("wal: %w: version %d", ErrFormatTooOld, version)
	}
	if version > walVersion {
		return entry, fmt.Errorf("wal: unsupported version %d (max known %d)", version, walVersion)
	}
	hasNorm := version >= 6

	entry.Kind, err = d.readU8()
	if err != nil {
		return entry, err
	}
	entry.LamportClock, err = d.readU64()
	if err != nil {
		return entry, err
	}
	entry.ActorID, err = d.readString()
	if err != nil {
		return entry, err
	}
	wallNanos, err := d.readU64()
	if err != nil {
		return entry, err
	}
	entry.WallClock = time.Unix(0, int64(wallNanos)).UTC()
	entry.CollectionID, err = d.readString()
	if err != nil {
		return entry, err
	}
	entry.VectorID, err = d.readString()
	if err != nil {
		return entry, err
	}

	hasQuantized, err := d.readU8()
	if err != nil {
		return entry, err
	}
	if hasQuantized == 1 {
		entry.Quantized, err = d.readQuantized(hasNorm, false)
		if err != nil {
			return entry, err
		}
	}
	dim, err := d.readU32()
	if err != nil {
		return entry, err
	}
	entry.Dim = int(dim)
	// RawHash block.
	hasRawHash, err := d.readU8()
	if err != nil {
		return entry, err
	}
	if hasRawHash == 1 {
		rawHash := make([]byte, 32)
		if err := d.readFull(rawHash); err != nil {
			return entry, err
		}
		entry.RawHash = rawHash
	}
	// Sparse block. Indices and values are read in bulk through the scratch
	// buffer (one ReadFull + one CRC update per array instead of per element).
	hasSparse, err := d.readU8()
	if err != nil {
		return entry, err
	}
	if hasSparse == 1 {
		count, err := d.readCount("sparse")
		if err != nil {
			return entry, err
		}
		sparse := &SparseBlock{
			Indices: make([]uint32, count),
			Values:  make([]float32, count),
		}
		if count > 0 {
			raw := d.scratchBytes(int(count) * 4)
			if err := d.readFull(raw); err != nil {
				return entry, err
			}
			for i := range sparse.Indices {
				sparse.Indices[i] = binary.LittleEndian.Uint32(raw[i*4:])
			}
			raw = d.scratchBytes(int(count) * 4)
			if err := d.readFull(raw); err != nil {
				return entry, err
			}
			for i := range sparse.Values {
				sparse.Values[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4:]))
			}
		}
		entry.Sparse = sparse
	}
	childCount, err := d.readCount("children")
	if err != nil {
		return entry, err
	}
	entry.Children = make([]ChildVector, 0, childCount)
	for range childCount {
		child := ChildVector{}
		child.ID, err = d.readString()
		if err != nil {
			return entry, err
		}
		hasQuantized, err := d.readU8()
		if err != nil {
			return entry, err
		}
		if hasQuantized == 1 {
			child.Quantized, err = d.readQuantized(hasNorm, true)
			if err != nil {
				return entry, err
			}
		}
		childDim, err := d.readU32()
		if err != nil {
			return entry, err
		}
		child.Dim = int(childDim)
		child.Text, err = d.readString()
		if err != nil {
			return entry, err
		}
		metaJSON, err := d.readBytes()
		if err != nil {
			return entry, err
		}
		if len(metaJSON) > 0 {
			if err := json.Unmarshal(metaJSON, &child.Metadata); err != nil {
				return entry, err
			}
		}
		entry.Children = append(entry.Children, child)
	}
	entry.Text, err = d.readString()
	if err != nil {
		return entry, err
	}

	metaJSON, err := d.readBytes()
	if err != nil {
		return entry, err
	}
	if len(metaJSON) > 0 {
		if err := json.Unmarshal(metaJSON, &entry.Metadata); err != nil {
			return entry, err
		}
	}

	computed := d.h.Sum32()
	// The CRC trailer itself is not folded into the hash.
	if _, err := io.ReadFull(r, d.hdr[:4]); err != nil {
		return entry, err
	}
	stored := binary.LittleEndian.Uint32(d.hdr[:4])
	if computed != stored {
		return entry, fmt.Errorf("wal: crc mismatch: computed %x, stored %x", computed, stored)
	}
	return entry, nil
}

// countingReader counts the bytes consumed from the underlying reader so the
// WAL reader can distinguish a clean frame boundary from a truncated tail.
// When the underlying reader is the Reader's *bufio.Reader, n counts only the
// bytes actually delivered to ReadEntry — bytes the bufio layer has prefetched
// into its buffer but not yet handed over are not counted, so the clean-EOF /
// truncated-tail / interior-corruption classification and offsets are exactly
// as they were with the unbuffered file.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// readEntryCounting reads one entry and classifies a read failure:
//   - clean tail (io.EOF with nothing consumed) is mapped to io.EOF,
//   - a truncated trailing frame (short read after the first byte) is mapped to
//     io.ErrUnexpectedEOF,
//   - any other failure (CRC mismatch / bad magic / format) is interior
//     corruption and surfaces as-is.
func readEntryCounting(r io.Reader, d *entryDecoder) (Entry, int64, error) {
	cr := &countingReader{r: r}
	if d == nil {
		d = &entryDecoder{}
	}
	entry, err := d.decode(cr)
	if err != nil {
		if errors.Is(err, io.EOF) && cr.n == 0 {
			return entry, 0, io.EOF // clean tail
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return entry, cr.n, io.ErrUnexpectedEOF // truncated tail
		}
		return entry, cr.n, err // CRC / magic / format = interior corruption
	}
	return entry, cr.n, nil
}
