package snapshot

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	// snapshotBufferSize is the streaming buffer used for snapshot I/O in
	// both directions (loader readers and writer files).
	snapshotBufferSize = 256 << 10

	// snapshotBulkChunkElems is the number of uint32 elements encoded or
	// decoded per scratch chunk for bulk columns (sparse indices/values
	// and compact-child ResNorm/Norm columns): 8192 elements = 32 KiB of
	// scratch, reused for every chunk instead of one ReadFull/CRC update
	// per element.
	snapshotBulkChunkElems = 8192

	snapshotMagic   = uint32(0x43534442)
	snapshotVersion = uint8(7) // v7 adds QuantizedVector.Norm (true-MIPS migration)

	// snapshotMinVersion is the oldest wire version read() still accepts.
	// Versions below this floor predate v0.3.0 and are rejected outright.
	snapshotMinVersion = uint8(6)

	childEncodingLegacy                  = uint8(0)
	childEncodingCompactQuantizedOrdinal = uint8(1)
)

// ErrFormatTooOld is returned when a snapshot predates the v0.3.0 floor.
var ErrFormatTooOld = errors.New("snapshot: format older than v0.3.0 floor")

// Data is one collection snapshot.
type Data struct {
	Collection    string
	BitWidth      int
	Seed          int64
	Dim           int
	RawStore      bool
	SparseEnabled bool
	MaxLamport    uint64
	CreatedAt     time.Time
	Records       []Record
}

// Record is one vector ID plus full version history.
type Record struct {
	ID       string
	Versions []Version
}

// Version is one immutable version stored in a snapshot.
type Version struct {
	Quantized    *QuantizedVector
	RawHash      []byte
	Sparse       *SparseBlock
	Children     []ChildVector
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
	Tombstone    bool
}

// QuantizedVector stores a TurboQuant inner-product payload.
type QuantizedVector struct {
	MSE     []byte
	Signs   []byte
	ResNorm float32
	Norm    float32 // L2 norm of the original input vector (turboquant.IPQuantized.Norm)
}

// SparseBlock is a sparse channel persisted in the snapshot.
type SparseBlock struct {
	Indices []uint32
	Values  []float32
}

// ChildVector stores one packed child vector inside a parent snapshot version.
type ChildVector struct {
	ID        string
	Quantized *QuantizedVector
	Dim       int
	Text      string
	Metadata  map[string]string
}

func WriteFile(path string, data Data) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	// Stream directly into the temp file through a pooled buffered writer;
	// never materialize the whole snapshot in memory.
	bw := getSnapshotBufioWriter(tmp)
	defer putSnapshotBufioWriter(bw)
	if err := writeSnapshot(bw, data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanupTmp = false
	return fsyncDir(dir)
}

// fsyncDir fsyncs a directory so that the renamed snapshot's directory
// entry is durable, mirroring the WAL and rawstore writers. On filesystems
// lacking directory-fsync support the syscall may return EINVAL/ENOTSUP;
// that is treated as a non-fatal no-op.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) {
			return nil
		}
		return err
	}
	return d.Close()
}

// snapshotBufioWriterPool pools the 256 KiB buffered writers used for
// snapshot encoding so repeated writes do not reallocate the buffer.
var snapshotBufioWriterPool = sync.Pool{
	New: func() any { return bufio.NewWriterSize(io.Discard, snapshotBufferSize) },
}

func getSnapshotBufioWriter(w io.Writer) *bufio.Writer {
	bw := snapshotBufioWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	return bw
}

func putSnapshotBufioWriter(bw *bufio.Writer) {
	bw.Reset(io.Discard)
	snapshotBufioWriterPool.Put(bw)
}

// snapshotWriter encodes fixed-width little-endian values through a
// concrete *bufio.Writer while folding every emitted byte into a running
// CRC32 (crc32.Update, no hash-interface boxing). Scalars encode into the
// struct's tmp array, so no per-field slice escapes to the heap; bulk
// uint32 columns encode into scratch in chunks.
type snapshotWriter struct {
	bw      *bufio.Writer
	tmp     [8]byte
	scratch []byte
	crc     uint32
}

// writeRaw writes p (checksummed) to the buffered writer.
func (s *snapshotWriter) writeRaw(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if _, err := s.bw.Write(p); err != nil {
		return err
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	return nil
}

func (s *snapshotWriter) writeUint8(v uint8) error {
	s.tmp[0] = v
	return s.writeRaw(s.tmp[:1])
}

func (s *snapshotWriter) writeUint32(v uint32) error {
	binary.LittleEndian.PutUint32(s.tmp[:4], v)
	return s.writeRaw(s.tmp[:4])
}

func (s *snapshotWriter) writeUint64(v uint64) error {
	binary.LittleEndian.PutUint64(s.tmp[:], v)
	return s.writeRaw(s.tmp[:])
}

// scratchBytes returns a scratch slice of length n, growing the reusable
// backing array only when it is too small.
func (s *snapshotWriter) scratchBytes(n int) []byte {
	if cap(s.scratch) < n {
		s.scratch = make([]byte, n)
	}
	return s.scratch[:n]
}

func (s *snapshotWriter) writeBytes(raw []byte) error {
	if err := s.writeUint32(uint32(len(raw))); err != nil {
		return err
	}
	return s.writeRaw(raw)
}

func (s *snapshotWriter) writeString(str string) error {
	if err := s.writeUint32(uint32(len(str))); err != nil {
		return err
	}
	if len(str) == 0 {
		return nil
	}
	if _, err := s.bw.WriteString(str); err != nil {
		return err
	}
	// crc32.Update has no string form. View the string's bytes without
	// copying (converting the string to a byte slice would allocate); the
	// slice only lives for the Update call, which does not retain it.
	s.crc = crc32.Update(s.crc, crc32.IEEETable, unsafe.Slice(unsafe.StringData(str), len(str)))
	return nil
}

// writeMetadata writes a length-prefixed JSON metadata map. Empty maps
// write a zero length instead of paying JSON reflection for
// "null"/"{}"; the reader's len>0 check leaves such Metadata nil, which
// is indistinguishable from empty for all consumers (len == 0).
func (s *snapshotWriter) writeMetadata(metadata map[string]string) error {
	if len(metadata) == 0 {
		return s.writeBytes(nil)
	}
	raw, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	return s.writeBytes(raw)
}

// writeSnapshot streams a snapshot in wire format to bw, followed by the
// unchecksummed CRC32 trailer (written to bw directly, bypassing the
// running checksum). The caller owns bw and must flush it.
func writeSnapshot(bw *bufio.Writer, data Data) error {
	var sw snapshotWriter
	sw.bw = bw

	if err := sw.writeUint32(snapshotMagic); err != nil {
		return err
	}
	if err := sw.writeUint8(snapshotVersion); err != nil {
		return err
	}
	if err := sw.writeString(data.Collection); err != nil {
		return err
	}
	if err := sw.writeUint32(uint32(int32(data.BitWidth))); err != nil {
		return err
	}
	if err := sw.writeUint64(uint64(data.Seed)); err != nil {
		return err
	}
	if err := sw.writeUint32(uint32(data.Dim)); err != nil {
		return err
	}
	var rawStoreByte, sparseByte uint8
	if data.RawStore {
		rawStoreByte = 1
	}
	if data.SparseEnabled {
		sparseByte = 1
	}
	if err := sw.writeUint8(rawStoreByte); err != nil {
		return err
	}
	if err := sw.writeUint8(sparseByte); err != nil {
		return err
	}
	if err := sw.writeUint64(data.MaxLamport); err != nil {
		return err
	}
	if err := sw.writeUint64(uint64(data.CreatedAt.UnixNano())); err != nil {
		return err
	}
	if err := sw.writeUint32(uint32(len(data.Records))); err != nil {
		return err
	}
	for _, record := range data.Records {
		if err := sw.writeString(record.ID); err != nil {
			return err
		}
		if err := sw.writeUint32(uint32(len(record.Versions))); err != nil {
			return err
		}
		for _, version := range record.Versions {
			if version.Quantized != nil {
				if err := sw.writeUint8(1); err != nil {
					return err
				}
				if err := sw.writeBytes(version.Quantized.MSE); err != nil {
					return err
				}
				if err := sw.writeBytes(version.Quantized.Signs); err != nil {
					return err
				}
				if err := sw.writeUint32(math.Float32bits(version.Quantized.ResNorm)); err != nil {
					return err
				}
				if err := sw.writeUint32(math.Float32bits(version.Quantized.Norm)); err != nil {
					return err
				}
			} else if err := sw.writeUint8(0); err != nil {
				return err
			}
			// RawHash block: presence byte + 32 bytes iff present.
			if len(version.RawHash) == 32 {
				if err := sw.writeUint8(1); err != nil {
					return err
				}
				if err := sw.writeRaw(version.RawHash); err != nil {
					return err
				}
			} else if err := sw.writeUint8(0); err != nil {
				return err
			}
			// Sparse block: presence byte + count(u32) + indices + values.
			if version.Sparse != nil && len(version.Sparse.Indices) > 0 {
				if err := sw.writeUint8(1); err != nil {
					return err
				}
				if err := sw.writeUint32(uint32(len(version.Sparse.Indices))); err != nil {
					return err
				}
				// Bulk-encode indices and values into scratch in chunks:
				// one buffered write + CRC update per chunk, not per element.
				for start := 0; start < len(version.Sparse.Indices); {
					end := min(start+snapshotBulkChunkElems, len(version.Sparse.Indices))
					buf := sw.scratchBytes((end - start) * 4)
					for i := start; i < end; i++ {
						binary.LittleEndian.PutUint32(buf[(i-start)*4:], version.Sparse.Indices[i])
					}
					if err := sw.writeRaw(buf); err != nil {
						return err
					}
					start = end
				}
				for start := 0; start < len(version.Sparse.Values); {
					end := min(start+snapshotBulkChunkElems, len(version.Sparse.Values))
					buf := sw.scratchBytes((end - start) * 4)
					for i := start; i < end; i++ {
						binary.LittleEndian.PutUint32(buf[(i-start)*4:], math.Float32bits(version.Sparse.Values[i]))
					}
					if err := sw.writeRaw(buf); err != nil {
						return err
					}
					start = end
				}
			} else if err := sw.writeUint8(0); err != nil {
				return err
			}
			childEncoding := childEncodingLegacy
			if canUseCompactQuantizedOrdinalChildren(version.Children) {
				childEncoding = childEncodingCompactQuantizedOrdinal
			}
			if err := sw.writeUint32(uint32(len(version.Children))); err != nil {
				return err
			}
			if err := sw.writeUint8(childEncoding); err != nil {
				return err
			}
			if childEncoding == childEncodingCompactQuantizedOrdinal {
				if err := writeCompactQuantizedOrdinalChildren(&sw, version.Children); err != nil {
					return err
				}
			} else if err := writeLegacyChildren(&sw, version.Children); err != nil {
				return err
			}
			if err := sw.writeString(version.Text); err != nil {
				return err
			}
			if err := sw.writeMetadata(version.Metadata); err != nil {
				return err
			}
			if err := sw.writeUint64(version.LamportClock); err != nil {
				return err
			}
			if err := sw.writeString(version.ActorID); err != nil {
				return err
			}
			if err := sw.writeUint64(uint64(version.WallClock.UnixNano())); err != nil {
				return err
			}
			var tombstone uint8
			if version.Tombstone {
				tombstone = 1
			}
			if err := sw.writeUint8(tombstone); err != nil {
				return err
			}
		}
	}
	binary.LittleEndian.PutUint32(sw.tmp[:4], sw.crc)
	_, err := bw.Write(sw.tmp[:4])
	return err
}

// marshal is retained for in-package tests and fuzz seeds, which need the
// encoded snapshot as a []byte. Production WriteFile does not use it: it
// streams via writeSnapshot into a buffered temp file.
func marshal(data Data) ([]byte, error) {
	var buf bytes.Buffer
	bw := getSnapshotBufioWriter(&buf)
	defer putSnapshotBufioWriter(bw)
	if err := writeSnapshot(bw, data); err != nil {
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeLegacyChildren(sw *snapshotWriter, children []ChildVector) error {
	for _, child := range children {
		if err := sw.writeString(child.ID); err != nil {
			return err
		}
		if child.Quantized != nil {
			if err := sw.writeUint8(1); err != nil {
				return err
			}
			if err := sw.writeBytes(child.Quantized.MSE); err != nil {
				return err
			}
			if err := sw.writeBytes(child.Quantized.Signs); err != nil {
				return err
			}
			if err := sw.writeUint32(math.Float32bits(child.Quantized.ResNorm)); err != nil {
				return err
			}
			if err := sw.writeUint32(math.Float32bits(child.Quantized.Norm)); err != nil {
				return err
			}
		} else if err := sw.writeUint8(0); err != nil {
			return err
		}
		if err := sw.writeUint32(uint32(child.Dim)); err != nil {
			return err
		}
		if err := sw.writeString(child.Text); err != nil {
			return err
		}
		if err := sw.writeMetadata(child.Metadata); err != nil {
			return err
		}
	}
	return nil
}

// isOrdinalID reports whether id is the canonical decimal form of i
// (the canonical decimal form of i for i >= 0) without allocating.
func isOrdinalID(id string, i int) bool {
	digits := 1
	for n := i; n >= 10; n /= 10 {
		digits++
	}
	if len(id) != digits {
		return false
	}
	for pos := len(id) - 1; pos >= 0; pos-- {
		if id[pos] != byte('0'+i%10) {
			return false
		}
		i /= 10
	}
	return true
}

func canUseCompactQuantizedOrdinalChildren(children []ChildVector) bool {
	if len(children) == 0 {
		return false
	}
	first := children[0]
	if first.Quantized == nil || first.Dim <= 0 || first.Text != "" || len(first.Metadata) != 0 {
		return false
	}
	mseLen := len(first.Quantized.MSE)
	signsLen := len(first.Quantized.Signs)
	if mseLen == 0 || signsLen == 0 {
		return false
	}
	for i, child := range children {
		if !isOrdinalID(child.ID, i) || child.Quantized == nil || child.Dim != first.Dim {
			return false
		}
		if child.Text != "" || len(child.Metadata) != 0 {
			return false
		}
		if len(child.Quantized.MSE) != mseLen || len(child.Quantized.Signs) != signsLen {
			return false
		}
	}
	return true
}

func writeCompactQuantizedOrdinalChildren(
	sw *snapshotWriter,
	children []ChildVector,
) error {
	dim := uint32(children[0].Dim)
	mseLen := uint32(len(children[0].Quantized.MSE))
	signsLen := uint32(len(children[0].Quantized.Signs))
	if err := sw.writeUint32(dim); err != nil {
		return err
	}
	if err := sw.writeUint32(mseLen); err != nil {
		return err
	}
	if err := sw.writeUint32(signsLen); err != nil {
		return err
	}
	for _, child := range children {
		if err := sw.writeRaw(child.Quantized.MSE); err != nil {
			return err
		}
	}
	for _, child := range children {
		if err := sw.writeRaw(child.Quantized.Signs); err != nil {
			return err
		}
	}
	// ResNorm and Norm columns, bulk-encoded into scratch in chunks.
	for start := 0; start < len(children); {
		end := min(start+snapshotBulkChunkElems, len(children))
		buf := sw.scratchBytes((end - start) * 4)
		for i := start; i < end; i++ {
			binary.LittleEndian.PutUint32(buf[(i-start)*4:], math.Float32bits(children[i].Quantized.ResNorm))
		}
		if err := sw.writeRaw(buf); err != nil {
			return err
		}
		start = end
	}
	for start := 0; start < len(children); {
		end := min(start+snapshotBulkChunkElems, len(children))
		buf := sw.scratchBytes((end - start) * 4)
		for i := start; i < end; i++ {
			binary.LittleEndian.PutUint32(buf[(i-start)*4:], math.Float32bits(children[i].Quantized.Norm))
		}
		if err := sw.writeRaw(buf); err != nil {
			return err
		}
		start = end
	}
	return nil
}
