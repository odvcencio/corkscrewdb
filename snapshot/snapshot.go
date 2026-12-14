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
	"time"
)

const (
	// snapshotBufferSize is the streaming buffer used for snapshot I/O in
	// both directions (loader readers and writer files).
	snapshotBufferSize = 256 << 10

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
	// Stream directly into the temp file through a buffered writer; never
	// materialize the whole snapshot in memory.
	bw := bufio.NewWriterSize(tmp, snapshotBufferSize)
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
	dirFile, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := dirFile.Sync(); err != nil {
		_ = dirFile.Close()
		return err
	}
	return dirFile.Close()
}

// snapshotWriter encodes fixed-width little-endian values with stack
// scratch arrays, avoiding any-boxing/reflection per field.
type snapshotWriter struct {
	w io.Writer
}

func (s *snapshotWriter) writeUint8(v uint8) error {
	var b [8]byte
	b[0] = v
	_, err := s.w.Write(b[:1])
	return err
}

func (s *snapshotWriter) writeUint32(v uint32) error {
	var b [8]byte
	binary.LittleEndian.PutUint32(b[:4], v)
	_, err := s.w.Write(b[:4])
	return err
}

func (s *snapshotWriter) writeUint64(v uint64) error {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	_, err := s.w.Write(b[:])
	return err
}

func (s *snapshotWriter) writeBytes(raw []byte) error {
	if err := s.writeUint32(uint32(len(raw))); err != nil {
		return err
	}
	_, err := s.w.Write(raw)
	return err
}

func (s *snapshotWriter) writeString(str string) error {
	if err := s.writeUint32(uint32(len(str))); err != nil {
		return err
	}
	_, err := io.WriteString(s.w, str)
	return err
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

// writeSnapshot streams a snapshot in wire format to w, followed by the
// unchecksummed CRC32 trailer (written to w directly, not through the
// hashing writer).
func writeSnapshot(w io.Writer, data Data) error {
	h := crc32.NewIEEE()
	sw := &snapshotWriter{w: io.MultiWriter(w, h)}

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
				if _, err := sw.w.Write(version.RawHash); err != nil {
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
				for _, idx := range version.Sparse.Indices {
					if err := sw.writeUint32(idx); err != nil {
						return err
					}
				}
				for _, val := range version.Sparse.Values {
					if err := sw.writeUint32(math.Float32bits(val)); err != nil {
						return err
					}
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
				if err := writeCompactQuantizedOrdinalChildren(sw, version.Children); err != nil {
					return err
				}
			} else if err := writeLegacyChildren(sw, version.Children); err != nil {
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
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], h.Sum32())
	_, err := w.Write(trailer[:])
	return err
}

// marshal is retained for in-package tests and fuzz seeds, which need the
// encoded snapshot as a []byte. Production WriteFile does not use it: it
// streams via writeSnapshot into a buffered temp file.
func marshal(data Data) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeSnapshot(&buf, data); err != nil {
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
		if _, err := sw.w.Write(child.Quantized.MSE); err != nil {
			return err
		}
	}
	for _, child := range children {
		if _, err := sw.w.Write(child.Quantized.Signs); err != nil {
			return err
		}
	}
	for _, child := range children {
		if err := sw.writeUint32(math.Float32bits(child.Quantized.ResNorm)); err != nil {
			return err
		}
	}
	for _, child := range children {
		if err := sw.writeUint32(math.Float32bits(child.Quantized.Norm)); err != nil {
			return err
		}
	}
	return nil
}
