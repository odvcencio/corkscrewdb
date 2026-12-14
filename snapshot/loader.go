package snapshot

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	maxCompactOrdinalChildren        = 1 << 20
	maxCompactChildBlockBytes uint64 = 512 << 20

	// maxSnapshotFieldBytes bounds any single length-prefixed field in a
	// snapshot.  Snapshots are full-collection persisted state, so they can
	// legitimately be larger than a single WAL segment; we allow a generous
	// 64 MiB per field — far above any plausible ID, text, or JSON blob.
	// An inflated prefix above this ceiling is corruption, not a valid record.
	maxSnapshotFieldBytes = uint32(64 << 20)

	// maxSnapshotCount bounds any element count in a snapshot. Each element
	// costs at least one byte on the wire, so no legitimate count can
	// exceed this generous ceiling; an inflated count is corruption.
	maxSnapshotCount = uint32(1 << 24) // 16 M items: far above any real snapshot
)

func LoadFile(path string) (Data, error) {
	file, err := os.Open(path)
	if err != nil {
		return Data{}, err
	}
	defer file.Close()
	return read(file)
}

func FindLatestFile(dir string) (string, error) {
	matches, err := filepath.Glob(filepath.Join(dir, "snapshot-*.csdb"))
	if err != nil {
		return "", err
	}
	if len(matches) == 0 {
		return "", nil
	}
	sort.Strings(matches)
	return matches[len(matches)-1], nil
}

// snapshotEmptyReader is the placeholder underlying reader for pooled
// bufio.Readers at rest. It is never read from: getSnapshotBufioReader
// resets the buffered reader to the caller's reader before any read, and
// putSnapshotBufioReader resets it back here discarding buffered bytes.
var snapshotEmptyReader = bytes.NewReader(nil)

// snapshotBufioReaderPool pools the 256 KiB buffered readers used for
// snapshot decoding so repeated loads do not reallocate the buffer.
var snapshotBufioReaderPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(snapshotEmptyReader, snapshotBufferSize) },
}

func getSnapshotBufioReader(r io.Reader) *bufio.Reader {
	br := snapshotBufioReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putSnapshotBufioReader(br *bufio.Reader) {
	br.Reset(snapshotEmptyReader)
	snapshotBufioReaderPool.Put(br)
}

// snapshotReader decodes fixed-width little-endian values from a concrete
// *bufio.Reader while folding every consumed byte into a running CRC32
// (crc32.Update, no hash-interface boxing). Scalars decode into the
// struct's tmp array, so no per-field slice escapes to the heap; strings,
// metadata JSON, and bulk uint32 columns decode through the reusable
// scratch slice.
type snapshotReader struct {
	br      *bufio.Reader
	tmp     [8]byte
	scratch []byte
	crc     uint32
}

// readFull reads exactly len(p) bytes (checksummed) into p.
func (s *snapshotReader) readFull(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if _, err := io.ReadFull(s.br, p); err != nil {
		return err
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	return nil
}

func (s *snapshotReader) readUint8() (uint8, error) {
	if err := s.readFull(s.tmp[:1]); err != nil {
		return 0, err
	}
	return s.tmp[0], nil
}

func (s *snapshotReader) readUint32() (uint32, error) {
	if err := s.readFull(s.tmp[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(s.tmp[:4]), nil
}

func (s *snapshotReader) readUint64() (uint64, error) {
	if err := s.readFull(s.tmp[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(s.tmp[:]), nil
}

// scratchBytes returns a scratch slice of length n, growing the reusable
// backing array only when it is too small.
func (s *snapshotReader) scratchBytes(n int) []byte {
	if cap(s.scratch) < n {
		s.scratch = make([]byte, n)
	}
	return s.scratch[:n]
}

// readBytes reads a length-prefixed field into a freshly allocated slice
// owned by the caller (quantized MSE/Signs payloads retained in Data).
func (s *snapshotReader) readBytes() ([]byte, error) {
	length, err := s.readUint32()
	if err != nil {
		return nil, err
	}
	// Bound the declared length before allocating so an inflated length
	// prefix (corruption or crafted input) surfaces as a typed error
	// rather than an OOM-inducing multi-GiB allocation that swallows the
	// rest of the file.
	if length > maxSnapshotFieldBytes {
		return nil, fmt.Errorf("snapshot: field length too large %d (max %d)", length, maxSnapshotFieldBytes)
	}
	if length == 0 {
		return nil, nil
	}
	buf := make([]byte, length)
	if err := s.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// readBytesScratch reads a length-prefixed field into the reusable scratch
// slice instead of allocating. The returned slice aliases scratch and is
// only valid until the next scratch-backed read; callers must fully
// consume it (e.g. json.Unmarshal for metadata) before reading further.
func (s *snapshotReader) readBytesScratch() ([]byte, error) {
	length, err := s.readUint32()
	if err != nil {
		return nil, err
	}
	if length > maxSnapshotFieldBytes {
		return nil, fmt.Errorf("snapshot: field length too large %d (max %d)", length, maxSnapshotFieldBytes)
	}
	if length == 0 {
		return nil, nil
	}
	buf := s.scratchBytes(int(length))
	if err := s.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// readString reads a length-prefixed string through scratch. The string
// conversion copies out of scratch, so the result stays valid after later
// scratch-backed reads overwrite the buffer.
func (s *snapshotReader) readString() (string, error) {
	buf, err := s.readBytesScratch()
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func (s *snapshotReader) readFixedBytes(length uint64) ([]byte, error) {
	if length > maxReadableBytes() {
		return nil, fmt.Errorf("snapshot: byte block too large %d", length)
	}
	buf := make([]byte, int(length))
	if err := s.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// readCount reads a u32 element count and bounds it against a generous
// ceiling so an inflated count cannot trigger a giant allocation. Each
// element costs at least one byte, so no legitimate count can exceed the
// maxSnapshotCount ceiling.
func (s *snapshotReader) readCount(what string) (uint32, error) {
	count, err := s.readUint32()
	if err != nil {
		return 0, err
	}
	if count > maxSnapshotCount {
		return 0, fmt.Errorf("snapshot: %s count too large %d (max %d)", what, count, maxSnapshotCount)
	}
	return count, nil
}

// readUint32Chunk bulk-reads n little-endian uint32 values into scratch
// (one ReadFull + one CRC update for the whole chunk) and returns the
// scratch slice. The slice is only valid until the next scratch-backed
// read, so callers must decode the chunk before reading further.
func (s *snapshotReader) readUint32Chunk(n int) ([]byte, error) {
	buf := s.scratchBytes(n * 4)
	if err := s.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func read(r io.Reader) (Data, error) {
	// Buffer the underlying reader once for the whole decode through a
	// pooled 256 KiB bufio.Reader; the CRC trailer is read from this same
	// buffered reader (bypassing the checksum fold) so no buffered bytes
	// are stranded.
	br := getSnapshotBufioReader(r)
	defer putSnapshotBufioReader(br)
	var sr snapshotReader
	sr.br = br

	var data Data
	magic, err := sr.readUint32()
	if err != nil {
		return data, err
	}
	if magic != snapshotMagic {
		return data, fmt.Errorf("snapshot: invalid magic %x", magic)
	}
	formatVersion, err := sr.readUint8()
	if err != nil {
		return data, err
	}
	if formatVersion < snapshotMinVersion {
		return data, fmt.Errorf("snapshot: %w: version %d", ErrFormatTooOld, formatVersion)
	}
	if formatVersion > snapshotVersion {
		return data, fmt.Errorf("snapshot: unsupported version %d (max known %d)", formatVersion, snapshotVersion)
	}
	// v6 predates QuantizedVector.Norm; decoded v6 payloads default Norm to 1,
	// preserving their old unit-space (cosine) scoring until re-quantized.
	hasNorm := formatVersion >= 7

	data.Collection, err = sr.readString()
	if err != nil {
		return data, err
	}
	bitWidthBits, err := sr.readUint32()
	if err != nil {
		return data, err
	}
	data.BitWidth = int(int32(bitWidthBits))
	seedBits, err := sr.readUint64()
	if err != nil {
		return data, err
	}
	data.Seed = int64(seedBits)
	dim, err := sr.readUint32()
	if err != nil {
		return data, err
	}
	data.Dim = int(dim)
	rawStoreByte, err := sr.readUint8()
	if err != nil {
		return data, err
	}
	sparseByte, err := sr.readUint8()
	if err != nil {
		return data, err
	}
	data.RawStore = rawStoreByte == 1
	data.SparseEnabled = sparseByte == 1
	data.MaxLamport, err = sr.readUint64()
	if err != nil {
		return data, err
	}
	createdAtBits, err := sr.readUint64()
	if err != nil {
		return data, err
	}
	data.CreatedAt = time.Unix(0, int64(createdAtBits)).UTC()

	recordCount, err := sr.readCount("records")
	if err != nil {
		return data, err
	}
	data.Records = make([]Record, 0, recordCount)
	for range recordCount {
		id, err := sr.readString()
		if err != nil {
			return data, err
		}
		versionCount, err := sr.readCount("versions")
		if err != nil {
			return data, err
		}
		record := Record{ID: id, Versions: make([]Version, 0, versionCount)}
		for range versionCount {
			version := Version{}
			hasQuantized, err := sr.readUint8()
			if err != nil {
				return data, err
			}
			if hasQuantized == 1 {
				mse, err := sr.readBytes()
				if err != nil {
					return data, err
				}
				signs, err := sr.readBytes()
				if err != nil {
					return data, err
				}
				resNormBits, err := sr.readUint32()
				if err != nil {
					return data, err
				}
				norm := float32(1) // v6 default: unit norm (legacy cosine semantics)
				if hasNorm {
					normBits, err := sr.readUint32()
					if err != nil {
						return data, err
					}
					norm = math.Float32frombits(normBits)
					// m1: reject NaN/Inf/negative, matching turboquant's own wire codec
					// (wire.go:144). A negative norm silently inverts ScoreUpperBound
					// into a lower bound and drops real top-k members.
					if math.IsNaN(float64(norm)) || math.IsInf(float64(norm), 0) || norm < 0 {
						return data, fmt.Errorf("snapshot: invalid norm %v", norm)
					}
				}
				// sr.readBytes returns a freshly allocated slice owned solely
				// by this version, so it can be assigned without copying.
				version.Quantized = &QuantizedVector{
					MSE:     mse,
					Signs:   signs,
					ResNorm: math.Float32frombits(resNormBits),
					Norm:    norm,
				}
			}
			// RawHash block.
			hasRawHash, err := sr.readUint8()
			if err != nil {
				return data, err
			}
			if hasRawHash == 1 {
				rawHash := make([]byte, 32)
				if err := sr.readFull(rawHash); err != nil {
					return data, err
				}
				version.RawHash = rawHash
			}
			// Sparse block.
			hasSparse, err := sr.readUint8()
			if err != nil {
				return data, err
			}
			if hasSparse == 1 {
				count, err := sr.readCount("sparse")
				if err != nil {
					return data, err
				}
				sparse := &SparseBlock{
					Indices: make([]uint32, count),
					Values:  make([]float32, count),
				}
				// Bulk-read indices and values through scratch in chunks:
				// one ReadFull + CRC update per chunk, not per element.
				for start := 0; start < len(sparse.Indices); {
					end := min(start+snapshotBulkChunkElems, len(sparse.Indices))
					chunk, err := sr.readUint32Chunk(end - start)
					if err != nil {
						return data, err
					}
					for i := start; i < end; i++ {
						sparse.Indices[i] = binary.LittleEndian.Uint32(chunk[(i-start)*4:])
					}
					start = end
				}
				for start := 0; start < len(sparse.Values); {
					end := min(start+snapshotBulkChunkElems, len(sparse.Values))
					chunk, err := sr.readUint32Chunk(end - start)
					if err != nil {
						return data, err
					}
					for i := start; i < end; i++ {
						sparse.Values[i] = math.Float32frombits(binary.LittleEndian.Uint32(chunk[(i-start)*4:]))
					}
					start = end
				}
				version.Sparse = sparse
			}
			{
				childCount, err := sr.readCount("children")
				if err != nil {
					return data, err
				}
				childEncoding, err := sr.readUint8()
				if err != nil {
					return data, err
				}
				switch childEncoding {
				case childEncodingLegacy:
					version.Children = make([]ChildVector, 0, childCount)
					for range childCount {
						child := ChildVector{}
						child.ID, err = sr.readString()
						if err != nil {
							return data, err
						}
						hasQuantized, err := sr.readUint8()
						if err != nil {
							return data, err
						}
						if hasQuantized == 1 {
							mse, err := sr.readBytes()
							if err != nil {
								return data, err
							}
							signs, err := sr.readBytes()
							if err != nil {
								return data, err
							}
							resNormBits, err := sr.readUint32()
							if err != nil {
								return data, err
							}
							childNorm := float32(1) // v6 default: unit norm (legacy cosine semantics)
							if hasNorm {
								normBits, err := sr.readUint32()
								if err != nil {
									return data, err
								}
								childNorm = math.Float32frombits(normBits)
								// m1: reject NaN/Inf/negative, matching turboquant's own wire
								// codec (wire.go:144). A negative norm silently inverts
								// ScoreUpperBound into a lower bound and drops real top-k members.
								if math.IsNaN(float64(childNorm)) || math.IsInf(float64(childNorm), 0) || childNorm < 0 {
									return data, fmt.Errorf("snapshot: invalid child norm %v", childNorm)
								}
							}
							child.Quantized = &QuantizedVector{
								MSE:     mse,
								Signs:   signs,
								ResNorm: math.Float32frombits(resNormBits),
								Norm:    childNorm,
							}
						}
						childDim, err := sr.readUint32()
						if err != nil {
							return data, err
						}
						child.Dim = int(childDim)
						child.Text, err = sr.readString()
						if err != nil {
							return data, err
						}
						childMetaJSON, err := sr.readBytesScratch()
						if err != nil {
							return data, err
						}
						if len(childMetaJSON) > 0 {
							if err := json.Unmarshal(childMetaJSON, &child.Metadata); err != nil {
								return data, err
							}
						}
						version.Children = append(version.Children, child)
					}
				case childEncodingCompactQuantizedOrdinal:
					childDim, err := sr.readUint32()
					if err != nil {
						return data, err
					}
					mseLen, err := sr.readUint32()
					if err != nil {
						return data, err
					}
					signsLen, err := sr.readUint32()
					if err != nil {
						return data, err
					}
					mseBlockLen, signsBlockLen, resNormBlockLen, normBlockLen, err := validateCompactQuantizedOrdinalLengths(childCount, childDim, mseLen, signsLen, hasNorm)
					if err != nil {
						return data, err
					}
					mseBlock, err := sr.readFixedBytes(mseBlockLen)
					if err != nil {
						return data, err
					}
					signsBlock, err := sr.readFixedBytes(signsBlockLen)
					if err != nil {
						return data, err
					}
					if resNormBlockLen > maxReadableBytes() {
						return data, fmt.Errorf("snapshot: compact child resnorm block too large %d", resNormBlockLen)
					}
					if normBlockLen > maxReadableBytes() {
						return data, fmt.Errorf("snapshot: compact child norm block too large %d", normBlockLen)
					}
					version.Children = make([]ChildVector, 0, childCount)
					// ResNorm column bulk-read through scratch in chunks.
					numChildren := int(childCount)
					for start := 0; start < numChildren; {
						end := min(start+snapshotBulkChunkElems, numChildren)
						chunk, err := sr.readUint32Chunk(end - start)
						if err != nil {
							return data, err
						}
						for i := start; i < end; i++ {
							resNormBits := binary.LittleEndian.Uint32(chunk[(i-start)*4:])
							mseStart := i * int(mseLen)
							mseEnd := mseStart + int(mseLen)
							signsStart := i * int(signsLen)
							signsEnd := signsStart + int(signsLen)
							// Three-index slices share the block without a second
							// copy per child; the capacity cap stops a caller's
							// append from overwriting the next child's bytes.
							child := ChildVector{
								ID:  strconv.Itoa(i),
								Dim: int(childDim),
								Quantized: &QuantizedVector{
									MSE:     mseBlock[mseStart:mseEnd:mseEnd],
									Signs:   signsBlock[signsStart:signsEnd:signsEnd],
									ResNorm: math.Float32frombits(resNormBits),
									Norm:    1, // v6 default; overwritten below when hasNorm
								},
							}
							version.Children = append(version.Children, child)
						}
						start = end
					}
					// The Norm column follows the entire ResNorm column (column-major
					// layout), so it can only be read after every child's ResNorm has
					// been consumed above. Bulk-read it through scratch in chunks.
					if hasNorm {
						for start := 0; start < numChildren; {
							end := min(start+snapshotBulkChunkElems, numChildren)
							chunk, err := sr.readUint32Chunk(end - start)
							if err != nil {
								return data, err
							}
							for i := start; i < end; i++ {
								compactNorm := math.Float32frombits(binary.LittleEndian.Uint32(chunk[(i-start)*4:]))
								// m1: reject NaN/Inf/negative, matching turboquant's own wire
								// codec (wire.go:144). A negative norm silently inverts
								// ScoreUpperBound into a lower bound and drops real top-k members.
								if math.IsNaN(float64(compactNorm)) || math.IsInf(float64(compactNorm), 0) || compactNorm < 0 {
									return data, fmt.Errorf("snapshot: invalid compact child norm %v", compactNorm)
								}
								version.Children[i].Quantized.Norm = compactNorm
							}
							start = end
						}
					}
				default:
					return data, fmt.Errorf("snapshot: unsupported child encoding %d", childEncoding)
				}
			}
			version.Text, err = sr.readString()
			if err != nil {
				return data, err
			}
			metaJSON, err := sr.readBytesScratch()
			if err != nil {
				return data, err
			}
			if len(metaJSON) > 0 {
				if err := json.Unmarshal(metaJSON, &version.Metadata); err != nil {
					return data, err
				}
			}
			lamportBits, err := sr.readUint64()
			if err != nil {
				return data, err
			}
			version.LamportClock = lamportBits
			version.ActorID, err = sr.readString()
			if err != nil {
				return data, err
			}
			wallClockBits, err := sr.readUint64()
			if err != nil {
				return data, err
			}
			version.WallClock = time.Unix(0, int64(wallClockBits)).UTC()
			tombstone, err := sr.readUint8()
			if err != nil {
				return data, err
			}
			version.Tombstone = tombstone == 1
			record.Versions = append(record.Versions, version)
		}
		data.Records = append(data.Records, record)
	}

	computed := sr.crc
	// The trailer is not part of the checksummed body: read it from the
	// buffered reader directly, bypassing the checksum fold.
	if _, err := io.ReadFull(sr.br, sr.tmp[:4]); err != nil {
		return data, err
	}
	stored := binary.LittleEndian.Uint32(sr.tmp[:4])
	if computed != stored {
		return data, fmt.Errorf("snapshot: crc mismatch: computed %x, stored %x", computed, stored)
	}
	return data, nil
}

// validateCompactQuantizedOrdinalLengths validates and returns the byte
// lengths of the MSE, Signs, ResNorm, and (when hasNorm) Norm columns of a
// compact-ordinal child block. normBlockLen is 0 when hasNorm is false (v6
// payloads carry no Norm column).
func validateCompactQuantizedOrdinalLengths(childCount, childDim, mseLen, signsLen uint32, hasNorm bool) (uint64, uint64, uint64, uint64, error) {
	if childCount == 0 {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child count is zero")
	}
	if childCount > maxCompactOrdinalChildren {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child count too large %d", childCount)
	}
	if childDim == 0 {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child dim is zero")
	}
	if mseLen == 0 {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child MSE length is zero")
	}
	if signsLen == 0 {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child signs length is zero")
	}
	mseBlockLen, ok := checkedMulUint32(childCount, mseLen)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child MSE block size overflows")
	}
	signsBlockLen, ok := checkedMulUint32(childCount, signsLen)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child signs block size overflows")
	}
	resNormBlockLen, ok := checkedMulUint32(childCount, 4)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child resnorm block size overflows")
	}
	var normBlockLen uint64
	if hasNorm {
		normBlockLen, ok = checkedMulUint32(childCount, 4)
		if !ok {
			return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child norm block size overflows")
		}
	}
	if mseBlockLen > maxCompactChildBlockBytes {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child MSE block too large %d", mseBlockLen)
	}
	if signsBlockLen > maxCompactChildBlockBytes {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child signs block too large %d", signsBlockLen)
	}
	totalBlockLen := mseBlockLen + signsBlockLen + resNormBlockLen + normBlockLen
	if totalBlockLen < mseBlockLen || totalBlockLen > maxCompactChildBlockBytes {
		return 0, 0, 0, 0, fmt.Errorf("snapshot: compact child block too large %d", totalBlockLen)
	}
	return mseBlockLen, signsBlockLen, resNormBlockLen, normBlockLen, nil
}

func checkedMulUint32(a, b uint32) (uint64, bool) {
	product := uint64(a) * uint64(b)
	return product, product <= maxReadableBytes()
}

func maxReadableBytes() uint64 {
	return uint64(int(^uint(0) >> 1))
}
