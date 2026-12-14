package snapshot

import (
	"bufio"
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

func read(r io.Reader) (Data, error) {
	// Buffer the underlying reader once for the whole decode; the CRC
	// trailer is read from this same buffered reader (bypassing the tee)
	// so no buffered bytes are stranded.
	br := bufio.NewReaderSize(r, snapshotBufferSize)
	h := crc32.NewIEEE()
	mr := io.TeeReader(br, h)
	// Stack [8]byte little-endian codecs, replacing any-boxing per scalar.
	readUint8 := func() (uint8, error) {
		var b [8]byte
		if _, err := io.ReadFull(mr, b[:1]); err != nil {
			return 0, err
		}
		return b[0], nil
	}
	readUint32 := func() (uint32, error) {
		var b [8]byte
		if _, err := io.ReadFull(mr, b[:4]); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint32(b[:4]), nil
	}
	readUint64 := func() (uint64, error) {
		var b [8]byte
		if _, err := io.ReadFull(mr, b[:]); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint64(b[:]), nil
	}
	readBytes := func() ([]byte, error) {
		length, err := readUint32()
		if err != nil {
			return nil, err
		}
		// Bound the declared length before allocating so an inflated length prefix
		// (corruption or crafted input) surfaces as a typed error rather than an
		// OOM-inducing multi-GiB allocation that swallows the rest of the file.
		if length > maxSnapshotFieldBytes {
			return nil, fmt.Errorf("snapshot: field length too large %d (max %d)", length, maxSnapshotFieldBytes)
		}
		if length == 0 {
			return nil, nil
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(mr, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}
	readFixedBytes := func(length uint64) ([]byte, error) {
		if length > maxReadableBytes() {
			return nil, fmt.Errorf("snapshot: byte block too large %d", length)
		}
		buf := make([]byte, int(length))
		if _, err := io.ReadFull(mr, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}
	readString := func() (string, error) {
		buf, err := readBytes()
		return string(buf), err
	}
	// readCount reads a u32 element count and bounds it against a generous
	// ceiling so an inflated count cannot trigger a giant allocation.  Each
	// element costs at least one byte, so no legitimate count can exceed the
	// maxReadableBytes ceiling.
	const maxSnapshotCount = uint32(1 << 24) // 16 M items: far above any real snapshot
	readCount := func(what string) (uint32, error) {
		count, err := readUint32()
		if err != nil {
			return 0, err
		}
		if count > maxSnapshotCount {
			return 0, fmt.Errorf("snapshot: %s count too large %d (max %d)", what, count, maxSnapshotCount)
		}
		return count, nil
	}

	var data Data
	magic, err := readUint32()
	if err != nil {
		return data, err
	}
	if magic != snapshotMagic {
		return data, fmt.Errorf("snapshot: invalid magic %x", magic)
	}
	formatVersion, err := readUint8()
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

	data.Collection, err = readString()
	if err != nil {
		return data, err
	}
	bitWidthBits, err := readUint32()
	if err != nil {
		return data, err
	}
	data.BitWidth = int(int32(bitWidthBits))
	seedBits, err := readUint64()
	if err != nil {
		return data, err
	}
	data.Seed = int64(seedBits)
	dim, err := readUint32()
	if err != nil {
		return data, err
	}
	data.Dim = int(dim)
	rawStoreByte, err := readUint8()
	if err != nil {
		return data, err
	}
	sparseByte, err := readUint8()
	if err != nil {
		return data, err
	}
	data.RawStore = rawStoreByte == 1
	data.SparseEnabled = sparseByte == 1
	data.MaxLamport, err = readUint64()
	if err != nil {
		return data, err
	}
	createdAtBits, err := readUint64()
	if err != nil {
		return data, err
	}
	data.CreatedAt = time.Unix(0, int64(createdAtBits)).UTC()

	recordCount, err := readCount("records")
	if err != nil {
		return data, err
	}
	data.Records = make([]Record, 0, recordCount)
	for range recordCount {
		id, err := readString()
		if err != nil {
			return data, err
		}
		versionCount, err := readCount("versions")
		if err != nil {
			return data, err
		}
		record := Record{ID: id, Versions: make([]Version, 0, versionCount)}
		for range versionCount {
			version := Version{}
			hasQuantized, err := readUint8()
			if err != nil {
				return data, err
			}
			if hasQuantized == 1 {
				mse, err := readBytes()
				if err != nil {
					return data, err
				}
				signs, err := readBytes()
				if err != nil {
					return data, err
				}
				resNormBits, err := readUint32()
				if err != nil {
					return data, err
				}
				norm := float32(1) // v6 default: unit norm (legacy cosine semantics)
				if hasNorm {
					normBits, err := readUint32()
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
				// readBytes returns a freshly allocated slice owned solely
				// by this version, so it can be assigned without copying.
				version.Quantized = &QuantizedVector{
					MSE:     mse,
					Signs:   signs,
					ResNorm: math.Float32frombits(resNormBits),
					Norm:    norm,
				}
			}
			// RawHash block.
			hasRawHash, err := readUint8()
			if err != nil {
				return data, err
			}
			if hasRawHash == 1 {
				rawHash := make([]byte, 32)
				if _, err := io.ReadFull(mr, rawHash); err != nil {
					return data, err
				}
				version.RawHash = rawHash
			}
			// Sparse block.
			hasSparse, err := readUint8()
			if err != nil {
				return data, err
			}
			if hasSparse == 1 {
				count, err := readCount("sparse")
				if err != nil {
					return data, err
				}
				sparse := &SparseBlock{
					Indices: make([]uint32, count),
					Values:  make([]float32, count),
				}
				for i := range sparse.Indices {
					idx, err := readUint32()
					if err != nil {
						return data, err
					}
					sparse.Indices[i] = idx
				}
				for i := range sparse.Values {
					bits, err := readUint32()
					if err != nil {
						return data, err
					}
					sparse.Values[i] = math.Float32frombits(bits)
				}
				version.Sparse = sparse
			}
			{
				childCount, err := readCount("children")
				if err != nil {
					return data, err
				}
				childEncoding, err := readUint8()
				if err != nil {
					return data, err
				}
				switch childEncoding {
				case childEncodingLegacy:
					version.Children = make([]ChildVector, 0, childCount)
					for range childCount {
						child := ChildVector{}
						child.ID, err = readString()
						if err != nil {
							return data, err
						}
						hasQuantized, err := readUint8()
						if err != nil {
							return data, err
						}
						if hasQuantized == 1 {
							mse, err := readBytes()
							if err != nil {
								return data, err
							}
							signs, err := readBytes()
							if err != nil {
								return data, err
							}
							resNormBits, err := readUint32()
							if err != nil {
								return data, err
							}
							childNorm := float32(1) // v6 default: unit norm (legacy cosine semantics)
							if hasNorm {
								normBits, err := readUint32()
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
						childDim, err := readUint32()
						if err != nil {
							return data, err
						}
						child.Dim = int(childDim)
						child.Text, err = readString()
						if err != nil {
							return data, err
						}
						childMetaJSON, err := readBytes()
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
					childDim, err := readUint32()
					if err != nil {
						return data, err
					}
					mseLen, err := readUint32()
					if err != nil {
						return data, err
					}
					signsLen, err := readUint32()
					if err != nil {
						return data, err
					}
					mseBlockLen, signsBlockLen, resNormBlockLen, normBlockLen, err := validateCompactQuantizedOrdinalLengths(childCount, childDim, mseLen, signsLen, hasNorm)
					if err != nil {
						return data, err
					}
					mseBlock, err := readFixedBytes(mseBlockLen)
					if err != nil {
						return data, err
					}
					signsBlock, err := readFixedBytes(signsBlockLen)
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
					for i := range childCount {
						resNormBits, err := readUint32()
						if err != nil {
							return data, err
						}
						mseStart := int(i) * int(mseLen)
						mseEnd := mseStart + int(mseLen)
						signsStart := int(i) * int(signsLen)
						signsEnd := signsStart + int(signsLen)
						// Three-index slices share the block without a second
						// copy per child; the capacity cap stops a caller's
						// append from overwriting the next child's bytes.
						child := ChildVector{
							ID:  strconv.Itoa(int(i)),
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
					// The Norm column follows the entire ResNorm column (column-major
					// layout), so it can only be read after every child's ResNorm has
					// been consumed above.
					if hasNorm {
						for i := range version.Children {
							normBits, err := readUint32()
							if err != nil {
								return data, err
							}
							compactNorm := math.Float32frombits(normBits)
							// m1: reject NaN/Inf/negative, matching turboquant's own wire
							// codec (wire.go:144). A negative norm silently inverts
							// ScoreUpperBound into a lower bound and drops real top-k members.
							if math.IsNaN(float64(compactNorm)) || math.IsInf(float64(compactNorm), 0) || compactNorm < 0 {
								return data, fmt.Errorf("snapshot: invalid compact child norm %v", compactNorm)
							}
							version.Children[i].Quantized.Norm = compactNorm
						}
					}
				default:
					return data, fmt.Errorf("snapshot: unsupported child encoding %d", childEncoding)
				}
			}
			version.Text, err = readString()
			if err != nil {
				return data, err
			}
			metaJSON, err := readBytes()
			if err != nil {
				return data, err
			}
			if len(metaJSON) > 0 {
				if err := json.Unmarshal(metaJSON, &version.Metadata); err != nil {
					return data, err
				}
			}
			lamportBits, err := readUint64()
			if err != nil {
				return data, err
			}
			version.LamportClock = lamportBits
			version.ActorID, err = readString()
			if err != nil {
				return data, err
			}
			wallClockBits, err := readUint64()
			if err != nil {
				return data, err
			}
			version.WallClock = time.Unix(0, int64(wallClockBits)).UTC()
			tombstone, err := readUint8()
			if err != nil {
				return data, err
			}
			version.Tombstone = tombstone == 1
			record.Versions = append(record.Versions, version)
		}
		data.Records = append(data.Records, record)
	}

	computed := h.Sum32()
	// The trailer is not part of the checksummed body: read it from the
	// buffered reader directly, bypassing the tee.
	var trailer [8]byte
	if _, err := io.ReadFull(br, trailer[:4]); err != nil {
		return data, err
	}
	stored := binary.LittleEndian.Uint32(trailer[:4])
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
