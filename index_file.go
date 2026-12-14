package corkscrewdb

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
	"sync"

	"m31labs.dev/turboquant"
)

const (
	indexMagic   = uint32(0x54514931) // TQI1
	indexVersion = uint8(4)           // v4 adds IPQuantized.Norm (true-MIPS migration)

	// indexMinVersion is the oldest .tqi wire version loadIndexFileV3 still
	// accepts. Versions below this floor are rejected outright.
	indexMinVersion = uint8(3)

	// maxIndexFieldBytes caps any single length-prefixed field read from a .tqi
	// file.  No legitimate field can exceed a generous 64 MiB ceiling (matching
	// the rawstore segment cap); a higher declared length is corruption.
	maxIndexFieldBytes = uint64(64 << 20)

	// indexIOBufSize is the streaming buffer size for .tqi reads and writes.
	indexIOBufSize = 256 << 10
)

func saveIndexFile(path string, idx *index, maxLamport uint64, rawStore, sparse bool) error {
	if idx == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return writeAtomicStream(path, func(w *bufio.Writer) (uint32, error) {
		return streamIndexFile(w, idx, maxLamport, rawStore, sparse)
	})
}

// indexWritePool recycles 256 KiB bufio.Writers across saves.
var indexWritePool = sync.Pool{
	New: func() any { return bufio.NewWriterSize(io.Discard, indexIOBufSize) },
}

// writeAtomicStream writes via os.CreateTemp in path's directory, streams the
// body through a pooled bufio.Writer, appends the CRC32 trailer, and renames
// the temp file into place. The body func returns the running CRC.
func writeAtomicStream(path string, body func(w *bufio.Writer) (uint32, error)) (err error) {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := f.Name()
	committed := false
	defer func() {
		if !committed {
			_ = f.Close()
			_ = os.Remove(tmpName)
		}
	}()
	bw := indexWritePool.Get().(*bufio.Writer)
	bw.Reset(f)
	defer func() {
		bw.Reset(io.Discard)
		indexWritePool.Put(bw)
	}()
	crc, err := body(bw)
	if err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], crc)
	if _, err := f.Write(trailer[:]); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	committed = true
	return nil
}

// indexWriter streams little-endian primitives through a buffered writer while
// folding every emitted byte into a running CRC32. Scalars go through a fixed
// [8]byte scratch array, so nothing is boxed into an interface.
type indexWriter struct {
	w   *bufio.Writer
	crc uint32
	err error
	tmp [8]byte
}

func (s *indexWriter) raw(p []byte) {
	if s.err != nil {
		return
	}
	if _, err := s.w.Write(p); err != nil {
		s.err = err
		return
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
}

func (s *indexWriter) u8(v uint8) {
	s.tmp[0] = v
	s.raw(s.tmp[:1])
}

func (s *indexWriter) u32(v uint32) {
	binary.LittleEndian.PutUint32(s.tmp[:4], v)
	s.raw(s.tmp[:4])
}

func (s *indexWriter) u64(v uint64) {
	binary.LittleEndian.PutUint64(s.tmp[:8], v)
	s.raw(s.tmp[:8])
}

// bytesField writes a uint32 length prefix followed by the raw bytes.
func (s *indexWriter) bytesField(raw []byte) {
	s.u32(uint32(len(raw)))
	s.raw(raw)
}

// marshalIndexFile renders the full .tqi payload (body + CRC32 trailer) into
// memory. It shares the streaming encoder; file saves use writeAtomicStream.
func marshalIndexFile(idx *index, maxLamport uint64, rawStore, sparse bool) ([]byte, error) {
	var out bytes.Buffer
	bw := bufio.NewWriterSize(&out, indexIOBufSize)
	crc, err := streamIndexFile(bw, idx, maxLamport, rawStore, sparse)
	if err != nil {
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		return nil, err
	}
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], crc)
	out.Write(trailer[:])
	return out.Bytes(), nil
}

// streamIndexFile writes the .tqi body into w, folding every byte into a
// running CRC32 (the trailer is appended by the caller). Returns the CRC.
func streamIndexFile(bw *bufio.Writer, idx *index, maxLamport uint64, rawStore, sparse bool) (uint32, error) {
	entries := idx.snapshotEntries()

	w := &indexWriter{w: bw}
	w.u32(indexMagic)
	w.u8(indexVersion)
	w.u32(uint32(idx.Dim()))
	w.u32(uint32(idx.BitWidth()))
	w.u64(uint64(idx.quantizer.Seed()))
	w.u64(maxLamport)
	var rawStoreByte, sparseByte uint8
	if rawStore {
		rawStoreByte = 1
	}
	if sparse {
		sparseByte = 1
	}
	w.u8(rawStoreByte)
	w.u8(sparseByte)
	w.u32(uint32(len(entries)))
	var metaBuf bytes.Buffer
	for i := range entries {
		entry := &entries[i]
		w.bytesField([]byte(entry.id))
		w.bytesField(entry.qv.MSE)
		w.bytesField(entry.qv.Signs)
		w.u32(math.Float32bits(entry.qv.ResNorm))
		w.u32(math.Float32bits(entry.qv.Norm))
		w.bytesField([]byte(entry.text))
		// Skip empty metadata: nil/empty maps encode as an empty field and
		// decode back to nil, so the zero-length payload is the canonical form.
		if len(entry.metadata) == 0 {
			w.u32(0)
		} else {
			metaBuf.Reset()
			if err := json.NewEncoder(&metaBuf).Encode(entry.metadata); err != nil {
				return 0, err
			}
			raw := bytes.TrimRight(metaBuf.Bytes(), "\n")
			w.bytesField(raw)
		}
		w.u64(entry.version)
	}
	if w.err != nil {
		return 0, w.err
	}
	return w.crc, nil
}

// indexReader streams little-endian primitives from a buffered reader, folding
// every consumed byte into a running CRC32.
type indexReader struct {
	r   *bufio.Reader
	crc uint32
	tmp [8]byte
}

func (s *indexReader) full(p []byte) error {
	if _, err := io.ReadFull(s.r, p); err != nil {
		return err
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	return nil
}

func (s *indexReader) u8() (uint8, error) {
	if err := s.full(s.tmp[:1]); err != nil {
		return 0, err
	}
	return s.tmp[0], nil
}

func (s *indexReader) u32() (uint32, error) {
	if err := s.full(s.tmp[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(s.tmp[:4]), nil
}

func (s *indexReader) u64() (uint64, error) {
	if err := s.full(s.tmp[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(s.tmp[:8]), nil
}

// bytesField reads a uint32-length-prefixed byte field, bounding the declared
// length before allocating.
func (s *indexReader) bytesField() ([]byte, error) {
	length, err := s.u32()
	if err != nil {
		return nil, err
	}
	if uint64(length) > maxIndexFieldBytes {
		return nil, fmt.Errorf("corkscrewdb: index field length too large %d (max %d)", length, maxIndexFieldBytes)
	}
	buf := make([]byte, length)
	if err := s.full(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func loadIndexFile(path string) (*index, uint64, error) {
	idx, maxLamport, _, _, err := loadIndexFileV3(path)
	return idx, maxLamport, err
}

// loadIndexFileV3 loads a v3 .tqi file and also returns the rawStore and sparse header flags.
func loadIndexFileV3(path string) (*index, uint64, bool, bool, error) {
	return loadIndexFileV3WithQuantizer(path, nil, 0)
}

// loadIndexFileV3WithQuantizer loads a .tqi file, reusing existing when it is
// non-nil and seed-compatible. When the file's lamport is older than
// expectedLamport the load returns early with an error and no index. Passing
// expectedLamport == 0 disables the stale-lamport check.
func loadIndexFileV3WithQuantizer(path string, existing *turboquant.IPQuantizer, expectedLamport uint64) (*index, uint64, bool, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, false, false, err
	}
	defer file.Close()

	rd := &indexReader{r: bufio.NewReaderSize(file, indexIOBufSize)}
	fail := func(err error) (*index, uint64, bool, bool, error) {
		return nil, 0, false, false, err
	}

	magic, err := rd.u32()
	if err != nil {
		return fail(err)
	}
	if magic != indexMagic {
		return fail(fmt.Errorf("corkscrewdb: invalid index magic %x", magic))
	}
	version, err := rd.u8()
	if err != nil {
		return fail(err)
	}
	if version < indexMinVersion {
		return fail(fmt.Errorf("%w: tqi version %d", ErrFormatTooOld, version))
	}
	if version > indexVersion {
		return fail(fmt.Errorf("corkscrewdb: unsupported tqi version %d (max known %d)", version, indexVersion))
	}
	// v3 predates IPQuantized.Norm; decoded v3 payloads default Norm to 1,
	// preserving their old unit-space (cosine) scoring until re-quantized.
	hasNorm := version >= 4
	dim, err := rd.u32()
	if err != nil {
		return fail(err)
	}
	// Bound dim before calling newIndex: turboquant's Gaussian projection matrix
	// is O(dim²). No currently-supported embedding model exceeds 2048; reject
	// larger values as corruption to prevent DoS via crafted .tqi files.
	const maxIndexDim = uint32(2048)
	if dim == 0 || dim > maxIndexDim {
		return fail(fmt.Errorf("corkscrewdb: index dim out of range %d (max %d)", dim, maxIndexDim))
	}
	bitWidth, err := rd.u32()
	if err != nil {
		return fail(err)
	}
	// turboquant.validateIPBitWidth enforces [2,8]; reject outside that range
	// before calling newIndex to prevent a panic inside turboquant.
	if bitWidth < 2 || bitWidth > 8 {
		return fail(fmt.Errorf("corkscrewdb: index bitWidth out of range %d (must be 2-8)", bitWidth))
	}
	seed64, err := rd.u64()
	if err != nil {
		return fail(err)
	}
	seed := int64(seed64)
	maxLamport, err := rd.u64()
	if err != nil {
		return fail(err)
	}
	if expectedLamport != 0 && maxLamport < expectedLamport {
		return fail(fmt.Errorf("corkscrewdb: stale tqi lamport %d < expected %d", maxLamport, expectedLamport))
	}
	rawStoreByte, err := rd.u8()
	if err != nil {
		return fail(err)
	}
	sparseByte, err := rd.u8()
	if err != nil {
		return fail(err)
	}
	count, err := rd.u32()
	if err != nil {
		return fail(err)
	}

	var idx *index
	if existing != nil && existing.Dim() == int(dim) && existing.BitWidth() == int(bitWidth) && existing.Seed() == seed {
		idx = newIndexWithQuantizer(existing)
	} else {
		idx = newIndex(int(dim), int(bitWidth), seed)
	}
	for range count {
		idBytes, err := rd.bytesField()
		if err != nil {
			return fail(err)
		}
		mse, err := rd.bytesField()
		if err != nil {
			return fail(err)
		}
		signs, err := rd.bytesField()
		if err != nil {
			return fail(err)
		}
		resNormBits, err := rd.u32()
		if err != nil {
			return fail(err)
		}
		norm := float32(1) // v3 default: unit norm (legacy cosine semantics)
		if hasNorm {
			normBits, err := rd.u32()
			if err != nil {
				return fail(err)
			}
			norm = math.Float32frombits(normBits)
			// m1: reject NaN/Inf/negative, matching turboquant's own wire codec
			// (wire.go:144). A negative norm silently inverts ScoreUpperBound into
			// a lower bound and drops real top-k members.
			if math.IsNaN(float64(norm)) || math.IsInf(float64(norm), 0) || norm < 0 {
				return fail(fmt.Errorf("corkscrewdb: invalid index norm %v", norm))
			}
		}
		textBytes, err := rd.bytesField()
		if err != nil {
			return fail(err)
		}
		metaJSON, err := rd.bytesField()
		if err != nil {
			return fail(err)
		}
		version, err := rd.u64()
		if err != nil {
			return fail(err)
		}
		var meta map[string]string
		if len(metaJSON) > 0 {
			if err := json.Unmarshal(metaJSON, &meta); err != nil {
				return fail(err)
			}
		}
		qv := turboquant.IPQuantized{
			MSE:     mse,
			Signs:   signs,
			ResNorm: math.Float32frombits(resNormBits),
			Norm:    norm,
		}
		idx.addQuantized(string(idBytes), qv, string(textBytes), meta, version)
	}

	computed := rd.crc
	var trailer [4]byte
	if _, err := io.ReadFull(rd.r, trailer[:]); err != nil {
		return fail(err)
	}
	stored := binary.LittleEndian.Uint32(trailer[:])
	if computed != stored {
		return fail(fmt.Errorf("corkscrewdb: index crc mismatch: computed %x, stored %x", computed, stored))
	}
	return idx, maxLamport, rawStoreByte != 0, sparseByte != 0, nil
}
