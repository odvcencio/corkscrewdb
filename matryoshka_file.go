package corkscrewdb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"

	"m31labs.dev/turboquant"
)

const (
	matryoshkaMagic   = uint32(0x43534D51) // CSMQ
	matryoshkaVersion = uint8(1)

	// matryoshkaIOBufSize is the streaming buffer size for .cache reads and writes.
	matryoshkaIOBufSize = 256 << 10
)

func saveMatryoshkaFile(path string, m *matryoshkaIndex, maxLamport uint64) error {
	if m == nil {
		return nil
	}
	codes, spec, seed := m.snapshotCodes()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return writeAtomicStream(path, func(bw *bufio.Writer) (uint32, error) {
		return streamMatryoshkaFile(bw, codes, spec, seed, m.quantizer, maxLamport)
	})
}

// marshalMatryoshkaFile renders the full CSMQ payload (body + CRC32 trailer)
// into memory. File saves stream via writeAtomicStream instead.
func marshalMatryoshkaFile(
	codes map[string]turboquant.MatryoshkaIPQuantized,
	spec turboquant.MatryoshkaSpec,
	seed int64,
	q *turboquant.MatryoshkaIPQuantizer,
	maxLamport uint64,
) ([]byte, error) {
	var out bytes.Buffer
	bw := bufio.NewWriterSize(&out, matryoshkaIOBufSize)
	crc, err := streamMatryoshkaFile(bw, codes, spec, seed, q, maxLamport)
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

// matryoshkaWriter streams little-endian primitives through a buffered writer
// while folding every emitted byte into a running CRC32.
type matryoshkaWriter struct {
	w   *bufio.Writer
	crc uint32
	err error
	tmp [8]byte
}

func (s *matryoshkaWriter) raw(p []byte) {
	if s.err != nil {
		return
	}
	if _, err := s.w.Write(p); err != nil {
		s.err = err
		return
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
}

func (s *matryoshkaWriter) u8(v uint8) {
	s.tmp[0] = v
	s.raw(s.tmp[:1])
}

func (s *matryoshkaWriter) u32(v uint32) {
	binary.LittleEndian.PutUint32(s.tmp[:4], v)
	s.raw(s.tmp[:4])
}

func (s *matryoshkaWriter) i32(v int32) { s.u32(uint32(v)) }

func (s *matryoshkaWriter) u64(v uint64) {
	binary.LittleEndian.PutUint64(s.tmp[:8], v)
	s.raw(s.tmp[:8])
}

func (s *matryoshkaWriter) bytesField(raw []byte) {
	s.u32(uint32(len(raw)))
	s.raw(raw)
}

// streamMatryoshkaFile writes the CSMQ body into bw, folding bytes into a
// running CRC32 (returned; the caller appends the trailer).
func streamMatryoshkaFile(
	bw *bufio.Writer,
	codes map[string]turboquant.MatryoshkaIPQuantized,
	spec turboquant.MatryoshkaSpec,
	seed int64,
	q *turboquant.MatryoshkaIPQuantizer,
	maxLamport uint64,
) (uint32, error) {
	w := &matryoshkaWriter{w: bw}

	w.u32(matryoshkaMagic)
	w.u8(matryoshkaVersion)
	w.u64(maxLamport)
	w.u64(uint64(seed))
	w.u32(uint32(len(spec.BandDims)))
	for _, d := range spec.BandDims {
		w.i32(int32(d))
	}
	w.u32(uint32(len(spec.BandBits)))
	for _, b := range spec.BandBits {
		w.i32(int32(b))
	}
	w.u32(uint32(spec.UniformBits))
	w.i32(int32(spec.Rounds))
	encodedSize := q.EncodedSize()
	w.u32(uint32(encodedSize))
	w.u32(uint32(len(codes)))

	ids := make([]string, 0, len(codes))
	for id := range codes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	rowBuf := make([]byte, encodedSize)
	for _, id := range ids {
		w.bytesField([]byte(id))
		q.EncodeTo(rowBuf, codes[id])
		w.bytesField(rowBuf)
	}
	if w.err != nil {
		return 0, w.err
	}
	return w.crc, nil
}

// matryoshkaReader streams little-endian primitives from a buffered reader,
// folding every consumed byte into a running CRC32.
type matryoshkaReader struct {
	r   *bufio.Reader
	crc uint32
	tmp [8]byte
}

func (s *matryoshkaReader) full(p []byte) error {
	if _, err := io.ReadFull(s.r, p); err != nil {
		return err
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	return nil
}

func (s *matryoshkaReader) u8() (uint8, error) {
	if err := s.full(s.tmp[:1]); err != nil {
		return 0, err
	}
	return s.tmp[0], nil
}

func (s *matryoshkaReader) u32() (uint32, error) {
	if err := s.full(s.tmp[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(s.tmp[:4]), nil
}

func (s *matryoshkaReader) i32() (int32, error) {
	v, err := s.u32()
	return int32(v), err
}

func (s *matryoshkaReader) u64() (uint64, error) {
	if err := s.full(s.tmp[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(s.tmp[:8]), nil
}

func (s *matryoshkaReader) bytesField() ([]byte, error) {
	length, err := s.u32()
	if err != nil {
		return nil, err
	}
	if uint64(length) > maxIndexFieldBytes {
		return nil, fmt.Errorf("corkscrewdb: matryoshka cache field length %d exceeds limit", length)
	}
	buf := make([]byte, length)
	if err := s.full(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func loadMatryoshkaFile(path string, expectedSpec turboquant.MatryoshkaSpec, expectedSeed int64) (map[string]turboquant.MatryoshkaIPQuantized, uint64, error) {
	return loadMatryoshkaFileWithQuantizer(path, expectedSpec, expectedSeed, nil, 0)
}

// loadMatryoshkaFileWithQuantizer loads a matryoshka cache file, reusing
// existing when it is non-nil and matches the expected spec and seed. When the
// file's lamport is older than expectedLamport the load returns early with an
// error. Passing expectedLamport == 0 disables the stale-lamport check.
func loadMatryoshkaFileWithQuantizer(
	path string,
	expectedSpec turboquant.MatryoshkaSpec,
	expectedSeed int64,
	existing *turboquant.MatryoshkaIPQuantizer,
	expectedLamport uint64,
) (map[string]turboquant.MatryoshkaIPQuantized, uint64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()

	rd := &matryoshkaReader{r: bufio.NewReaderSize(file, matryoshkaIOBufSize)}

	magic, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	if magic != matryoshkaMagic {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka cache magic %x", magic)
	}
	version, err := rd.u8()
	if err != nil {
		return nil, 0, err
	}
	if version != matryoshkaVersion {
		return nil, 0, fmt.Errorf("corkscrewdb: unsupported matryoshka cache version %d", version)
	}
	maxLamport, err := rd.u64()
	if err != nil {
		return nil, 0, err
	}
	if expectedLamport != 0 && maxLamport < expectedLamport {
		return nil, 0, fmt.Errorf("corkscrewdb: stale matryoshka cache lamport %d < expected %d", maxLamport, expectedLamport)
	}
	seed64, err := rd.u64()
	if err != nil {
		return nil, 0, err
	}
	seed := int64(seed64)
	if seed != expectedSeed {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache seed mismatch %d != %d", seed, expectedSeed)
	}

	nDims, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	if nDims > 64 {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka band dim count %d", nDims)
	}
	bandDims := make([]int, nDims)
	for i := range bandDims {
		d, err := rd.i32()
		if err != nil {
			return nil, 0, err
		}
		bandDims[i] = int(d)
	}
	nBits, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	if nBits > 64 {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka band bit count %d", nBits)
	}
	bandBits := make([]int, nBits)
	for i := range bandBits {
		b, err := rd.i32()
		if err != nil {
			return nil, 0, err
		}
		bandBits[i] = int(b)
	}
	uniformBits, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	rounds, err := rd.i32()
	if err != nil {
		return nil, 0, err
	}

	if !matryoshkaSpecsEqual(expectedSpec, turboquant.MatryoshkaSpec{
		BandDims:    bandDims,
		BandBits:    bandBits,
		UniformBits: int(uniformBits),
		Rounds:      int(rounds),
	}) {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache spec mismatch")
	}

	encodedSize, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	count, err := rd.u32()
	if err != nil {
		return nil, 0, err
	}
	if uint64(count) > 100_000_000 {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache entry count %d exceeds limit", count)
	}

	q := existing
	if q == nil {
		q = turboquant.NewMatryoshkaIPWithSeed(expectedSpec, expectedSeed)
	}
	if int(encodedSize) != q.EncodedSize() {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka encoded size mismatch %d != %d", encodedSize, q.EncodedSize())
	}

	codes := make(map[string]turboquant.MatryoshkaIPQuantized, count)
	for i := uint32(0); i < count; i++ {
		idBytes, err := rd.bytesField()
		if err != nil {
			return nil, 0, err
		}
		rawCode, err := rd.bytesField()
		if err != nil {
			return nil, 0, err
		}
		qx, err := q.Decode(rawCode)
		if err != nil {
			return nil, 0, err
		}
		codes[string(idBytes)] = qx
	}

	computed := rd.crc
	var trailer [4]byte
	if _, err := io.ReadFull(rd.r, trailer[:]); err != nil {
		return nil, 0, err
	}
	if computed != binary.LittleEndian.Uint32(trailer[:]) {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache CRC mismatch")
	}
	return codes, maxLamport, nil
}
