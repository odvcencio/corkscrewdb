package corkscrewdb

import (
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
)

func saveMatryoshkaFile(path string, m *matryoshkaIndex, maxLamport uint64) error {
	if m == nil {
		return nil
	}
	codes, spec, seed := m.snapshotCodes()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	payload, err := marshalMatryoshkaFile(codes, spec, seed, m.quantizer, maxLamport)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func marshalMatryoshkaFile(
	codes map[string]turboquant.MatryoshkaIPQuantized,
	spec turboquant.MatryoshkaSpec,
	seed int64,
	q *turboquant.MatryoshkaIPQuantizer,
	maxLamport uint64,
) ([]byte, error) {
	var buf bytes.Buffer
	h := crc32.NewIEEE()
	mw := io.MultiWriter(&buf, h)
	write := func(v any) error {
		return binary.Write(mw, binary.LittleEndian, v)
	}
	writeBytes := func(raw []byte) error {
		if err := write(uint32(len(raw))); err != nil {
			return err
		}
		_, err := mw.Write(raw)
		return err
	}

	if err := write(matryoshkaMagic); err != nil {
		return nil, err
	}
	if err := write(matryoshkaVersion); err != nil {
		return nil, err
	}
	if err := write(maxLamport); err != nil {
		return nil, err
	}
	if err := write(seed); err != nil {
		return nil, err
	}
	if err := write(uint32(len(spec.BandDims))); err != nil {
		return nil, err
	}
	for _, d := range spec.BandDims {
		if err := write(int32(d)); err != nil {
			return nil, err
		}
	}
	if err := write(uint32(len(spec.BandBits))); err != nil {
		return nil, err
	}
	for _, b := range spec.BandBits {
		if err := write(int32(b)); err != nil {
			return nil, err
		}
	}
	if err := write(uint32(spec.UniformBits)); err != nil {
		return nil, err
	}
	if err := write(int32(spec.Rounds)); err != nil {
		return nil, err
	}
	encodedSize := q.EncodedSize()
	if err := write(uint32(encodedSize)); err != nil {
		return nil, err
	}
	if err := write(uint32(len(codes))); err != nil {
		return nil, err
	}

	ids := make([]string, 0, len(codes))
	for id := range codes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	rowBuf := make([]byte, encodedSize)
	for _, id := range ids {
		if err := writeBytes([]byte(id)); err != nil {
			return nil, err
		}
		q.EncodeTo(rowBuf, codes[id])
		if err := writeBytes(rowBuf); err != nil {
			return nil, err
		}
	}
	if err := binary.Write(&buf, binary.LittleEndian, h.Sum32()); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func loadMatryoshkaFile(path string, expectedSpec turboquant.MatryoshkaSpec, expectedSeed int64) (map[string]turboquant.MatryoshkaIPQuantized, uint64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()

	h := crc32.NewIEEE()
	mr := io.TeeReader(file, h)
	read := func(v any) error {
		return binary.Read(mr, binary.LittleEndian, v)
	}
	readBytes := func() ([]byte, error) {
		var length uint32
		if err := read(&length); err != nil {
			return nil, err
		}
		if uint64(length) > maxIndexFieldBytes {
			return nil, fmt.Errorf("corkscrewdb: matryoshka cache field length %d exceeds limit", length)
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(mr, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}

	var magic uint32
	var version uint8
	var maxLamport uint64
	var seed int64
	if err := read(&magic); err != nil {
		return nil, 0, err
	}
	if magic != matryoshkaMagic {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka cache magic %x", magic)
	}
	if err := read(&version); err != nil {
		return nil, 0, err
	}
	if version != matryoshkaVersion {
		return nil, 0, fmt.Errorf("corkscrewdb: unsupported matryoshka cache version %d", version)
	}
	if err := read(&maxLamport); err != nil {
		return nil, 0, err
	}
	if err := read(&seed); err != nil {
		return nil, 0, err
	}
	if seed != expectedSeed {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache seed mismatch %d != %d", seed, expectedSeed)
	}

	var nDims uint32
	if err := read(&nDims); err != nil {
		return nil, 0, err
	}
	if nDims > 64 {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka band dim count %d", nDims)
	}
	bandDims := make([]int, nDims)
	for i := range bandDims {
		var d int32
		if err := read(&d); err != nil {
			return nil, 0, err
		}
		bandDims[i] = int(d)
	}
	var nBits uint32
	if err := read(&nBits); err != nil {
		return nil, 0, err
	}
	if nBits > 64 {
		return nil, 0, fmt.Errorf("corkscrewdb: invalid matryoshka band bit count %d", nBits)
	}
	bandBits := make([]int, nBits)
	for i := range bandBits {
		var b int32
		if err := read(&b); err != nil {
			return nil, 0, err
		}
		bandBits[i] = int(b)
	}
	var uniformBits uint32
	var rounds int32
	if err := read(&uniformBits); err != nil {
		return nil, 0, err
	}
	if err := read(&rounds); err != nil {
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

	var encodedSize, count uint32
	if err := read(&encodedSize); err != nil {
		return nil, 0, err
	}
	if err := read(&count); err != nil {
		return nil, 0, err
	}
	if uint64(count) > 100_000_000 {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache entry count %d exceeds limit", count)
	}

	q := turboquant.NewMatryoshkaIPWithSeed(expectedSpec, expectedSeed)
	if int(encodedSize) != q.EncodedSize() {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka encoded size mismatch %d != %d", encodedSize, q.EncodedSize())
	}

	codes := make(map[string]turboquant.MatryoshkaIPQuantized, count)
	for i := uint32(0); i < count; i++ {
		idBytes, err := readBytes()
		if err != nil {
			return nil, 0, err
		}
		rawCode, err := readBytes()
		if err != nil {
			return nil, 0, err
		}
		qx, err := q.Decode(rawCode)
		if err != nil {
			return nil, 0, err
		}
		codes[string(idBytes)] = qx
	}

	var storedCRC uint32
	if err := binary.Read(file, binary.LittleEndian, &storedCRC); err != nil {
		return nil, 0, err
	}
	if h.Sum32() != storedCRC {
		return nil, 0, fmt.Errorf("corkscrewdb: matryoshka cache CRC mismatch")
	}
	return codes, maxLamport, nil
}
