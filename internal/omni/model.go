// Package omni reads compact English WordPiece encoders. Models are immutable,
// safe to share and require neither Python nor a tensor backend.
package omni

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	schema  = "eos.compact.wordpiece.odd.v1"
	maxSize = 64 << 20
)

// Model keeps codes packed in memory. One scale is stored per token.
type Model struct {
	vocab       map[string]int
	width, bits int
	packed      []byte
	scales      []float32
	order       *orderPool
	fingerprint [sha256.Size]byte
	tokOnce     sync.Once
	tok         *tokTables
}

type metadata struct {
	Schema             string
	Vocab, Width, Bits int
	SHA256             map[string]string
}

func (m *Model) Dim() int       { return m.width }
func (m *Model) Bits() int      { return m.bits }
func (m *Model) VocabSize() int { return len(m.scales) }

// Pooling identifies the embedding transform encoded in the model.
func (m *Model) Pooling() string {
	if m.order == nil {
		return "sum"
	}
	if m.order.angle != 0 {
		return "focus_rotation"
	}
	if m.order.idf != nil {
		return "focus"
	}
	if m.order.mix != 0 {
		return "context"
	}
	return "order"
}

// Load opens an Omni archive as data. No archive code is executed.
func Load(path string) (*Model, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil {
		return nil, err
	}
	return Decode(data)
}

func readMembers(data []byte) (map[string][]byte, error) {
	if len(data) > maxSize {
		return nil, fmt.Errorf("omni archive exceeds %d bytes", maxSize)
	}
	r, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	limits := map[string]uint64{"meta.json": 4096, "tokens.json": 12 << 20, "codes.bin": maxSize, "scales.f16": 2 * 65536, "__main__.py": 1 << 20, "pool.bin": 478 + 4 + 64*4, "rows.u16": 2 * 8192}
	if len(r.File) < 5 || len(r.File) > 6 {
		return nil, fmt.Errorf("unexpected omni member count")
	}
	parts := make(map[string][]byte, len(r.File))
	left := uint64(maxSize)
	for _, f := range r.File {
		cap, ok := limits[f.Name]
		if !ok || !f.Mode().IsRegular() || f.UncompressedSize64 == 0 || f.UncompressedSize64 > cap || f.UncompressedSize64 > left {
			return nil, fmt.Errorf("unexpected or oversized member %q", f.Name)
		}
		delete(limits, f.Name)
		left -= f.UncompressedSize64
		file, err := f.Open()
		if err != nil {
			return nil, err
		}
		content, err := io.ReadAll(io.LimitReader(file, int64(f.UncompressedSize64)+1))
		closeErr := file.Close()
		if err != nil || closeErr != nil || uint64(len(content)) != f.UncompressedSize64 {
			return nil, fmt.Errorf("invalid omni member %q", f.Name)
		}
		parts[f.Name] = content
	}
	return parts, nil
}

// Decode verifies the data digests and the supported tokenizer profile.
func Decode(data []byte) (*Model, error) {
	parts, err := readMembers(data)
	if err != nil {
		return nil, err
	}
	var meta metadata
	if err = json.Unmarshal(parts["meta.json"], &meta); err != nil {
		return nil, err
	}
	focus := parts["rows.u16"] != nil
	scaleFile := "scales.f16"
	if focus {
		if meta.Schema != prefixSchema || parts["scales.f16"] != nil {
			return nil, fmt.Errorf("invalid omni frequency rows")
		}
		scaleFile = "rows.u16"
	}
	members := []string{"tokens.json", "codes.bin", scaleFile}
	switch meta.Schema {
	case schema:
		if parts["__main__.py"] == nil || parts["pool.bin"] != nil {
			return nil, fmt.Errorf("invalid static omni members")
		}
	case orderSchema, prefixSchema:
		members = append(members, "pool.bin")
		if parts["pool.bin"] == nil || meta.Vocab != 8192 || meta.Width != 512 || meta.Bits != 1 {
			return nil, fmt.Errorf("unsupported ordered omni shape")
		}
	default:
		return nil, fmt.Errorf("unsupported omni schema")
	}
	if len(meta.SHA256) != len(members) || meta.Bits < 1 || meta.Bits > 3 ||
		meta.Width < 8 || meta.Width > 2048 || meta.Width%8 != 0 || meta.Vocab < 5 || meta.Vocab > 65536 {
		return nil, fmt.Errorf("unsupported omni schema or shape")
	}
	for _, name := range members {
		sum := sha256.Sum256(parts[name])
		if hex.EncodeToString(sum[:]) != meta.SHA256[name] {
			return nil, fmt.Errorf("omni digest mismatch for %s", name)
		}
	}
	codes, raw := parts["codes.bin"], parts[scaleFile]
	if len(codes) != meta.Vocab*meta.Bits*(meta.Width/8) || len(raw) != 2*meta.Vocab {
		return nil, fmt.Errorf("inconsistent omni tensor lengths")
	}
	vocab, err := readVocabulary(parts["tokens.json"], meta.Vocab, meta.Schema == prefixSchema)
	if err != nil {
		return nil, err
	}
	scales := make([]float32, meta.Vocab)
	for i := range scales {
		h := binary.LittleEndian.Uint16(raw[2*i:])
		if focus {
			if h >= (1<<14) || (i == 0 && h != 0) {
				return nil, fmt.Errorf("invalid omni row at token %d", i)
			}
			scales[i] = float32(h>>3) / 8192
			continue
		}
		// Positive finite IEEE binary16, including zero and subnormals.
		if h >= 0x7c00 {
			return nil, fmt.Errorf("invalid omni scale at token %d", i)
		}
		scales[i] = float32(halfMagnitude(h))
	}
	// Identical .omni and .pyz metadata lists the same verified model members.
	model := &Model{
		vocab: vocab, width: meta.Width, bits: meta.Bits, packed: codes, scales: scales,
		fingerprint: sha256.Sum256(parts["meta.json"]),
	}
	if meta.Schema == orderSchema || meta.Schema == prefixSchema {
		if model.order, err = readOrder(parts["pool.bin"], model, parts["rows.u16"]); err != nil {
			return nil, err
		}
	}
	return model, nil
}

// halfMagnitude expands a finite binary16 after removing its sign.
func halfMagnitude(h uint16) float64 {
	exp, frac := int(h>>10), int(h&1023)
	if exp == 0 {
		return math.Ldexp(float64(frac), -24)
	}
	return math.Ldexp(float64(1024+frac), exp-25)
}

// Embed pools the requested rows, then L2-normalizes.
// Empty and all-zero inputs produce a zero vector.
func (m *Model) Embed(text string) []float32 {
	ids := m.Tokenize(text)
	if m.order != nil {
		return m.ordered(ids)
	}
	out := make([]float32, m.width)
	plane := m.width / 8
	stride := m.bits * plane
	mid := (1 << m.bits) - 1
	for _, id := range ids {
		scale := m.scales[id]
		if scale == 0 {
			continue
		}
		row := m.packed[id*stride : (id+1)*stride]
		for i := 0; i < plane; i++ {
			// One byte covers eight consecutive dimensions in each bit plane.
			a, b, c := row[i], byte(0), byte(0)
			if m.bits > 1 {
				b = row[i+plane]
			}
			if m.bits > 2 {
				c = row[i+2*plane]
			}
			for d := 0; d < 8; d++ {
				v := int((a & 1) | ((b & 1) << 1) | ((c & 1) << 2))
				out[i*8+d] += float32(2*v-mid) * scale
				a >>= 1
				b >>= 1
				c >>= 1
			}
		}
	}
	var sum float64
	for _, x := range out {
		sum += float64(x) * float64(x)
	}
	if sum > 0 {
		scale := float32(1 / math.Sqrt(sum))
		for i := range out {
			out[i] *= scale
		}
	}
	return out
}

// EmbedBatch processes each text independently and preserves input order.
// Model is immutable after Decode, so Embed is safe for concurrent use
// and batches of >= 4 are fanned out across workers; each index is
// computed by the same Embed call as the sequential path, preserving
// bit-for-bit results.
func (m *Model) EmbedBatch(texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	if len(texts) < 4 {
		for i, s := range texts {
			out[i] = m.Embed(s)
		}
		return out, nil
	}
	workers := min(runtime.GOMAXPROCS(0), len(texts))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(texts) {
					return
				}
				out[i] = m.Embed(texts[i])
			}
		}()
	}
	wg.Wait()
	return out, nil
}
