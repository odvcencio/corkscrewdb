package omni

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
)

const (
	hybridMagic = "EOSOH3v1"
	vectorBytes = 192
	termSlots   = 32
	shortlist   = 100
	bonus       = .20
)

func (m *Model) supportsHybrid() bool {
	return m != nil && m.width == 512 && m.order != nil && m.order.idf != nil
}

// Fingerprint full WordPiece spans. A truncated word at the start of a
// document always begins a new span. Zero is reserved for empty slots.
func mix32(x uint32) uint32 {
	x ^= x >> 16
	x *= 0x85ebca6b
	x ^= x >> 13
	x *= 0xc2b2ae35
	return x ^ (x >> 16)
}

type termBuilder struct {
	code, length   uint32
	energy, rarity float64
	weights        map[uint16]float64
}

func (b *termBuilder) flush() {
	if b.energy > 0 {
		hash := uint16(1 + mix32(b.code)%65535)
		b.weights[hash] += math.Sqrt(b.energy) * (1 + .6*b.rarity/float64(b.length))
	}
	b.code, b.length, b.energy, b.rarity = 0, 0, 0, 0
}

func (b *termBuilder) add(id int, continuation bool, weight, rarity float64) {
	if !continuation {
		b.flush()
	}
	b.length++
	b.code += mix32(uint32(id) ^ (b.length * 0x9e3779b1))
	b.energy += weight * weight
	b.rarity += rarity
}

type term struct {
	hash   uint16
	weight float64
}

func (b *termBuilder) finish() []term {
	b.flush()
	selected := make([]term, 0, len(b.weights))
	for h, w := range b.weights {
		selected = append(selected, term{h, w})
	}
	slices.SortFunc(selected, func(a, c term) int {
		if d := cmp.Compare(c.weight, a.weight); d != 0 {
			return d
		}
		return cmp.Compare(a.hash, c.hash)
	})
	selected = selected[:min(len(selected), termSlots)]
	sum := 0.
	for _, v := range selected {
		sum += v.weight
	}
	for i := range selected {
		selected[i].weight /= sum
	}
	slices.SortFunc(selected, func(a, c term) int { return cmp.Compare(a.hash, c.hash) })
	return selected
}

func (m *Model) hybridEmbedding(text string) ([]float32, []term) {
	b := termBuilder{weights: make(map[uint16]float64, termSlots)}
	v := m.poolOrdered(m.Tokenize(text), &b)
	return v, b.finish()
}

func (m *Model) hybridRow(dst []byte, text string) {
	vec, terms := m.hybridEmbedding(text)
	quantize3(dst[:vectorBytes], vec)
	clear(dst[vectorBytes:])
	for i, t := range terms {
		binary.LittleEndian.PutUint16(dst[vectorBytes+2*i:], t.hash)
	}
}

// Compare two ordered lists without counting any term twice.
func overlap(query []term, tags []byte) float64 {
	score := 0.
	for len(query) > 0 && len(tags) > 0 {
		h := binary.LittleEndian.Uint16(tags)
		if h == 0 {
			break
		}
		if query[0].hash <= h {
			if query[0].hash == h {
				score += query[0].weight
			}
			query = query[1:]
		} else {
			tags = tags[2:]
		}
	}
	return score
}

// Eight three-bit signed coordinates per 24-bit little-endian group.
// -4 is reserved. Scale cancels from cosine, just as in Q4.
func quantize3(dst []byte, x []float32) {
	scale := clipScale(x, 3)
	if scale == 0 {
		clear(dst)
		return
	}
	for i := 0; i < len(dst); i += 3 {
		var raw uint32
		for k, a := range x[:8] {
			v := int(math.RoundToEven(float64(a) / scale))
			raw |= uint32(min(3, max(-3, v))&7) << (3 * k)
		}
		dst[i], dst[i+1], dst[i+2] = byte(raw), byte(raw>>8), byte(raw>>16)
		x = x[8:]
	}
}

var threeBitPairs = func() (table [64]struct {
	a, b float64
	norm int
}) {
	for i := range table {
		a, b := int(int8(i<<5)>>5), int(int8(i<<2)>>5)
		table[i].a, table[i].b = float64(a), float64(b)
		table[i].norm = a*a + b*b
	}
	return
}()

func validHybrid(row []byte) bool {
	for i := 0; i < vectorBytes; i += 3 {
		bits := uint32(row[i]) | uint32(row[i+1])<<8 | uint32(row[i+2])<<16
		// A reserved code has high bit set with neither lower bit set.
		if bits & ^(bits<<1|bits<<2) & 0x924924 != 0 {
			return false
		}
	}
	var last uint16
	for i := vectorBytes; i < len(row); i += 2 {
		h := binary.LittleEndian.Uint16(row[i:])
		if h == 0 {
			last = 65535
			continue
		}
		if h <= last {
			return false
		}
		last = h
	}
	return true
}

// score3f is score3 with the query pre-converted to float64 once outside
// the row loop. float64(float32) conversion is exact, so results match.
func score3f(q []float64, row []byte) float64 {
	dot, norm := 0., 0
	for i := 0; i < vectorBytes; i += 3 {
		v := uint32(row[i]) | uint32(row[i+1])<<8 | uint32(row[i+2])<<16
		a, b, c, d := &threeBitPairs[v&63], &threeBitPairs[(v>>6)&63], &threeBitPairs[(v>>12)&63], &threeBitPairs[v>>18]
		dot += q[0]*a.a + q[1]*a.b
		dot += q[2]*b.a + q[3]*b.b
		dot += q[4]*c.a + q[5]*c.b
		dot += q[6]*d.a + q[7]*d.b
		norm += a.norm + b.norm + c.norm + d.norm
		q = q[8:]
	}
	if norm == 0 {
		return 0
	}
	return max(-1, min(1, dot/math.Sqrt(float64(norm))))
}

func score3(q []float32, row []byte) float64 {
	dot, norm := 0., 0
	for i := 0; i < vectorBytes; i += 3 {
		v := uint32(row[i]) | uint32(row[i+1])<<8 | uint32(row[i+2])<<16
		a, b, c, d := &threeBitPairs[v&63], &threeBitPairs[(v>>6)&63], &threeBitPairs[(v>>12)&63], &threeBitPairs[v>>18]
		dot += float64(q[0])*a.a + float64(q[1])*a.b
		dot += float64(q[2])*b.a + float64(q[3])*b.b
		dot += float64(q[4])*c.a + float64(q[5])*c.b
		dot += float64(q[6])*d.a + float64(q[7])*d.b
		norm += a.norm + b.norm + c.norm + d.norm
		q = q[8:]
	}
	if norm == 0 {
		return 0
	}
	return max(-1, min(1, dot/math.Sqrt(float64(norm))))
}
