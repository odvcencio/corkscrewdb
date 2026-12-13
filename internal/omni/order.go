package omni

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"
)

const (
	orderSchema  = "eos.compact.wordpiece.order.v1"
	prefixSchema = "eos.compact.wordpiece.order.v2"
)

// pool.bin holds nine binary32 coefficients in field order followed by the
// optional 12 -> 8 -> 1 or 20 -> 10 -> 1 network in row-major binary16.
type orderPool struct {
	front, repeat, tfLength, orderLength float64
	position, next, skip, role, mix      float64
	net                                  []float64
	angle                                float64
	cues                                 map[int]bool
	idf                                  []float64
	kind                                 [][3]float64
	relative                             []float64
	continuation                         []bool
}

func readOrder(data []byte, model *Model, rows []byte) (*orderPool, error) {
	p := new(orderPool)
	if rows != nil && len(data) > 478 {
		if err := p.readCues(data[478:]); err != nil {
			return nil, err
		}
		data = data[:478]
	}
	valid := len(data) == 36 || len(data) == 262
	if rows != nil {
		valid = len(data) == 478 && len(rows) == len(model.scales)*2
	}
	if !valid || model.scales[0] != 0 {
		return nil, fmt.Errorf("invalid omni pooling table or padding")
	}
	fields := []*float64{&p.front, &p.repeat, &p.tfLength, &p.orderLength, &p.position, &p.next, &p.skip, &p.role, &p.mix}
	for i, target := range fields {
		v := float64(math.Float32frombits(binary.LittleEndian.Uint32(data[4*i:])))
		lo, hi := 0., 1.
		if i == 2 || i == 3 {
			lo, hi = 1, 4096
		}
		if !(v >= lo && v <= hi) {
			return nil, fmt.Errorf("invalid omni pooling coefficient %d", i)
		}
		*target = v
	}
	if (p.mix == 0) != (len(data) == 36) {
		return nil, fmt.Errorf("inconsistent omni gate length")
	}
	sorted := slices.Clone(model.scales)
	slices.Sort(sorted)
	median := float64(sorted[(len(sorted)-1)/2])
	if median == 0 {
		return nil, fmt.Errorf("invalid omni median scale")
	}
	if p.mix == 0 {
		return p, nil
	}
	p.net = make([]float64, (len(data)-36)/2)
	for i := range p.net {
		h := binary.LittleEndian.Uint16(data[36+i*2:])
		if h&0x7c00 == 0x7c00 {
			return nil, fmt.Errorf("invalid omni gate weight %d", i)
		}
		p.net[i] = halfMagnitude(h & 0x7fff)
		if h&0x8000 != 0 {
			p.net[i] = -p.net[i]
		}
	}
	p.relative = make([]float64, len(model.scales))
	p.continuation = make([]bool, len(model.scales))
	if rows != nil {
		p.idf = make([]float64, len(model.scales))
		p.kind = make([][3]float64, len(model.scales))
	}
	for tok, id := range model.vocab {
		if rows != nil {
			p.idf[id] = float64(rows[2*id]&7)/3.5 - 1
			p.kind[id] = wordKind(strings.TrimPrefix(tok, "##"))
		}
		p.relative[id] = min(3, float64(model.scales[id])/median) - 1
		p.continuation[id] = strings.HasPrefix(tok, "##")
	}
	return p, nil
}

type signRow [8]uint64

func (m *Model) signs(id int) (r signRow) {
	b := m.packed[id*64:][:64]
	for k := range r {
		r[k] = binary.LittleEndian.Uint64(b[k*8:])
	}
	return r
}

// Four times the dot product of two unit Q1 rows, directly from packed bits.
func agreement(a, b *signRow) float64 {
	d := 0
	for i, x := range a {
		d += bits.OnesCount64(x ^ b[i])
	}
	return 4 - float64(d)/64
}

func (p *orderPool) adjust(x *[20]float64) float64 {
	width, hidden := 12, 8
	if p.idf != nil {
		width, hidden = 20, 10
	}
	base := width * hidden
	y := p.net[len(p.net)-1]
	for i := 0; i < hidden; i++ {
		v := p.net[base+i]
		weights := p.net[i*width:][:width]
		for j, coef := range weights {
			v += coef * x[j]
		}
		y += p.net[base+hidden+i] * math.Tanh(v)
	}
	return 1 + .75*p.mix*math.Tanh(y)
}

func sign(v uint64) float64 { return float64(2*int(v&1) - 1) }

// Each input byte becomes eight independent byte lanes. Combining five such
// words gives eight indices into the same 32 signed sums for this token.
var signLanes = func() (table [256]uint64) {
	for b := range table {
		for bit := range 8 {
			table[b] |= uint64((b>>bit)&1) << (8 * bit)
		}
	}
	return
}()

// A shift by 113 crosses one 64-bit boundary, as does a shift by 97.
// Product of signs is positive exactly when the two input bits agree.
func weightedRow(dst *[512]float64, row, prev, prev2 *signRow, weight, phase, role, near, skip float64) {
	var values [32]float64
	values[0], values[1] = -weight, weight
	// Add the terms in the original order, including the sign of the phase.
	for i, w := range [...]float64{phase, role, near, skip} {
		stride := 2 << i
		for j := range stride {
			values[j+stride] = values[j] + w
			values[j] -= w
		}
	}
	for k, current := range row {
		j, h := (k+7)&7, (k+6)&7
		half := row[(k+4)&7]
		rot := row[j]<<33 | row[h]>>31
		a := ^(current ^ (prev[j]<<49 | prev[h]>>15))
		b := ^(current ^ (prev2[j]<<49 | prev2[h]>>15))
		if k < 4 {
			half = ^half
		}
		out := dst[k*64:][:64]
		for d := 0; d < 64; d += 8 {
			lanes := signLanes[byte(current)] | signLanes[byte(half)]<<1 |
				signLanes[byte(rot)]<<2 | signLanes[byte(a)]<<3 | signLanes[byte(b)]<<4
			group := out[d:][:8]
			group[0] += values[lanes&31]
			group[1] += values[lanes>>8&31]
			group[2] += values[lanes>>16&31]
			group[3] += values[lanes>>24&31]
			group[4] += values[lanes>>32&31]
			group[5] += values[lanes>>40&31]
			group[6] += values[lanes>>48&31]
			group[7] += values[lanes>>56&31]
			current >>= 8
			half >>= 8
			rot >>= 8
			a >>= 8
			b >>= 8
		}
	}
}

// ordered retains two preceding rows so no token-by-width buffer is needed.
// Special tokens with zero weight still occupy a position and break adjacency.
func (m *Model) ordered(ids []int) []float32 {
	return m.poolOrdered(ids, nil)
}

func (m *Model) poolOrdered(ids []int, terms *termBuilder) []float32 {
	out := make([]float32, 512)
	n := len(ids)
	if n == 0 {
		return out
	}
	p := m.order
	freq := make(map[int]int, min(n, 64))
	for _, id := range ids {
		freq[id]++
	}
	ramp := min(1., max(0., (float64(n)-8)/24))
	u, v := float64(n)/p.tfLength, float64(n)/p.orderLength
	tf, atten := 1/(1+u*u), 1/(1+v*v)
	var prev, prev2 signRow
	var scale1, scale2, sim float64
	var sum [512]float64
	var cosine map[int]float64
	var length, lead float64
	if p.idf != nil {
		cosine = m.coherence(freq)
		length = min(math.Log2(float64(n)), 10)/5 - 1
		lead = min(1., max(0., float64(n-5)/15))
	}
	for i, id := range ids {
		s := float64(m.scales[id])
		row := m.signs(id)
		z := float64(n-1-2*i) / float64(max(1, n-1))
		rep := 1/math.Sqrt(float64(freq[id])) - 1
		weight := s * (1 + p.repeat*tf*rep + p.front*z*ramp)
		if p.mix != 0 {
			x := [20]float64{z, z * ramp, 0, tf, rep, p.relative[id], 0, 0, 0, 0, sim, 0}
			if i < 16 {
				x[2] = ramp
			}
			if p.continuation[id] {
				x[6] = 1
			}
			if i > 0 {
				x[8] = p.relative[ids[i-1]]
			}
			if i+1 < n {
				next := ids[i+1]
				if p.continuation[next] {
					x[7] = 1
				}
				x[9] = p.relative[next]
				nextRow := m.signs(next)
				x[11] = agreement(&row, &nextRow)
			}
			sim = x[11]
			if p.idf != nil {
				x[12], x[13], x[15] = cosine[id]*3, p.idf[id], length
				if i > 0 {
					x[14] += .5 * p.idf[ids[i-1]]
				}
				if i+1 < n {
					x[14] += .5 * p.idf[ids[i+1]]
				}
				if i < 5 {
					x[16] = lead
				}
				copy(x[17:], p.kind[id][:])
			}
			weight *= p.adjust(&x)
		}
		if terms != nil {
			terms.add(id, p.continuation[id], weight, p.idf[id])
		}
		if s != 0 {
			role := 0.
			if z != 0 {
				role = math.Copysign(atten*p.role*s, z)
			}
			weightedRow(&sum, &row, &prev, &prev2, weight, atten*p.position*s*z, role,
				atten*p.next*math.Sqrt(scale1*s), atten*p.skip*math.Sqrt(scale2*s))
		}
		prev2, prev = prev, row
		scale2, scale1 = scale1, s
	}
	if p.angle != 0 {
		p.rotate(&sum, ids)
	}
	norm := 0.
	for _, x := range sum {
		norm += x * x
	}
	if norm != 0 {
		inv := 1 / math.Sqrt(norm)
		for i, x := range sum {
			out[i] = float32(x * inv)
		}
	}
	return out
}
