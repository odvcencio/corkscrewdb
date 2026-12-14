package omni

import (
	"math"
	"math/bits"
	"sync"
	"unicode/utf8"
)

// focusScratch holds zero per-call map allocations for poolOrdered on
// ordered models (vocab is exactly 8192). freq/cos are only touched for
// ids in uniq, so reset is O(U), not O(8192).
type focusScratch struct {
	freq  [8192]int
	cos   [8192]float64
	uniq  [8192]int
	nuniq int
}

// focusScratchPool holds fixed-size scratch values only. focusScratch has no
// dynamically grown slices, so every pooled value has the same bounded
// footprint (about 170 KiB) and cannot retain oversized buffers. Put only
// accepts values that match that layout.
var focusScratchPool = sync.Pool{New: func() any { return new(focusScratch) }}

func (s *focusScratch) reset() {
	for _, id := range s.uniq[:s.nuniq] {
		s.freq[id] = 0
		s.cos[id] = 0
	}
	s.nuniq = 0
}

// invSqrtRep[c] == 1/math.Sqrt(float64(c))-1 for 1<=c<256, computed with the
// identical expression as the inline path so values are bit-identical.
var invSqrtRep = func() (t [256]float64) {
	for c := 1; c < 256; c++ {
		t[c] = 1/math.Sqrt(float64(c)) - 1
	}
	return
}()

// Match training's ASCII number and one-character punctuation flags.
func wordKind(s string) (features [3]float64) {
	if s != "" {
		features[0] = 1
		for _, c := range s {
			if c < '0' || c > '9' {
				features[0] = 0
				break
			}
		}
	}
	if len(s) == 1 && s[0] < 128 && features[0] == 0 && !(s[0] >= 'a' && s[0] <= 'z' || s[0] >= 'A' && s[0] <= 'Z') {
		features[1] = 1
	}
	features[2] = float64(min(utf8.RuneCountInString(s), 10))/5 - 1
	return
}

// coherence measures how closely each piece agrees with the rest of this
// text. Remove all copies of the token itself. The fixed-point magnitudes
// are exactly representable, so map order does not affect the sum.
func (m *Model) coherence(freq map[int]int) map[int]float64 {
	cos := make(map[int]float64, len(freq))
	if len(freq) < 2 {
		return cos
	}
	if len(freq) <= pairLimit && m.pairCoherence(freq, cos) {
		return cos
	}
	m.denseCoherence(freq, cos)
	return cos
}

// For short inputs, eight popcounts per pair cost less than two full passes
// over every coordinate. Above the cutoff use the linear-time dense method.
const pairLimit = 128

func (m *Model) pairCoherence(freq map[int]int, cos map[int]float64) bool {
	var signs [pairLimit]signRow
	var weights, dots [pairLimit]float64
	var tokens [pairLimit]int
	n := 0
	mass := 0.
	for id, count := range freq {
		w := float64(m.scales[id]) * float64(count)
		mass += w
		// Focus magnitudes are multiples of 1/8192. With mass <= 512,
		// 512*(mass*8192)^2 <= 2^53, so all sums of products are exact.
		// Avoid any cancellation risk on longer or non-fixed-point inputs.
		if mass > 512 || math.Trunc(w*8192) != w*8192 {
			return false
		}
		signs[n], tokens[n], weights[n] = m.signs(id), id, w
		n++
	}
	for i := 0; i < n; i++ {
		for j := 0; j < i; j++ {
			dot := agreement(&signs[i], &signs[j]) * 128
			dots[i] += dot * weights[j]
			dots[j] += dot * weights[i]
		}
	}
	// dots already exclude all copies of the token itself.
	norm := 0.
	for i, w := range weights[:n] {
		norm += w * (dots[i] + 512*w)
	}
	for i, w := range weights[:n] {
		residual := norm - w*(2*dots[i]+512*w)
		if residual > 512e-6 {
			cos[tokens[i]] = min(1., max(-1., dots[i]/math.Sqrt(residual*512)))
		}
	}
	return true
}

func (m *Model) denseCoherence(freq map[int]int, cos map[int]float64) {
	var total [512]float64
	for id, count := range freq {
		w := float64(count) * float64(m.scales[id])
		for pos, bits := range m.signs(id) {
			chunk := total[pos*64:][:64]
			for j := range chunk {
				chunk[j] += [2]float64{-w, w}[bits&1]
				bits >>= 1
			}
		}
	}
	for id, count := range freq {
		w := float64(count) * float64(m.scales[id])
		dot, size := 0., 0.
		for pos, bits := range m.signs(id) {
			for _, value := range total[pos*64:][:64] {
				// Multiply the residual by this row's sign. Its square
				// is unchanged and the norm avoids subtracting large sums.
				d := value*[2]float64{-1, 1}[bits&1] - w
				dot += d
				size += d * d
				bits >>= 1
			}
		}
		if size > 512*1e-6 {
			cos[id] = min(1., max(-1., dot/math.Sqrt(size*512)))
		}
	}
}

func (m *Model) coherenceScratch(s *focusScratch) {
	if s.nuniq < 2 {
		return
	}
	if s.nuniq <= pairLimit && m.pairCoherenceScratch(s) {
		return
	}
	m.denseCoherenceScratch(s)
}

func (m *Model) pairCoherenceScratch(s *focusScratch) bool {
	var signs [pairLimit]signRow
	var weights, dots [pairLimit]float64
	var tokens [pairLimit]int
	n := s.nuniq
	mass := 0.
	for i, id := range s.uniq[:n] {
		w := float64(m.scales[id]) * float64(s.freq[id])
		mass += w
		if mass > 512 || math.Trunc(w*8192) != w*8192 {
			return false
		}
		signs[i], tokens[i], weights[i] = m.signs(id), id, w
	}
	for i := 0; i < n; i++ {
		for j := 0; j < i; j++ {
			a, b := &signs[i], &signs[j]
			d := bits.OnesCount64(a[0]^b[0]) + bits.OnesCount64(a[1]^b[1]) +
				bits.OnesCount64(a[2]^b[2]) + bits.OnesCount64(a[3]^b[3]) +
				bits.OnesCount64(a[4]^b[4]) + bits.OnesCount64(a[5]^b[5]) +
				bits.OnesCount64(a[6]^b[6]) + bits.OnesCount64(a[7]^b[7])
			dot := float64(512 - 2*d)
			dots[i] += dot * weights[j]
			dots[j] += dot * weights[i]
		}
	}
	norm := 0.
	for i, w := range weights[:n] {
		norm += w * (dots[i] + 512*w)
	}
	for i, w := range weights[:n] {
		residual := norm - w*(2*dots[i]+512*w)
		if residual > 512e-6 {
			s.cos[tokens[i]] = min(1., max(-1., dots[i]/math.Sqrt(residual*512)))
		}
	}
	return true
}

func (m *Model) denseCoherenceScratch(s *focusScratch) {
	var total [512]float64
	for _, id := range s.uniq[:s.nuniq] {
		w := float64(s.freq[id]) * float64(m.scales[id])
		for pos, bits := range m.signs(id) {
			chunk := total[pos*64:][:64]
			for j := range chunk {
				chunk[j] += [2]float64{-w, w}[bits&1]
				bits >>= 1
			}
		}
	}
	for _, id := range s.uniq[:s.nuniq] {
		w := float64(s.freq[id]) * float64(m.scales[id])
		dot, size := 0., 0.
		for pos, bits := range m.signs(id) {
			for _, value := range total[pos*64:][:64] {
				d := value*[2]float64{-1, 1}[bits&1] - w
				dot += d
				size += d * d
				bits >>= 1
			}
		}
		if size > 512*1e-6 {
			s.cos[id] = min(1., max(-1., dot/math.Sqrt(size*512)))
		}
	}
}
