package omni

import (
	"encoding/binary"
	"fmt"
	"math"
)

// A Focus table may append one little-endian float32 angle and up to
// 64 sorted uint32 unigram or bigram codes. Special tokens cannot be cues.
func (p *orderPool) readCues(b []byte) error {
	if len(b) < 8 || len(b) > 4+64*4 || len(b)%4 != 0 {
		return fmt.Errorf("invalid omni rotation length")
	}
	theta := float64(math.Float32frombits(binary.LittleEndian.Uint32(b)))
	if !(theta > 0 && theta <= 1) {
		return fmt.Errorf("invalid omni rotation angle")
	}
	codes := make(map[int]bool, len(b)/4-1)
	prev := 0
	for i := 4; i < len(b); i += 4 {
		raw := binary.LittleEndian.Uint32(b[i:])
		a, k := raw/8192, raw%8192
		if k < 5 || (a != 0 && a < 5) || a >= 8192 || int(raw) <= prev {
			return fmt.Errorf("invalid omni rotation code")
		}
		prev = int(raw)
		codes[prev] = true
	}
	p.angle, p.cues = theta, codes
	return nil
}

// Apply at most one orthogonal rotation. Two texts shifted by the same
// angle retain their relative cosine, and repeated cues do not compound.
func (p *orderPool) rotate(sum *[512]float64, ids []int) {
	for i, id := range ids {
		if !p.cues[id] && (i == 0 || !p.cues[ids[i-1]*8192+id]) {
			continue
		}
		u := max(0., float64(len(ids)-20)/24)
		s, c := math.Sincos(p.angle / (1 + u*u))
		for j, x := range sum[:256] {
			y := sum[j+256]
			sum[j], sum[j+256] = c*x-s*y, s*x+c*y
		}
		return
	}
}
