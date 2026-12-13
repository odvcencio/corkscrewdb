package corkscrewdb

import (
	"math/bits"
	"sort"
	"strings"
	"sync"
)

const (
	roaringChunkShift = 12 // 4096 bits per chunk (64 uint64 words = 512 bytes)
	roaringChunkWords = 64
	roaringChunkMask  = (1 << roaringChunkShift) - 1
)

type bitChunk struct {
	words [roaringChunkWords]uint64
	count uint16
}

// roaringBitset is a sparse chunked bitset over dense integer slot indices.
// Empty 4096-slot chunks remain nil, giving low memory overhead while keeping
// O(1) membership checks, word-level set algebra, and trailing-zero iteration.
type roaringBitset struct {
	chunks []*bitChunk
	count  int
}

func newRoaringBitset() *roaringBitset {
	return &roaringBitset{}
}

func (b *roaringBitset) ensureChunk(ci int) *bitChunk {
	if ci >= len(b.chunks) {
		grow := make([]*bitChunk, ci+1)
		copy(grow, b.chunks)
		b.chunks = grow
	}
	ch := b.chunks[ci]
	if ch == nil {
		ch = &bitChunk{}
		b.chunks[ci] = ch
	}
	return ch
}

func (b *roaringBitset) Set(pos int) {
	if pos < 0 {
		return
	}
	ci := pos >> roaringChunkShift
	wi := (pos & roaringChunkMask) >> 6
	mask := uint64(1) << (uint(pos) & 63)
	ch := b.ensureChunk(ci)
	if ch.words[wi]&mask == 0 {
		ch.words[wi] |= mask
		ch.count++
		b.count++
	}
}

func (b *roaringBitset) Clear(pos int) {
	if b == nil || pos < 0 {
		return
	}
	ci := pos >> roaringChunkShift
	if ci >= len(b.chunks) {
		return
	}
	ch := b.chunks[ci]
	if ch == nil {
		return
	}
	wi := (pos & roaringChunkMask) >> 6
	mask := uint64(1) << (uint(pos) & 63)
	if ch.words[wi]&mask != 0 {
		ch.words[wi] &^= mask
		ch.count--
		b.count--
		if ch.count == 0 {
			b.chunks[ci] = nil
		}
	}
}

func (b *roaringBitset) Contains(pos int) bool {
	if b == nil || pos < 0 {
		return false
	}
	ci := pos >> roaringChunkShift
	if ci >= len(b.chunks) {
		return false
	}
	ch := b.chunks[ci]
	if ch == nil {
		return false
	}
	wi := (pos & roaringChunkMask) >> 6
	return (ch.words[wi] & (uint64(1) << (uint(pos) & 63))) != 0
}

func (b *roaringBitset) Count() int {
	if b == nil {
		return 0
	}
	return b.count
}

func (b *roaringBitset) Clone() *roaringBitset {
	if b == nil || b.count == 0 {
		return newRoaringBitset()
	}
	out := &roaringBitset{
		chunks: make([]*bitChunk, len(b.chunks)),
		count:  b.count,
	}
	for i, ch := range b.chunks {
		if ch != nil {
			cp := *ch
			out.chunks[i] = &cp
		}
	}
	return out
}

func (b *roaringBitset) AndInPlace(other *roaringBitset) {
	if b == nil || b.count == 0 {
		return
	}
	if other == nil || other.count == 0 {
		b.chunks = nil
		b.count = 0
		return
	}
	limit := len(b.chunks)
	if len(other.chunks) < limit {
		for i := len(other.chunks); i < limit; i++ {
			if b.chunks[i] != nil {
				b.count -= int(b.chunks[i].count)
				b.chunks[i] = nil
			}
		}
		limit = len(other.chunks)
	}
	for i := 0; i < limit; i++ {
		ca := b.chunks[i]
		if ca == nil {
			continue
		}
		cb := other.chunks[i]
		if cb == nil {
			b.count -= int(ca.count)
			b.chunks[i] = nil
			continue
		}
		oldCnt := int(ca.count)
		newCnt := 0
		for w := 0; w < roaringChunkWords; w++ {
			v := ca.words[w] & cb.words[w]
			ca.words[w] = v
			newCnt += bits.OnesCount64(v)
		}
		b.count += newCnt - oldCnt
		if newCnt == 0 {
			b.chunks[i] = nil
		} else {
			ca.count = uint16(newCnt)
		}
	}
}

func (b *roaringBitset) AndNotInPlace(other *roaringBitset) {
	if b == nil || b.count == 0 || other == nil || other.count == 0 {
		return
	}
	limit := len(b.chunks)
	if len(other.chunks) < limit {
		limit = len(other.chunks)
	}
	for i := 0; i < limit; i++ {
		ca := b.chunks[i]
		cb := other.chunks[i]
		if ca == nil || cb == nil {
			continue
		}
		oldCnt := int(ca.count)
		newCnt := 0
		for w := 0; w < roaringChunkWords; w++ {
			v := ca.words[w] &^ cb.words[w]
			ca.words[w] = v
			newCnt += bits.OnesCount64(v)
		}
		b.count += newCnt - oldCnt
		if newCnt == 0 {
			b.chunks[i] = nil
		} else {
			ca.count = uint16(newCnt)
		}
	}
}

func (b *roaringBitset) OrInPlace(other *roaringBitset) {
	if other == nil || other.count == 0 {
		return
	}
	for i, cb := range other.chunks {
		if cb == nil {
			continue
		}
		ca := b.ensureChunk(i)
		oldCnt := int(ca.count)
		newCnt := 0
		for w := 0; w < roaringChunkWords; w++ {
			v := ca.words[w] | cb.words[w]
			ca.words[w] = v
			newCnt += bits.OnesCount64(v)
		}
		b.count += newCnt - oldCnt
		ca.count = uint16(newCnt)
	}
}

// ForEach invokes fn for every set bit position in ascending order.
// Iteration stops early if fn returns false.
func (b *roaringBitset) ForEach(fn func(pos int) bool) {
	if b == nil || b.count == 0 {
		return
	}
	for ci, ch := range b.chunks {
		if ch == nil || ch.count == 0 {
			continue
		}
		base := ci << roaringChunkShift
		for wi, word := range ch.words {
			for word != 0 {
				tz := bits.TrailingZeros64(word)
				if !fn(base + (wi << 6) + tz) {
					return
				}
				word &= word - 1
			}
		}
	}
}

// Positions materializes all set bit positions into a dense slice.
func (b *roaringBitset) Positions() []int {
	if b == nil || b.count == 0 {
		return nil
	}
	out := make([]int, 0, b.count)
	b.ForEach(func(pos int) bool {
		out = append(out, pos)
		return true
	})
	return out
}

type metaKeyIndex struct {
	mu         sync.Mutex
	present    *roaringBitset
	eq         map[string]*roaringBitset
	sortedVals []string
	valsDirty  bool
}

func newMetaKeyIndex() *metaKeyIndex {
	return &metaKeyIndex{
		present: newRoaringBitset(),
		eq:      make(map[string]*roaringBitset),
	}
}

func (mk *metaKeyIndex) sortedValues() []string {
	mk.mu.Lock()
	defer mk.mu.Unlock()
	if !mk.valsDirty {
		return mk.sortedVals
	}
	vals := make([]string, 0, len(mk.eq))
	for v, bs := range mk.eq {
		if bs.Count() > 0 {
			vals = append(vals, v)
		}
	}
	sort.Strings(vals)
	mk.sortedVals = vals
	mk.valsDirty = false
	return vals
}

// metaIndex maintains roaring bitsets per (metadata key, value) for fast
// pre-filtering and selectivity-guided flat/HNSW execution.
// Callers synchronize access via the owning index's mu.
type metaIndex struct {
	live    *roaringBitset
	hasMeta *roaringBitset
	byKey   map[string]*metaKeyIndex
}

func newMetaIndex() *metaIndex {
	return &metaIndex{
		live:    newRoaringBitset(),
		hasMeta: newRoaringBitset(),
		byKey:   make(map[string]*metaKeyIndex),
	}
}

func (m *metaIndex) SetSlot(pos int, meta map[string]string) {
	m.live.Set(pos)
	if len(meta) > 0 {
		m.hasMeta.Set(pos)
	} else {
		m.hasMeta.Clear(pos)
	}
	for k, v := range meta {
		ki := m.byKey[k]
		if ki == nil {
			ki = newMetaKeyIndex()
			m.byKey[k] = ki
		}
		ki.present.Set(pos)
		bs := ki.eq[v]
		if bs == nil {
			bs = newRoaringBitset()
			ki.eq[v] = bs
			ki.mu.Lock()
			ki.valsDirty = true
			ki.mu.Unlock()
		}
		bs.Set(pos)
	}
}

func (m *metaIndex) ClearSlot(pos int, oldMeta map[string]string) {
	m.live.Clear(pos)
	m.hasMeta.Clear(pos)
	for k, v := range oldMeta {
		ki := m.byKey[k]
		if ki == nil {
			continue
		}
		ki.present.Clear(pos)
		if bs := ki.eq[v]; bs != nil {
			bs.Clear(pos)
			if bs.Count() == 0 {
				delete(ki.eq, v)
				ki.mu.Lock()
				ki.valsDirty = true
				ki.mu.Unlock()
			}
		}
		if ki.present.Count() == 0 {
			delete(m.byKey, k)
		}
	}
}

func (m *metaIndex) LiveCount() int {
	if m == nil {
		return 0
	}
	return m.live.Count()
}

// Match evaluates filters against the roaring metadata index, returning the
// matching live slot bitset and the total live entry count.
func (m *metaIndex) Match(filters []FilterOption) (matched *roaringBitset, totalLive int) {
	if m == nil {
		return nil, 0
	}
	totalLive = m.live.Count()
	if totalLive == 0 || len(filters) == 0 {
		return m.live.Clone(), totalLive
	}

	var cur *roaringBitset
	for _, f := range filters {
		var step *roaringBitset
		switch f.op {
		case filterEq:
			ki := m.byKey[f.key]
			if f.value == "" {
				// Preserve existing matchesFilters(meta, Filter(k, "")) semantics:
				// matches any live entry with non-nil meta where meta[k] == ""
				// (either key absent or key explicitly "").
				step = m.hasMeta.Clone()
				if ki != nil {
					step.AndNotInPlace(ki.present)
					if eqEmpty := ki.eq[""]; eqEmpty != nil {
						step.OrInPlace(eqEmpty)
					}
				}
			} else if ki != nil {
				if bs := ki.eq[f.value]; bs != nil {
					step = bs
				} else {
					return newRoaringBitset(), totalLive
				}
			} else {
				return newRoaringBitset(), totalLive
			}

		case filterNeq:
			// Matches every live slot EXCEPT those where meta[key] == value
			// (matching FilterNotEqual semantics: nil/missing key != non-empty value;
			// if value == "", matches entries where key is present with non-empty val
			// OR meta == nil).
			if cur == nil {
				cur = m.live.Clone()
			}
			if ki := m.byKey[f.key]; ki != nil {
				if f.value == "" {
					// Exclude entries where meta != nil and meta[key] == "".
					excl := m.hasMeta.Clone()
					excl.AndNotInPlace(ki.present)
					if eqEmpty := ki.eq[""]; eqEmpty != nil {
						excl.OrInPlace(eqEmpty)
					}
					cur.AndNotInPlace(excl)
				} else if bs := ki.eq[f.value]; bs != nil {
					cur.AndNotInPlace(bs)
				}
			} else if f.value == "" {
				cur.AndNotInPlace(m.hasMeta)
			}
			if cur.Count() == 0 {
				return cur, totalLive
			}
			continue

		case filterIn:
			ki := m.byKey[f.key]
			if ki == nil || len(f.values) == 0 {
				return newRoaringBitset(), totalLive
			}
			union := newRoaringBitset()
			for _, v := range f.values {
				if bs := ki.eq[v]; bs != nil {
					union.OrInPlace(bs)
				}
			}
			if union.Count() == 0 {
				return union, totalLive
			}
			step = union

		case filterPrefix:
			ki := m.byKey[f.key]
			if ki == nil {
				return newRoaringBitset(), totalLive
			}
			if f.value == "" {
				step = ki.present
			} else {
				vals := ki.sortedValues()
				start := sort.SearchStrings(vals, f.value)
				union := newRoaringBitset()
				for i := start; i < len(vals); i++ {
					if !strings.HasPrefix(vals[i], f.value) {
						break
					}
					union.OrInPlace(ki.eq[vals[i]])
				}
				if union.Count() == 0 {
					return union, totalLive
				}
				step = union
			}

		case filterRange:
			ki := m.byKey[f.key]
			if ki == nil {
				return newRoaringBitset(), totalLive
			}
			vals := ki.sortedValues()
			start := 0
			if f.hasMin {
				start = sort.SearchStrings(vals, f.value)
			}
			union := newRoaringBitset()
			for i := start; i < len(vals); i++ {
				if f.hasMax && vals[i] > f.maxVal {
					break
				}
				union.OrInPlace(ki.eq[vals[i]])
			}
			if union.Count() == 0 {
				return union, totalLive
			}
			step = union
		}

		if cur == nil {
			cur = step.Clone()
		} else {
			cur.AndInPlace(step)
		}
		if cur.Count() == 0 {
			return cur, totalLive
		}
	}

	if cur == nil {
		return m.live.Clone(), totalLive
	}
	return cur, totalLive
}
