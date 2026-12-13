package corkscrewdb

import (
	"container/heap"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"
)

const (
	bm25FieldText      = 0
	bm25FieldID        = 1
	bm25FieldMetaHigh  = 2
	bm25FieldMetaOther = 3
	bm25NumFields      = 4

	bm25K1 = 1.2
)

var (
	bm25FieldWeights = [bm25NumFields]float64{
		bm25FieldText:      1.0,
		bm25FieldID:        2.0,
		bm25FieldMetaHigh:  2.0,
		bm25FieldMetaOther: 1.0,
	}
	bm25FieldB = [bm25NumFields]float64{
		bm25FieldText:      0.75,
		bm25FieldID:        0.50,
		bm25FieldMetaHigh:  0.50,
		bm25FieldMetaOther: 0.50,
	}
)

func isHighBoostMetaKey(k string) bool {
	switch strings.ToLower(k) {
	case "title", "name", "symbol", "path", "file", "filepath", "file_path", "entity_key", "func", "function", "type", "class", "module", "package":
		return true
	default:
		return false
	}
}

// TokenizeCodeAware splits text into lowercased code-aware tokens.
// It handles snake_case, kebab-case, camelCase, PascalCase, and acronym
// boundaries (e.g. "parseHTTPRequest" -> "parsehttprequest", "parse", "http",
// "request"; "bm25_index" -> "bm25_index", "bm25", "index").
func TokenizeCodeAware(text string) []string {
	if text == "" {
		return nil
	}
	var out []string
	runes := []rune(text)
	n := len(runes)
	i := 0
	for i < n {
		// Skip non-identifier runes (anything not letter, digit, or underscore).
		for i < n && !isIdentRune(runes[i]) {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && isIdentRune(runes[i]) {
			i++
		}
		emitIdentTokens(runes[start:i], &out)
	}
	return out
}

func isIdentRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func emitIdentTokens(run []rune, out *[]string) {
	// Trim leading/trailing underscores.
	for len(run) > 0 && run[0] == '_' {
		run = run[1:]
	}
	for len(run) > 0 && run[len(run)-1] == '_' {
		run = run[:len(run)-1]
	}
	if len(run) == 0 {
		return
	}

	// Split by '_' first, then split each segment on camelCase / acronym boundaries.
	var parts []string
	segStart := 0
	hasUnderscore := false
	for i := 0; i <= len(run); i++ {
		if i == len(run) || run[i] == '_' {
			if i < len(run) {
				hasUnderscore = true
			}
			if i > segStart {
				splitCamelSegment(run[segStart:i], &parts)
			}
			segStart = i + 1
		}
	}
	if len(parts) == 0 {
		return
	}
	if len(parts) == 1 {
		*out = append(*out, parts[0])
		return
	}
	// Emit full normalized identifier for exact-symbol IDF precision, plus all sub-tokens.
	full := strings.ToLower(string(run))
	*out = append(*out, full)
	if hasUnderscore {
		// Also emit joined form without underscores if different (e.g. foo_bar -> foobar? no, parts cover it).
	}
	for _, p := range parts {
		if p != full {
			*out = append(*out, p)
		}
	}
}

func splitCamelSegment(seg []rune, out *[]string) {
	if len(seg) == 0 {
		return
	}
	start := 0
	for i := 1; i < len(seg); i++ {
		prev := seg[i-1]
		cur := seg[i]
		// Boundary 1: lower/digit -> upper (e.g. "get|URL", "v2|Encoder")
		if (unicode.IsLower(prev) || unicode.IsDigit(prev)) && unicode.IsUpper(cur) {
			*out = append(*out, strings.ToLower(string(seg[start:i])))
			start = i
			continue
		}
		// Boundary 2: acronym -> PascalWord (e.g. "HTTP|Server")
		if i+1 < len(seg) && unicode.IsUpper(prev) && unicode.IsUpper(cur) && unicode.IsLower(seg[i+1]) {
			*out = append(*out, strings.ToLower(string(seg[start:i])))
			start = i
			continue
		}
	}
	*out = append(*out, strings.ToLower(string(seg[start:])))
}

type bm25Posting struct {
	docID uint32
	tf    [bm25NumFields]uint16
}

type bm25Doc struct {
	key   string
	alive bool
	lens  [bm25NumFields]uint32
	terms []string
}

type bm25Hit struct {
	Key   string
	Score float32
}

type bm25Scratch struct {
	marks   []uint32
	scores  []float64
	touched []uint32
	gen     uint32
}

// bm25Index is a concurrency-safe per-collection BM25F inverted index.
type bm25Index struct {
	mu          sync.RWMutex
	keyToDoc    map[string]uint32
	docs        []bm25Doc
	postings    map[string][]bm25Posting
	totalLen    [bm25NumFields]uint64
	docCount    uint32
	scratchPool sync.Pool
}

func (b *bm25Index) acquireScratch(n int) *bm25Scratch {
	var sc *bm25Scratch
	if raw := b.scratchPool.Get(); raw != nil {
		sc = raw.(*bm25Scratch)
	} else {
		sc = &bm25Scratch{}
	}
	if len(sc.marks) < n {
		sc.marks = make([]uint32, n)
		sc.scores = make([]float64, n)
		sc.gen = 0
	}
	sc.gen++
	if sc.gen == 0 {
		clear(sc.marks)
		sc.gen = 1
	}
	sc.touched = sc.touched[:0]
	return sc
}

func (b *bm25Index) releaseScratch(sc *bm25Scratch) {
	if sc != nil {
		sc.touched = sc.touched[:0]
		b.scratchPool.Put(sc)
	}
}

func newBM25Index() *bm25Index {
	return &bm25Index{
		keyToDoc: make(map[string]uint32),
		postings: make(map[string][]bm25Posting),
	}
}

func (b *bm25Index) Len() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return int(b.docCount)
}

// Upsert inserts or replaces a document in the BM25F inverted index.
func (b *bm25Index) Upsert(key, text string, metadata map[string]string) {
	// Tokenize outside the lock to minimize write-lock hold time.
	var fieldLens [bm25NumFields]uint32
	termTF := make(map[string][bm25NumFields]uint16)

	addTokens := func(field int, s string) {
		toks := TokenizeCodeAware(s)
		fieldLens[field] += uint32(len(toks))
		for _, tok := range toks {
			tf := termTF[tok]
			if tf[field] < math.MaxUint16 {
				tf[field]++
			}
			termTF[tok] = tf
		}
	}

	addTokens(bm25FieldText, text)
	addTokens(bm25FieldID, key)
	for mk, mv := range metadata {
		if mv == "" {
			continue
		}
		if isHighBoostMetaKey(mk) {
			addTokens(bm25FieldMetaHigh, mv)
		} else {
			addTokens(bm25FieldMetaOther, mv)
		}
	}

	terms := make([]string, 0, len(termTF))
	for t := range termTF {
		terms = append(terms, t)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if oldID, exists := b.keyToDoc[key]; exists {
		b.deleteDocLocked(oldID)
		delete(b.keyToDoc, key)
	}

	docID := uint32(len(b.docs))
	b.docs = append(b.docs, bm25Doc{
		key:   key,
		alive: true,
		lens:  fieldLens,
		terms: terms,
	})
	b.keyToDoc[key] = docID
	b.docCount++
	for f := 0; f < bm25NumFields; f++ {
		b.totalLen[f] += uint64(fieldLens[f])
	}
	for _, t := range terms {
		// Monotonic docID guarantees postings stay strictly ascending by docID.
		b.postings[t] = append(b.postings[t], bm25Posting{
			docID: docID,
			tf:    termTF[t],
		})
	}
	b.maybeCompactLocked()
}

// Delete removes key from the BM25F inverted index.
func (b *bm25Index) Delete(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	docID, ok := b.keyToDoc[key]
	if !ok {
		return
	}
	b.deleteDocLocked(docID)
	delete(b.keyToDoc, key)
	b.maybeCompactLocked()
}

func (b *bm25Index) maybeCompactLocked() {
	dead := len(b.docs) - int(b.docCount)
	if dead < 256 || dead*2 <= len(b.docs) {
		return
	}
	b.compactLocked()
}

func (b *bm25Index) compactLocked() {
	remap := make([]uint32, len(b.docs))
	newDocs := make([]bm25Doc, 0, int(b.docCount))
	clear(b.keyToDoc)
	for oldID, doc := range b.docs {
		if !doc.alive {
			continue
		}
		newID := uint32(len(newDocs))
		remap[oldID] = newID
		newDocs = append(newDocs, doc)
		b.keyToDoc[doc.key] = newID
	}
	for term, pl := range b.postings {
		write := 0
		for i := range pl {
			oldID := int(pl[i].docID)
			if oldID >= len(b.docs) || !b.docs[oldID].alive {
				continue
			}
			pl[write] = bm25Posting{
				docID: remap[oldID],
				tf:    pl[i].tf,
			}
			write++
		}
		if write == 0 {
			delete(b.postings, term)
		} else {
			b.postings[term] = pl[:write]
		}
	}
	b.docs = newDocs
}

func (b *bm25Index) deleteDocLocked(docID uint32) {
	doc := &b.docs[docID]
	if !doc.alive {
		return
	}
	doc.alive = false
	if b.docCount > 0 {
		b.docCount--
	}
	for f := 0; f < bm25NumFields; f++ {
		if b.totalLen[f] >= uint64(doc.lens[f]) {
			b.totalLen[f] -= uint64(doc.lens[f])
		} else {
			b.totalLen[f] = 0
		}
	}
	for _, t := range doc.terms {
		pl := b.postings[t]
		pos := sort.Search(len(pl), func(i int) bool { return pl[i].docID >= docID })
		if pos < len(pl) && pl[pos].docID == docID {
			copy(pl[pos:], pl[pos+1:])
			pl = pl[:len(pl)-1]
			if len(pl) == 0 {
				delete(b.postings, t)
			} else {
				b.postings[t] = pl
			}
		}
	}
	doc.terms = nil
	doc.key = ""
}

// Search scores documents matching query using BM25F over the inverted posting
// lists. accept (when non-nil) filters candidate keys before accumulation.
func (b *bm25Index) Search(query string, k int, accept func(key string) bool) []bm25Hit {
	if k <= 0 {
		return nil
	}
	qTokens := TokenizeCodeAware(query)
	if len(qTokens) == 0 {
		return nil
	}
	// Deduplicate query terms with query-term frequency.
	qtf := make(map[string]int, len(qTokens))
	qOrder := make([]string, 0, len(qTokens))
	for _, tok := range qTokens {
		if qtf[tok] == 0 {
			qOrder = append(qOrder, tok)
		}
		qtf[tok]++
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.docCount == 0 {
		return nil
	}
	nDocs := float64(b.docCount)
	var avgdl [bm25NumFields]float64
	for f := 0; f < bm25NumFields; f++ {
		avg := float64(b.totalLen[f]) / nDocs
		if avg <= 0 {
			avg = 1.0
		}
		avgdl[f] = avg
	}

	// Accumulate scores only for documents that appear in at least one query term's
	// posting list using a pooled generation-stamped flat slice (O(sum of posting
	// lengths), zero per-query map hashing or O(N) clears).
	sc := b.acquireScratch(len(b.docs))
	defer b.releaseScratch(sc)
	marks := sc.marks
	scores := sc.scores
	gen := sc.gen
	// Reserve gen+1 when accept != nil to memoize rejected docs without a map.
	rejectGen := uint32(0)
	if accept != nil {
		sc.gen++
		if sc.gen == 0 {
			clear(sc.marks)
			sc.gen = 1
			gen = 1
			sc.gen = 2
		}
		rejectGen = sc.gen
	}

	for _, term := range qOrder {
		pl := b.postings[term]
		if len(pl) == 0 {
			continue
		}
		df := float64(len(pl))
		idf := math.Log(1.0 + (nDocs-df+0.5)/(df+0.5))
		qWeight := float64(qtf[term]) * idf
		for _, p := range pl {
			docID := p.docID
			doc := &b.docs[docID]
			if !doc.alive {
				continue
			}
			m := marks[docID]
			if accept != nil {
				if m == rejectGen {
					continue
				}
				if m != gen {
					if !accept(doc.key) {
						marks[docID] = rejectGen
						continue
					}
				}
			}
			var tfNorm float64
			for f := 0; f < bm25NumFields; f++ {
				if p.tf[f] == 0 {
					continue
				}
				bf := bm25FieldB[f]
				denom := 1.0 - bf + bf*(float64(doc.lens[f])/avgdl[f])
				tfNorm += bm25FieldWeights[f] * float64(p.tf[f]) / denom
			}
			if tfNorm <= 0 {
				continue
			}
			delta := qWeight * (tfNorm * (bm25K1 + 1.0)) / (tfNorm + bm25K1)
			if m != gen {
				marks[docID] = gen
				scores[docID] = delta
				sc.touched = append(sc.touched, docID)
			} else {
				scores[docID] += delta
			}
		}
	}

	if len(sc.touched) == 0 {
		return nil
	}

	h := &bm25MinHeap{}
	for _, docID := range sc.touched {
		hit := bm25Hit{Key: b.docs[docID].key, Score: float32(scores[docID])}
		if h.Len() < k {
			heap.Push(h, hit)
		} else if hit.Score > (*h)[0].Score || (hit.Score == (*h)[0].Score && hit.Key < (*h)[0].Key) {
			(*h)[0] = hit
			heap.Fix(h, 0)
		}
	}

	out := make([]bm25Hit, h.Len())
	copy(out, *h)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Key < out[j].Key
	})
	return out
}

type bm25MinHeap []bm25Hit

func (h bm25MinHeap) Len() int { return len(h) }
func (h bm25MinHeap) Less(i, j int) bool {
	if h[i].Score != h[j].Score {
		return h[i].Score < h[j].Score
	}
	// Worse tie (larger key) sits on top of the min-heap so smaller keys survive.
	return h[i].Key > h[j].Key
}
func (h bm25MinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *bm25MinHeap) Push(x any)   { *h = append(*h, x.(bm25Hit)) }
func (h *bm25MinHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
