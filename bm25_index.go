package corkscrewdb

import (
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
	if out, ok := tokenizeCodeAwareASCII(text); ok {
		return out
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

// tokenizeCodeAwareASCII is the ASCII byte fast path for TokenizeCodeAware:
// it avoids the []rune allocation and unicode classification entirely. It
// reports ok=false as soon as it sees a non-ASCII byte so the caller can
// fall back to the rune path (discarding any partial output).
func tokenizeCodeAwareASCII(text string) ([]string, bool) {
	// Pre-size: identifier tokens average well under 1 per 4 bytes, and each
	// identifier may emit several sub-tokens; len/4 avoids most regrowth.
	out := make([]string, 0, len(text)/4+1)
	n := len(text)
	i := 0
	for i < n {
		if text[i] >= 0x80 {
			return nil, false
		}
		for i < n && !isIdentByte(text[i]) {
			if text[i] >= 0x80 {
				return nil, false
			}
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && isIdentByte(text[i]) {
			i++
		}
		emitIdentTokensASCII(text[start:i], &out)
	}
	return out, true
}

func isIdentByte(b byte) bool {
	return b == '_' || ('a' <= b && b <= 'z') || ('A' <= b && b <= 'Z') || ('0' <= b && b <= '9')
}

func isLowerByte(b byte) bool { return 'a' <= b && b <= 'z' }

func isUpperByte(b byte) bool { return 'A' <= b && b <= 'Z' }

func isDigitByte(b byte) bool { return '0' <= b && b <= '9' }

// lowerASCII returns s lowercased, reusing s itself when it has no upper-case
// bytes (the common case for already-lowercase identifier parts).
func lowerASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if isUpperByte(s[i]) {
			// Stack scratch for identifiers up to 64 bytes; only the final
			// string conversion allocates.
			var buf [64]byte
			var b []byte
			if len(s) <= len(buf) {
				b = buf[:len(s)]
			} else {
				b = make([]byte, len(s))
			}
			copy(b, s)
			for j, c := range b {
				if isUpperByte(c) {
					b[j] = c + ('a' - 'A')
				}
			}
			return string(b)
		}
	}
	return s
}

func emitIdentTokensASCII(run string, out *[]string) {
	for len(run) > 0 && run[0] == '_' {
		run = run[1:]
	}
	for len(run) > 0 && run[len(run)-1] == '_' {
		run = run[:len(run)-1]
	}
	if len(run) == 0 {
		return
	}
	// Stack-backed parts buffer for the common (<= 8 sub-token) case.
	var partsBuf [8]string
	parts := partsBuf[:0]
	segStart := 0
	for i := 0; i <= len(run); i++ {
		if i == len(run) || run[i] == '_' {
			if i > segStart {
				splitCamelSegmentASCII(run[segStart:i], &parts)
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
	full := lowerASCII(run)
	*out = append(*out, full)
	for _, p := range parts {
		if p != full {
			*out = append(*out, p)
		}
	}
}

func splitCamelSegmentASCII(seg string, out *[]string) {
	if len(seg) == 0 {
		return
	}
	start := 0
	for i := 1; i < len(seg); i++ {
		prev := seg[i-1]
		cur := seg[i]
		if (isLowerByte(prev) || isDigitByte(prev)) && isUpperByte(cur) {
			*out = append(*out, lowerASCII(seg[start:i]))
			start = i
			continue
		}
		if i+1 < len(seg) && isUpperByte(prev) && isUpperByte(cur) && isLowerByte(seg[i+1]) {
			*out = append(*out, lowerASCII(seg[start:i]))
			start = i
			continue
		}
	}
	*out = append(*out, lowerASCII(seg[start:]))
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
	mu       sync.RWMutex
	keyToDoc map[string]uint32
	docs     []bm25Doc
	postings map[string][]bm25Posting
	// termDF is the live document frequency per term (number of alive docs
	// containing the term). It lets deleteDocLocked stay O(T) instead of
	// shifting every posting list, and lets Search compute IDF without
	// counting dead postings that compactLocked has not purged yet.
	termDF      map[string]uint32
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
		termDF:   make(map[string]uint32),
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

	// Tolerate a zero-value index not built via newBM25Index.
	if b.keyToDoc == nil {
		b.keyToDoc = make(map[string]uint32)
	}
	if b.postings == nil {
		b.postings = make(map[string][]bm25Posting)
	}
	if b.termDF == nil {
		b.termDF = make(map[string]uint32)
	}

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
		b.termDF[t]++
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
		// After purging dead postings the live posting count is the live DF.
		if b.termDF != nil {
			if write == 0 {
				delete(b.termDF, term)
			} else {
				b.termDF[term] = uint32(write)
			}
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
	// Lazy deletion: only decrement the live termDF in O(T). The dead
	// postings stay in the posting lists (Search skips !alive docs and
	// uses termDF for IDF) until compactLocked purges them in bulk,
	// instead of paying an O(N) memmove shift per term here.
	if b.termDF != nil {
		for _, t := range doc.terms {
			if df := b.termDF[t]; df <= 1 {
				delete(b.termDF, t)
			} else {
				b.termDF[t] = df - 1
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
	// Deduplicate query terms with query-term frequency. Short queries (the
	// overwhelming majority) use stack arrays with linear dedup; the map is only
	// allocated for long queries.
	var qOrderBuf [8]string
	var qtfBuf [8]int
	var qOrder []string
	var qtfArr []int
	var qtfMap map[string]int
	if len(qTokens) <= len(qOrderBuf) {
		qOrder = qOrderBuf[:0]
		qtfArr = qtfBuf[:0]
		for _, tok := range qTokens {
			found := -1
			for i, t := range qOrder {
				if t == tok {
					found = i
					break
				}
			}
			if found < 0 {
				qOrder = append(qOrder, tok)
				qtfArr = append(qtfArr, 1)
			} else {
				qtfArr[found]++
			}
		}
	} else {
		qtfMap = make(map[string]int, len(qTokens))
		qOrder = make([]string, 0, len(qTokens))
		for _, tok := range qTokens {
			if qtfMap[tok] == 0 {
				qOrder = append(qOrder, tok)
			}
			qtfMap[tok]++
		}
	}
	qtfOf := func(i int, term string) float64 {
		if qtfMap != nil {
			return float64(qtfMap[term])
		}
		return float64(qtfArr[i])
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
	// Hoist per-field constants out of the inner posting loop:
	// denom = 1-bf + bf*(docLen/avgdl) == c0[f] + docLen*c1[f].
	var c0, c1 [bm25NumFields]float64
	for f := 0; f < bm25NumFields; f++ {
		bf := bm25FieldB[f]
		c0[f] = 1.0 - bf
		c1[f] = bf / avgdl[f]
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

	for qi, term := range qOrder {
		pl := b.postings[term]
		if len(pl) == 0 {
			continue
		}
		var df float64
		if b.termDF != nil {
			df = float64(b.termDF[term])
		} else {
			// Fallback for an index not maintaining termDF: count live postings.
			for _, p := range pl {
				if int(p.docID) < len(b.docs) && b.docs[p.docID].alive {
					df++
				}
			}
		}
		if df <= 0 {
			continue
		}
		idf := math.Log(1.0 + (nDocs-df+0.5)/(df+0.5))
		qWeight := qtfOf(qi, term) * idf
		qScale := qWeight * (bm25K1 + 1.0)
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
				denom := c0[f] + float64(doc.lens[f])*c1[f]
				tfNorm += bm25FieldWeights[f] * float64(p.tf[f]) / denom
			}
			if tfNorm <= 0 {
				continue
			}
			delta := qScale * tfNorm / (tfNorm + bm25K1)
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

	h := bm25MinHeap{docs: b.docs, items: make([]bm25TopItem, 0, min(k, len(sc.touched)))}
	for _, docID := range sc.touched {
		item := bm25TopItem{docID: docID, score: float32(scores[docID])}
		if h.len() < k {
			h.push(item)
		} else if top := h.items[0]; item.score > top.score || (item.score == top.score && b.docs[docID].key < b.docs[top.docID].key) {
			h.replaceTop(item)
		}
	}

	out := make([]bm25Hit, h.len())
	for i, item := range h.items {
		out[i] = bm25Hit{Key: b.docs[item.docID].key, Score: item.score}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// bm25TopItem is a concrete (docID, score) heap element: no interface
// boxing and no duplicated key string per candidate.
type bm25TopItem struct {
	docID uint32
	score float32
}

// bm25MinHeap is a concrete typed min-heap over bm25TopItem (worst retained
// hit on top), hand-rolled instead of the stdlib heap interface to avoid
// boxing every push/pop through any. docs is the index's doc slice, held for the duration
// of a Search (under the read lock) purely for key tie-breaking.
type bm25MinHeap struct {
	items []bm25TopItem
	docs  []bm25Doc
}

func (h *bm25MinHeap) len() int { return len(h.items) }

func (h *bm25MinHeap) less(i, j int) bool {
	a, b := h.items[i], h.items[j]
	if a.score != b.score {
		return a.score < b.score
	}
	// Worse tie (larger key) sits on top of the min-heap so smaller keys survive.
	return h.docs[a.docID].key > h.docs[b.docID].key
}

func (h *bm25MinHeap) swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *bm25MinHeap) push(item bm25TopItem) {
	h.items = append(h.items, item)
	h.up(len(h.items) - 1)
}

func (h *bm25MinHeap) pop() bm25TopItem {
	n := len(h.items) - 1
	h.swap(0, n)
	item := h.items[n]
	h.items = h.items[:n]
	if n > 0 {
		h.down(0)
	}
	return item
}

// replaceTop overwrites the worst retained hit and restores the heap order.
func (h *bm25MinHeap) replaceTop(item bm25TopItem) {
	h.items[0] = item
	h.down(0)
}

func (h *bm25MinHeap) up(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.less(i, parent) {
			break
		}
		h.swap(i, parent)
		i = parent
	}
}

func (h *bm25MinHeap) down(i int) {
	n := len(h.items)
	for {
		smallest := i
		if l := 2*i + 1; l < n && h.less(l, smallest) {
			smallest = l
		}
		if r := 2*i + 2; r < n && h.less(r, smallest) {
			smallest = r
		}
		if smallest == i {
			break
		}
		h.swap(i, smallest)
		i = smallest
	}
}
