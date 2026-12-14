package omni

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

var specials = [...]string{"[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]"}

// ASCII classification tables mirror the exact predicate order in segment:
// unicode.IsSpace first, then unicode.C, then the ASCII punctuation class.
var asciiSpace = func() (table [128]bool) {
	for i := range table {
		table[i] = unicode.IsSpace(rune(i))
	}
	return
}()

var asciiIsC = func() (table [128]bool) {
	for i := range table {
		table[i] = unicode.Is(unicode.C, rune(i))
	}
	return
}()

var asciiPunctClass = func() (table [128]bool) {
	for i := range table {
		r := rune(i)
		table[i] = i >= 33 && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}
	return
}()

var asciiLower = func() (table [128]byte) {
	for i := range table {
		table[i] = byte(i)
		if i >= 'A' && i <= 'Z' {
			table[i] = byte(i + 'a' - 'A')
		}
	}
	return
}()

// tokTables holds per-model tokenizer lookups built once from the immutable
// vocabulary. Ordered models carry theirs on orderPool (built in readOrder,
// i.e. during Decode); orderless models use tokTablesCache.
type tokTables struct {
	asciiPunct   [128]int32 // token ID for single-byte punctuation, else 1; -1 if not punctuation class
	subvocab     map[string]int
	maxWordBytes int
	maxSubBytes  int
}

var tokTablesCache sync.Map // *Model -> *tokTables (orderless models only)

var wordBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 64); return &b }}

// maxPooledWordBuf caps the capacity of word buffers returned to wordBufPool
// so one pathological input cannot pin a huge slice in the pool.
const maxPooledWordBuf = 4096

func putWordBuf(wb *[]byte, word []byte) {
	if cap(word) > maxPooledWordBuf {
		word = make([]byte, 0, 64)
	}
	*wb = word[:0]
	wordBufPool.Put(wb)
}

func buildTokTables(vocab map[string]int) *tokTables {
	t := &tokTables{subvocab: make(map[string]int, len(vocab))}
	for b := range t.asciiPunct {
		if asciiPunctClass[b] {
			t.asciiPunct[b] = 1
		} else {
			t.asciiPunct[b] = -1
		}
	}
	for tok, id := range vocab {
		if rest, ok := strings.CutPrefix(tok, "##"); ok {
			t.subvocab[rest] = id
			if len(rest) > t.maxSubBytes {
				t.maxSubBytes = len(rest)
			}
			continue
		}
		if len(tok) > t.maxWordBytes {
			t.maxWordBytes = len(tok)
		}
		if len(tok) == 1 && tok[0] < 128 && asciiPunctClass[tok[0]] {
			t.asciiPunct[tok[0]] = int32(id)
		}
	}
	return t
}

func (m *Model) tokTablesFor() *tokTables {
	if m.order != nil && m.order.tok != nil {
		return m.order.tok
	}
	if v, ok := tokTablesCache.Load(m); ok {
		return v.(*tokTables)
	}
	t := buildTokTables(m.vocab)
	v, _ := tokTablesCache.LoadOrStore(m, t)
	return v.(*tokTables)
}

func readVocabulary(data []byte, size int, coded bool) (map[string]int, error) {
	var tok struct {
		Version    string
		Normalizer struct {
			Type      string
			Lowercase bool
			Clean     bool  `json:"clean_text"`
			Chinese   bool  `json:"handle_chinese_chars"`
			Strip     *bool `json:"strip_accents"`
		}
		Split struct{ Type string } `json:"pre_tokenizer"`
		Model struct {
			Type     string
			Vocab    []string
			Prefixes string
			Prefix   string `json:"continuing_subword_prefix"`
			Max      int    `json:"max_input_chars_per_word"`
			Unknown  string `json:"unk_token"`
		}
		Added []struct {
			ID                                  int
			Content                             string
			SingleWord                          bool `json:"single_word"`
			LStrip, RStrip, Normalized, Special bool
		} `json:"added_tokens"`
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("invalid tokenizer UTF-8")
	}
	if err := json.Unmarshal(data, &tok); err != nil {
		return nil, err
	}
	n, m := tok.Normalizer, tok.Model
	if tok.Version != "1.0" || n.Type != "BertNormalizer" || !n.Lowercase || !n.Clean ||
		!n.Chinese || (n.Strip != nil && !*n.Strip) || tok.Split.Type != "BertPreTokenizer" ||
		m.Type != "WordPiece" || m.Unknown != "[UNK]" || m.Prefix != "##" || m.Max != 100 ||
		len(m.Vocab) != size || len(tok.Added) != len(specials) {
		return nil, fmt.Errorf("unsupported omni tokenizer")
	}
	if coded {
		if err := expandVocabulary(m.Vocab, m.Prefixes); err != nil {
			return nil, err
		}
	} else if m.Prefixes != "" {
		return nil, fmt.Errorf("unexpected vocabulary prefixes")
	}
	for i, x := range tok.Added {
		if x.ID != i || x.Content != specials[i] || m.Vocab[i] != x.Content || x.SingleWord || x.LStrip || x.RStrip || x.Normalized || !x.Special {
			return nil, fmt.Errorf("invalid special token at %d", i)
		}
	}
	vocab := make(map[string]int, len(m.Vocab))
	for i, s := range m.Vocab {
		if _, ok := vocab[s]; ok || s == "" {
			return nil, fmt.Errorf("empty or duplicate token at %d", i)
		}
		vocab[s] = i
	}
	return vocab, nil
}

// Each prefix stores the number of leading runes shared with the preceding
// token, as one ASCII letter. Token order and IDs remain unchanged.
func expandVocabulary(words []string, prefixes string) error {
	if len(prefixes) != len(words) {
		return fmt.Errorf("invalid vocabulary prefix count")
	}
	var previous []rune
	for i, suffix := range words {
		keep := int(prefixes[i]) - 'A'
		if keep < 0 || keep > 25 || keep > len(previous) || keep+utf8.RuneCountInString(suffix) > 100 {
			return fmt.Errorf("invalid vocabulary prefix at %d", i)
		}
		words[i] = string(previous[:keep]) + suffix
		previous = []rune(words[i])
	}
	return nil
}

// Tokenize follows the uncased BERT normalization and WordPiece profile in the
// export. Literal special tokens match before normalization. No CLS/SEP is added.
func (m *Model) Tokenize(text string) []int {
	ids := make([]int, 0, 16)
	segStart, search := 0, 0
	for {
		idx := strings.IndexByte(text[search:], '[')
		if idx < 0 {
			break
		}
		i := search + idx
		search = i + 1
		for id, marker := range specials {
			if strings.HasPrefix(text[i:], marker) {
				ids = m.segment(ids, text[segStart:i])
				ids = append(ids, id)
				segStart = i + len(marker)
				search = segStart
				break
			}
		}
	}
	return m.segment(ids, text[segStart:])
}

func (m *Model) segment(ids []int, text string) []int {
	tables := m.tokTablesFor()
	for i := 0; i < len(text); i++ {
		if text[i] < 0x80 {
			continue
		}
		return m.segmentNFD(ids, text, tables)
	}
	return m.segmentASCII(ids, text, tables)
}

func (m *Model) segmentASCII(ids []int, text string, tables *tokTables) []int {
	wb := wordBufPool.Get().(*[]byte)
	word := (*wb)[:0]
	defer putWordBuf(wb, word)
	flush := func() {
		if len(word) > 0 {
			ids = m.piecesBytes(ids, word, tables)
			word = word[:0]
		}
	}
	for i := 0; i < len(text); i++ {
		b := text[i]
		switch {
		case asciiSpace[b]:
			flush()
		case asciiIsC[b]:
			continue
		case asciiPunctClass[b]:
			flush()
			id := int(tables.asciiPunct[b])
			if id < 0 {
				id = 1
			}
			ids = append(ids, id)
		default:
			word = append(word, asciiLower[b])
		}
	}
	flush()
	return ids
}

func (m *Model) segmentNFD(ids []int, text string, tables *tokTables) []int {
	wb := wordBufPool.Get().(*[]byte)
	word := (*wb)[:0]
	defer putWordBuf(wb, word)
	flush := func() {
		if len(word) > 0 {
			ids = m.piecesBytes(ids, word, tables)
			word = word[:0]
		}
	}
	for _, r := range norm.NFD.String(text) {
		switch {
		case unicode.IsSpace(r):
			flush()
		case r == unicode.ReplacementChar || unicode.Is(unicode.C, r) || unicode.Is(unicode.Mn, r):
			continue
		case (r < 128 && r >= 33 && !unicode.IsLetter(r) && !unicode.IsDigit(r)) || unicode.IsPunct(r) || chinese(r):
			flush()
			id := 1
			if r < 128 {
				if v := int(tables.asciiPunct[byte(r)]); v >= 0 {
					id = v
				}
			} else {
				var buf [utf8.UTFMax]byte
				n := utf8.EncodeRune(buf[:], r)
				if v, ok := m.vocab[string(buf[:n])]; ok {
					id = v
				}
			}
			ids = append(ids, id)
		default:
			var buf [utf8.UTFMax]byte
			n := utf8.EncodeRune(buf[:], unicode.ToLower(r))
			word = append(word, buf[:n]...)
		}
	}
	flush()
	return ids
}

func chinese(r rune) bool {
	return 0x4e00 <= r && r <= 0x9fff || 0x3400 <= r && r <= 0x4dbf ||
		0x20000 <= r && r <= 0x2a6df || 0x2a700 <= r && r <= 0x2b73f ||
		0x2b740 <= r && r <= 0x2b81f || 0x2b820 <= r && r <= 0x2ceaf ||
		0xf900 <= r && r <= 0xfaff || 0x2f800 <= r && r <= 0x2fa1f
}

func (m *Model) pieces(ids []int, word string) []int {
	return m.piecesBytes(ids, []byte(word), m.tokTablesFor())
}

func (m *Model) piecesBytes(ids []int, word []byte, tables *tokTables) []int {
	if utf8.RuneCount(word) > 100 {
		return append(ids, 1)
	}
	original := len(ids)
	rest := word
	first := true
	for len(rest) > 0 {
		limit := 0
		if tables != nil {
			if first {
				limit = tables.maxWordBytes
			} else {
				limit = tables.maxSubBytes
			}
		}
		end := len(rest)
		if limit > 0 && limit < end {
			end = limit
			for end > 0 && end < len(rest) && !utf8.RuneStart(rest[end]) {
				end--
			}
		}
		for end > 0 {
			var id int
			var ok bool
			if first {
				id, ok = m.vocab[string(rest[:end])]
			} else if tables != nil {
				id, ok = tables.subvocab[string(rest[:end])]
			} else {
				buf := append([]byte{'#', '#'}, rest[:end]...)
				id, ok = m.vocab[string(buf)]
			}
			if ok {
				ids = append(ids, id)
				rest = rest[end:]
				first = false
				break
			}
			_, n := utf8.DecodeLastRune(rest[:end])
			end -= n
		}
		if end == 0 {
			return append(ids[:original], 1)
		}
	}
	return ids
}
