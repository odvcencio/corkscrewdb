package omni

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

var specials = [...]string{"[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]"}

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
	start := 0
	for i := 0; i < len(text); i++ {
		if text[i] != '[' {
			continue
		}
		for id, marker := range specials {
			if strings.HasPrefix(text[i:], marker) {
				ids = m.segment(ids, text[start:i])
				ids = append(ids, id)
				start = i + len(marker)
				i = start - 1
				break
			}
		}
	}
	return m.segment(ids, text[start:])
}

func (m *Model) segment(ids []int, text string) []int {
	var word strings.Builder
	flush := func() {
		if word.Len() > 0 {
			ids = m.pieces(ids, word.String())
			word.Reset()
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
			id, ok := m.vocab[string(r)]
			if !ok {
				id = 1
			}
			ids = append(ids, id)
		default:
			word.WriteRune(unicode.ToLower(r))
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
	if utf8.RuneCountInString(word) > 100 {
		return append(ids, 1)
	}
	original := len(ids)
	for len(word) > 0 {
		end := len(word)
		for end > 0 {
			key := word[:end]
			if len(ids) > original {
				key = "##" + key
			}
			if id, ok := m.vocab[key]; ok {
				ids = append(ids, id)
				word = word[end:]
				break
			}
			_, n := utf8.DecodeLastRuneInString(word[:end])
			end -= n
		}
		if end == 0 {
			return append(ids[:original], 1)
		}
	}
	return ids
}
