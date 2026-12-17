package corkscrewdb

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	eosruntime "m31labs.dev/eos/runtime"
)

const defaultFactoryContextMaxBytes = 2048

// FactoryRepoContextOption configures a FactoryRepoContextProvider.
type FactoryRepoContextOption func(*FactoryRepoContextProvider)

// WithFactoryContextTopK limits the number of CorkscrewDB search hits folded
// into <|repo_ctx|> (default 5).
func WithFactoryContextTopK(k int) FactoryRepoContextOption {
	return func(p *FactoryRepoContextProvider) {
		if k > 0 {
			p.topK = k
		}
	}
}

// WithFactoryContextMaxBytes caps the formatted <|repo_ctx|> character budget
// (default 2048).
func WithFactoryContextMaxBytes(maxBytes int) FactoryRepoContextOption {
	return func(p *FactoryRepoContextProvider) {
		if maxBytes > 0 {
			p.maxBytes = maxBytes
		}
	}
}

// WithFactoryContextLanguageFilter narrows CorkscrewDB queries with
// Filter("language", lang) whenever req.Language is set.
func WithFactoryContextLanguageFilter(enabled bool) FactoryRepoContextOption {
	return func(p *FactoryRepoContextProvider) {
		p.filterLanguage = enabled
	}
}

// WithFactoryContextReranker attaches a second-stage Reranker (for example
// *EosCrossEncoderReranker) to FactoryRepoContextProvider. candidateDepth <= 0
// defaults to max(k*4, 20).
func WithFactoryContextReranker(r Reranker, candidateDepth int) FactoryRepoContextOption {
	return func(p *FactoryRepoContextProvider) {
		p.reranker = r
		p.rerankDepth = candidateDepth
	}
}

// FactoryRepoContextProvider adapts an in-process CorkscrewDB Collection to
// eosruntime.RepoContextProvider using hybrid Dense + native code-aware BM25F
// retrieval (falling back to dense Search when AutoBM25 is not enabled), with
// optional cross-encoder reranking.
type FactoryRepoContextProvider struct {
	coll           *Collection
	topK           int
	maxBytes       int
	filterLanguage bool
	reranker       Reranker
	rerankDepth    int
}

// NewFactoryRepoContextProvider constructs an in-process CorkscrewDB
// RepoContextProvider backed by coll.
func NewFactoryRepoContextProvider(coll *Collection, opts ...FactoryRepoContextOption) (*FactoryRepoContextProvider, error) {
	if coll == nil {
		return nil, fmt.Errorf("corkscrewdb: collection is required for FactoryRepoContextProvider")
	}
	p := &FactoryRepoContextProvider{
		coll:     coll,
		topK:     5,
		maxBytes: defaultFactoryContextMaxBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p, nil
}

// RetrieveContext satisfies eosruntime.RepoContextProvider by searching coll
// and formatting compact semantic <|repo_ctx|> snippets.
func (p *FactoryRepoContextProvider) RetrieveContext(ctx context.Context, req eosruntime.RepoContextRequest) (string, error) {
	if p == nil || p.coll == nil {
		return "", nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}

	var parts []string
	if t := strings.TrimSpace(req.Task); t != "" {
		parts = append(parts, t)
	}
	if fp := strings.TrimSpace(req.FilePath); fp != "" {
		parts = append(parts, filepath.Base(fp))
	}
	if tgt := strings.TrimSpace(req.Target); tgt != "" {
		parts = append(parts, truncateRunesPrefix(tgt, 256))
	} else if pref := strings.TrimSpace(req.Prefix); pref != "" {
		parts = append(parts, truncateRunesSuffix(pref, 256))
	}
	queryText := strings.TrimSpace(strings.Join(parts, "\n"))
	if queryText == "" {
		return "", nil
	}

	k := req.TopK
	if k <= 0 || k > p.topK {
		k = p.topK
	}

	var filters []FilterOption
	if p.filterLanguage && strings.TrimSpace(req.Language) != "" {
		filters = append(filters, Filter("language", strings.ToLower(strings.TrimSpace(req.Language))))
	}

	// Resolve the search mode once, then pre-encode the query exactly once.
	// The encoded vector is reused by both the language-filtered search and
	// the unfiltered fallback below (previously each searchOnce call ran the
	// provider's EncodeQuery again). Remote collections keep the text paths
	// (encoding happens server-side); federated AutoBM25 keeps the text path
	// so SearchMulti surfaces its unsupported error without a wasted encode.
	autoBM25 := p.coll.AutoBM25Enabled()
	var dense []float32
	useVector := false
	if p.coll.remote == nil && p.coll.encoder != nil && p.coll.encoder.provider != nil &&
		!(autoBM25 && p.coll.db.shouldFederate()) {
		if err := p.coll.usable(); err != nil {
			return "", err
		}
		encoded, err := p.coll.encoder.EncodeQuery(queryText)
		if err != nil {
			return "", err
		}
		dense = encoded
		useVector = true
	}

	depth := p.rerankDepth
	if depth <= 0 {
		depth = max(k*4, 20)
	}

	var results []SearchResult
	var err error
	searchOnce := func(f []FilterOption) ([]SearchResult, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch {
		case autoBM25:
			return p.coll.SearchMulti(MultiQuery{
				Text:             queryText,
				Dense:            dense,
				Filters:          f,
				Reranker:         p.reranker,
				RerankCandidates: p.rerankDepth,
			}, k)
		case p.reranker != nil && useVector:
			// Vector equivalent of SearchReranked (which re-encodes internally).
			if k <= 0 {
				return nil, nil
			}
			candidates, err := p.coll.SearchVector(dense, max(k, depth), f...)
			if err != nil || len(candidates) == 0 {
				return candidates, err
			}
			reranked, err := p.reranker.Rerank(queryText, candidates)
			if err != nil {
				return nil, err
			}
			return reranked[:min(k, len(reranked))], nil
		case p.reranker != nil:
			return p.coll.SearchReranked(queryText, k, depth, p.reranker, f...)
		case useVector:
			return p.coll.SearchVector(dense, k, f...)
		default:
			return p.coll.Search(queryText, k, f...)
		}
	}
	results, err = searchOnce(filters)
	if err != nil {
		return "", err
	}
	if len(results) == 0 && len(filters) > 0 {
		results, err = searchOnce(nil)
		if err != nil {
			return "", err
		}
	}
	if len(results) == 0 {
		return "", nil
	}

	// Format directly into a pre-sized Builder — no per-hit fmt.Sprintf block
	// allocation. The byte budget semantics (full block, else a >16-byte
	// partial block, else stop) are preserved exactly.
	var b strings.Builder
	if p.maxBytes > 0 {
		hint := p.maxBytes
		if hint > 8192 {
			hint = 8192
		}
		b.Grow(hint)
	}
	var scoreBuf [32]byte
	for _, r := range results {
		snippet := strings.TrimSpace(r.Text)
		if snippet == "" {
			continue
		}
		header := strings.TrimSpace(r.Metadata["file_path"])
		if header == "" {
			header = strings.TrimSpace(r.Metadata["path"])
		}
		if header == "" {
			header = r.ID
		}
		score := strconv.AppendFloat(scoreBuf[:0], float64(r.Score), 'f', 3, 32)
		blockLen := len("// ref: ") + len(header) + len(" (score=") + len(score) + len(")\n") + len(snippet) + len("\n")
		if b.Len()+blockLen <= p.maxBytes {
			b.WriteString("// ref: ")
			b.WriteString(header)
			b.WriteString(" (score=")
			b.Write(score)
			b.WriteString(")\n")
			b.WriteString(snippet)
			b.WriteString("\n")
			continue
		}
		remain := p.maxBytes - b.Len()
		if remain <= 16 {
			break
		}
		writeBounded := func(s string) {
			if remain <= 0 {
				return
			}
			if len(s) <= remain {
				b.WriteString(s)
				remain -= len(s)
				return
			}
			b.WriteString(s[:remain])
			remain = 0
		}
		writeBounded("// ref: ")
		writeBounded(header)
		writeBounded(" (score=")
		if remain > 0 {
			if len(score) <= remain {
				b.Write(score)
				remain -= len(score)
			} else {
				b.Write(score[:remain])
				remain = 0
			}
		}
		writeBounded(")\n")
		writeBounded(snippet)
		writeBounded("\n")
		break
	}
	return strings.TrimSpace(b.String()), nil
}

func (c *Collection) hasAutoBM25() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.autoBM25 && c.bm25 != nil
}

// truncateRunesPrefix returns at most maxRunes runes of s from the start,
// never splitting a UTF-8 sequence.
func truncateRunesPrefix(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

// truncateRunesSuffix returns at most maxRunes runes from the end of s,
// never splitting a UTF-8 sequence.
func truncateRunesSuffix(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		i -= size
		count++
		if count == maxRunes {
			return s[i:]
		}
	}
	return s
}
