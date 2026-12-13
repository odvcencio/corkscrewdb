package corkscrewdb

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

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
		if len(tgt) > 256 {
			tgt = tgt[:256]
		}
		parts = append(parts, tgt)
	} else if pref := strings.TrimSpace(req.Prefix); pref != "" {
		if len(pref) > 256 {
			pref = pref[len(pref)-256:]
		}
		parts = append(parts, pref)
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

	var results []SearchResult
	var err error
	searchOnce := func(f []FilterOption) ([]SearchResult, error) {
		if p.coll.hasAutoBM25() {
			return p.coll.SearchMulti(MultiQuery{
				Text:             queryText,
				Filters:          f,
				Reranker:         p.reranker,
				RerankCandidates: p.rerankDepth,
			}, k)
		}
		if p.reranker != nil {
			depth := p.rerankDepth
			if depth <= 0 {
				depth = max(k*4, 20)
			}
			return p.coll.SearchReranked(queryText, k, depth, p.reranker, f...)
		}
		return p.coll.Search(queryText, k, f...)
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

	var b strings.Builder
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
		block := fmt.Sprintf("// ref: %s (score=%.3f)\n%s\n", header, r.Score, snippet)
		if b.Len()+len(block) > p.maxBytes {
			remain := p.maxBytes - b.Len()
			if remain > 16 {
				b.WriteString(block[:remain])
			}
			break
		}
		b.WriteString(block)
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
