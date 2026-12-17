package corkscrewdb

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	eosruntime "m31labs.dev/eos/runtime"
)

// EosCrossEncoderReranker reranks candidate texts with a local BERT classifier.
// It is safe for concurrent use.
type EosCrossEncoderReranker struct {
	mu                sync.RWMutex
	model             *eosruntime.PretrainedBERTReranker
	probabilityScores bool
}

var _ Reranker = (*EosCrossEncoderReranker)(nil)

// EosCrossEncoderRerankerOption configures scores returned by the adapter.
type EosCrossEncoderRerankerOption func(*eosCrossEncoderRerankerConfig)

type eosCrossEncoderRerankerConfig struct {
	probabilityScores bool
}

// WithEosRerankerProbabilityScores reports positive-class probabilities in
// SearchResult.Score. Ranking still uses the classifier's raw scores.
func WithEosRerankerProbabilityScores() EosCrossEncoderRerankerOption {
	return func(cfg *eosCrossEncoderRerankerConfig) {
		cfg.probabilityScores = true
	}
}

// OpenEosCrossEncoderReranker opens a self-contained Eos BERT reranker .mll file.
func OpenEosCrossEncoderReranker(path string, opts ...EosCrossEncoderRerankerOption) (*EosCrossEncoderReranker, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder artifact path is required")
	}
	model, err := eosruntime.LoadPretrainedBERTRerankerPackage(path)
	if err != nil {
		return nil, fmt.Errorf("corkscrewdb: open Eos cross-encoder: %w", err)
	}
	return NewEosCrossEncoderReranker(model, opts...), nil
}

// NewEosCrossEncoderReranker wraps a loaded Eos BERT reranker. Result scores are
// raw classifier logits by default, or the logit difference for two labels.
func NewEosCrossEncoderReranker(model *eosruntime.PretrainedBERTReranker, opts ...EosCrossEncoderRerankerOption) *EosCrossEncoderReranker {
	var cfg eosCrossEncoderRerankerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &EosCrossEncoderReranker{model: model, probabilityScores: cfg.probabilityScores}
}

// Rerank scores each query and candidate text pair. Equal model scores keep
// the order of the input candidates.
func (r *EosCrossEncoderReranker) Rerank(query string, candidates []SearchResult) ([]SearchResult, error) {
	if r == nil {
		return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder is not loaded")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.model == nil {
		return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder is not loaded")
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	// Deduplicate identical candidate texts (in first-occurrence order)
	// before scoring: BERT cross-encoding is by far the expensive part, and
	// byte-identical texts under the same query necessarily score
	// identically. Candidates are deliberately NOT scored in parallel
	// across texts: the Eos BERT layers already parallelize internally.
	uniqueTexts := make([]string, 0, len(candidates))
	uniqueOf := make([]int, len(candidates))
	representative := make([]int, 0, len(candidates))
	indexByText := make(map[string]int, len(candidates))
	hasDuplicates := false
	for i, candidate := range candidates {
		if ui, ok := indexByText[candidate.Text]; ok {
			uniqueOf[i] = ui
			hasDuplicates = true
			continue
		}
		ui := len(uniqueTexts)
		indexByText[candidate.Text] = ui
		uniqueOf[i] = ui
		representative = append(representative, i)
		uniqueTexts = append(uniqueTexts, candidate.Text)
	}
	ranking, err := r.model.Rerank(query, uniqueTexts)
	if err != nil {
		return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder rerank: %w", err)
	}
	if !hasDuplicates {
		// Unique texts are in candidate order, so ranking indices map
		// directly back to candidates, exactly as before deduplication.
		results := make([]SearchResult, len(ranking))
		for i, rank := range ranking {
			score := rank.Score
			if r.probabilityScores {
				score = rank.Probability
			}
			if math.Abs(score) > math.MaxFloat32 {
				return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder score for candidate %d exceeds float32 range", rank.Index)
			}
			results[i] = candidates[rank.Index]
			results[i].Score = float32(score)
		}
		return results, nil
	}
	// Duplicate path: collect the deduplicated scores, then expand back to
	// every candidate, ordering by score descending with the original
	// candidate index as the tie-breaker. That reproduces the model's
	// stable tie-breaking exactly: equal scores (including every copy of a
	// duplicated text) keep their input order, even when copies of one
	// text are interleaved with other equally-scored candidates.
	// Ranking always uses the raw classifier scores (even when probability
	// scores are reported, per WithEosRerankerProbabilityScores); distinct
	// raw scores can saturate to the same probability, so ordering by the
	// display score could reorder candidates the model ranked apart.
	scores := make([]float64, len(uniqueTexts))
	rawScores := make([]float64, len(uniqueTexts))
	for _, rank := range ranking {
		score := rank.Score
		if r.probabilityScores {
			score = rank.Probability
		}
		if math.Abs(score) > math.MaxFloat32 {
			return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder score for candidate %d exceeds float32 range", representative[rank.Index])
		}
		scores[rank.Index] = score
		rawScores[rank.Index] = rank.Score
	}
	order := make([]int, len(candidates))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		ia, ib := order[a], order[b]
		sa, sb := rawScores[uniqueOf[ia]], rawScores[uniqueOf[ib]]
		if sa != sb {
			return sa > sb
		}
		return ia < ib
	})
	results := make([]SearchResult, len(order))
	for i, idx := range order {
		results[i] = candidates[idx]
		results[i].Score = float32(scores[uniqueOf[idx]])
	}
	return results, nil
}

// Close releases resources held by the cross-encoder reranker. It is safe for
// nil receivers and repeated calls.
func (r *EosCrossEncoderReranker) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.model = nil
	r.mu.Unlock()
	return nil
}
