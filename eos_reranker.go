package corkscrewdb

import (
	"fmt"
	"math"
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
	texts := make([]string, len(candidates))
	for i, candidate := range candidates {
		texts[i] = candidate.Text
	}
	ranking, err := r.model.Rerank(query, texts)
	if err != nil {
		return nil, fmt.Errorf("corkscrewdb: Eos cross-encoder rerank: %w", err)
	}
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
