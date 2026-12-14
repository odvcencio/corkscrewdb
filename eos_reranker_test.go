package corkscrewdb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	eosruntime "m31labs.dev/eos/runtime"
)

func TestEosCrossEncoderRerankerSearch(t *testing.T) {
	path := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(path)
	require.NoError(t, err)

	provider := &roleRecordingProvider{dim: 8}
	db, err := Open(filepath.Join(t.TempDir(), "rerank.csdb"), WithProvider(provider))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	coll := db.Collection("docs", WithBitWidth(4), WithQuantizerSeed(42))
	for i, doc := range []struct {
		id, text, group string
	}{
		{"excluded", "good", "other"},
		{"poor", "poor", "fixture"},
		{"fair", "fair", "fixture"},
		{"good-a", "good", "fixture"},
		{"good-b", "good", "fixture"},
	} {
		require.NoError(t, coll.PutVector(doc.id, provider.vec(float32(5-i)),
			WithText(doc.text), WithMetadata(map[string]string{"group": doc.group})))
	}

	const query = "hello"
	filter := Filter("group", "fixture")
	baseline, err := coll.Search(query, 4, filter)
	require.NoError(t, err)
	require.Len(t, baseline, 4)
	require.Equal(t, "poor", baseline[0].ID)
	require.Equal(t, "fair", baseline[1].ID)
	require.Equal(t, "good-a", baseline[2].ID)
	require.Equal(t, "good-b", baseline[3].ID)

	ranked, err := coll.SearchReranked(query, 2, 4, reranker, filter)
	require.NoError(t, err)
	require.Len(t, ranked, 2)
	require.Equal(t, "good-a", ranked[0].ID)
	require.Equal(t, "good-b", ranked[1].ID)
	require.Equal(t, ranked[0].Score, ranked[1].Score)
	for i, result := range ranked {
		want := baseline[i+2]
		require.NotEqual(t, want.Score, result.Score)
		want.Score = result.Score
		require.Equal(t, want, result)
	}
	repeated, err := coll.SearchReranked(query, 2, 4, reranker, filter)
	require.NoError(t, err)
	require.Equal(t, ranked, repeated)
	t.Logf("dense ranking: %s, %s, %s, %s; cross-encoder top 2: %s, %s (score %g)",
		baseline[0].ID, baseline[1].ID, baseline[2].ID, baseline[3].ID,
		ranked[0].ID, ranked[1].ID, ranked[0].Score)

	model, err := eosruntime.LoadPretrainedBERTRerankerPackage(path)
	require.NoError(t, err)
	wrapped := NewEosCrossEncoderReranker(model, WithEosRerankerProbabilityScores())
	probabilities, err := wrapped.Rerank(query, baseline)
	require.NoError(t, err)
	require.Equal(t, ranked[0].ID, probabilities[0].ID)
	_, expectedProbability, err := model.ScoreWithProbability(query, ranked[0].Text)
	require.NoError(t, err)
	require.Equal(t, float32(expectedProbability), probabilities[0].Score)
	otherQuery, err := reranker.Rerank("poor", baseline[2:3])
	require.NoError(t, err)
	require.NotEqual(t, ranked[0].Score, otherQuery[0].Score)
}

func buildTestEosCrossEncoderPackage(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	const vocab = "[PAD]\n[UNK]\n[CLS]\n[SEP]\n[MASK]\nhello\npoor\nfair\ngood\n"
	const config = `{
		"architectures":["BertForSequenceClassification"], "model_type":"bert",
		"vocab_size":9, "hidden_size":3, "num_hidden_layers":1, "num_attention_heads":1,
		"intermediate_size":3, "max_position_embeddings":8, "type_vocab_size":2,
		"layer_norm_eps":0.00001, "hidden_act":"gelu", "num_labels":2
	}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "vocab.txt"), []byte(vocab), 0o600))

	var cfg eosruntime.PretrainedBERTConfig
	require.NoError(t, json.Unmarshal([]byte(config), &cfg))
	cfg.Architectures = []string{"BertModel"}
	plan, err := eosruntime.PlanPretrainedBERTImport(cfg, "")
	require.NoError(t, err)

	// Uniform attention lets the two input texts affect the CLS representation.
	// The classifier weights give "good" a higher score than "poor" or "fair".
	tensors := make(map[string]eosTestTensor)
	for _, tensor := range plan.Tensors {
		if !tensor.Required {
			continue
		}
		count := 1
		for _, dim := range tensor.Shape {
			count *= dim
		}
		values := make([]float32, count)
		switch tensor.Role {
		case "token_embeddings":
			copy(values[2*3:], []float32{1, 0, -1}) // CLS
			copy(values[5*3:], []float32{0, 1, -1, -2, 0, 1, 0, 2, -1, 2, -1, 0})
		case "position_embeddings":
			values[1] = 0.25
		case "token_type_embeddings":
			copy(values[3:], []float32{0.5, 0, -0.5})
		case "encoder_layer_0_attention_value_weight", "encoder_layer_0_attention_output_weight":
			copy(values, []float32{1, 0, 0, 0, 1, 0, 0, 0, 1})
		case "embedding_layernorm_weight", "encoder_layer_0_attention_layernorm_weight", "encoder_layer_0_output_layernorm_weight":
			copy(values, []float32{1, 1, 1})
		}
		tensors["bert."+tensor.Name] = eosTestTensor{shape: tensor.Shape, values: values}
	}
	tensors["classifier.weight"] = eosTestTensor{shape: []int{2, 3}, values: []float32{-0.7, 0.25, 0.4, 0.9, -0.3, 0.1}}
	tensors["classifier.bias"] = eosTestTensor{shape: []int{2}, values: []float32{-0.15, 0.2}}
	writeEosTestSafetensors(t, dir, tensors)
	path := filepath.Join(t.TempDir(), "cross-encoder.mll")
	require.NoError(t, eosruntime.ExportPretrainedBERTRerankerPackageFromDir(dir, path, "f32"))
	return path
}

// TestEosRerankerDeduplicatesCandidatesPreservingOrder exercises the
// duplicate-text path: identical texts are scored once, then expanded back
// with the original candidate order preserved among equal scores.
func TestEosRerankerDeduplicatesCandidatesPreservingOrder(t *testing.T) {
	path := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reranker.Close()) })

	candidates := []SearchResult{
		{ID: "poor-1", Text: "poor"},
		{ID: "good-1", Text: "good"},
		{ID: "poor-2", Text: "poor"},
		{ID: "fair-1", Text: "fair"},
		{ID: "good-2", Text: "good"},
	}
	ranked, err := reranker.Rerank("hello", candidates)
	require.NoError(t, err)
	require.Len(t, ranked, len(candidates))

	ids := make([]string, len(ranked))
	for i, result := range ranked {
		ids[i] = result.ID
		// Scores are non-increasing in ranked order.
		if i > 0 {
			require.LessOrEqual(t, ranked[i].Score, ranked[i-1].Score)
		}
	}
	// The fixture scores "good" highest; its copies keep input order.
	require.Equal(t, "good-1", ids[0])
	require.Equal(t, "good-2", ids[1])
	require.Equal(t, ranked[0].Score, ranked[1].Score)
	// The remaining three are the two "poor" copies (input order, equal
	// scores) and "fair", in score order.
	tail := ids[2:]
	require.ElementsMatch(t, []string{"poor-1", "poor-2", "fair-1"}, tail)
	poor1 := indexOfID(tail, "poor-1")
	poor2 := indexOfID(tail, "poor-2")
	require.Less(t, poor1, poor2)
	require.Equal(t, ranked[2+poor1].Score, ranked[2+poor2].Score)

	// Probability-score mode must keep the raw-score ranking order.
	model, err := eosruntime.LoadPretrainedBERTRerankerPackage(path)
	require.NoError(t, err)
	wrapped := NewEosCrossEncoderReranker(model, WithEosRerankerProbabilityScores())
	probabilities, err := wrapped.Rerank("hello", candidates)
	require.NoError(t, err)
	require.Len(t, probabilities, len(candidates))
	for i := range ranked {
		require.Equal(t, ranked[i].ID, probabilities[i].ID)
		require.GreaterOrEqual(t, probabilities[i].Score, float32(0))
		require.LessOrEqual(t, probabilities[i].Score, float32(1))
	}
	require.Equal(t, probabilities[0].Score, probabilities[1].Score)
}

func indexOfID(ids []string, id string) int {
	for i, candidate := range ids {
		if candidate == id {
			return i
		}
	}
	return -1
}
