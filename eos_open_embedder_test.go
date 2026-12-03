package corkscrewdb

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	eosruntime "m31labs.dev/eos/runtime"
	"m31labs.dev/eos/runtime/backend"
)

func buildTestXSTEEosPackage(t *testing.T, modelName string, dim int) string {
	t.Helper()
	vocab := []string{"[PAD]", "[UNK]", "hello", "world", "quick", "fox", "parse", "http", "request", "database", "vector", "search", "long", "sentence", "context"}
	vocabSize := len(vocab)
	weights := make([]float32, vocabSize*dim)
	for v := 0; v < vocabSize; v++ {
		for d := 0; d < dim; d++ {
			weights[v*dim+d] = float32(math.Sin(float64((v+1)*13+(d+1)*7))) * 0.5
		}
	}
	cfg := eosruntime.StaticEmbedderConfig{
		ModelName:   modelName,
		VocabSize:   vocabSize,
		TokenDim:    dim,
		Pooling:     "mean",
		WeightDType: "q8",
	}
	se, err := eosruntime.NewStaticEmbedder(cfg, vocab, backend.NewTensorQ8([]int{vocabSize, dim}, weights), nil, nil)
	if err != nil {
		t.Fatalf("NewStaticEmbedder: %v", err)
	}
	path := filepath.Join(t.TempDir(), modelName+".mll")
	if err := se.WriteFile(path); err != nil {
		t.Fatalf("WriteFile XSTE: %v", err)
	}
	return path
}

func buildTestXPBTEosPackage(t *testing.T, modelName string, hidden int) string {
	t.Helper()
	dir := t.TempDir()
	vocabSize := 32
	layers := 1
	heads := 2
	intermediate := hidden * 2
	maxPos := 32
	cfg := eosruntime.PretrainedBERTConfig{
		Architectures:         []string{"BertModel"},
		ModelType:             "bert",
		VocabSize:             vocabSize,
		HiddenSize:            hidden,
		NumHiddenLayers:       layers,
		NumAttentionHeads:     heads,
		IntermediateSize:      intermediate,
		HiddenAct:             "gelu",
		MaxPositionEmbeddings: maxPos,
		TypeVocabSize:         2,
		LayerNormEps:          1e-12,
		PositionEmbeddingType: "absolute",
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal bert config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), cfgBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	vocabLines := []string{"[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]", "ok", "hello", "world", "quick", "brown", "fox", "short", "context", "sentence"}
	for len(vocabLines) < vocabSize {
		vocabLines = append(vocabLines, "tok_"+hex.EncodeToString([]byte{byte(len(vocabLines))}))
	}
	if err := os.WriteFile(filepath.Join(dir, "vocab.txt"), []byte(strings.Join(vocabLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "1_Pooling"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "1_Pooling", "config.json"), []byte(`{"pooling_mode_cls_token":false,"pooling_mode_mean_tokens":true}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sentence_bert_config.json"), []byte(`{"max_seq_length":32}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	plan, err := eosruntime.PlanPretrainedBERTImport(cfg, modelName)
	if err != nil {
		t.Fatalf("PlanPretrainedBERTImport: %v", err)
	}

	tensors := make(map[string]eosTestTensor)
	for ti, tensor := range plan.Tensors {
		if !tensor.Required {
			continue
		}
		elems := 1
		for _, d := range tensor.Shape {
			elems *= d
		}
		values := make([]float32, elems)
		for i := 0; i < elems; i++ {
			var v float32
			if len(tensor.Shape) == 1 {
				base := float32(0.0)
				if strings.HasSuffix(tensor.Role, "weight") {
					base = 1.0
				}
				v = base + 0.02*float32(math.Sin(float64(i*7+ti*13)))
			} else {
				scale := float32(0.08)
				if strings.Contains(tensor.Role, "embeddings") {
					scale = 0.25
				}
				v = scale * float32(math.Sin(float64(i*17+ti*31)))
			}
			values[i] = v
		}
		tensors[tensor.Name] = eosTestTensor{shape: tensor.Shape, values: values}
	}
	writeEosTestSafetensors(t, dir, tensors)

	dirPlan, err := eosruntime.PlanPretrainedBERTImportFromDir(dir, modelName)
	if err != nil {
		t.Fatalf("PlanPretrainedBERTImportFromDir: %v", err)
	}
	outPath := filepath.Join(t.TempDir(), "mini-3l-q8.mll")
	if _, err := eosruntime.ExportPretrainedBERTPackageFromDirWithOptions(dir, dirPlan, outPath, eosruntime.PretrainedBERTPackageExportOptions{
		WeightDType: "q8",
	}); err != nil {
		t.Fatalf("ExportPretrainedBERTPackageFromDirWithOptions: %v", err)
	}
	return outPath
}

type eosTestTensor struct {
	shape  []int
	values []float32
}

func writeEosTestSafetensors(t *testing.T, dir string, tensors map[string]eosTestTensor) {
	t.Helper()
	type tensorHeader struct {
		DType   string `json:"dtype"`
		Shape   []int  `json:"shape"`
		Offsets [2]int `json:"data_offsets"`
	}
	header := make(map[string]tensorHeader, len(tensors))
	var payload []byte
	for _, name := range slices.Sorted(maps.Keys(tensors)) {
		tensor := tensors[name]
		offset := len(payload)
		for _, value := range tensor.values {
			payload = binary.LittleEndian.AppendUint32(payload, math.Float32bits(value))
		}
		header[name] = tensorHeader{DType: "F32", Shape: tensor.shape, Offsets: [2]int{offset, len(payload)}}
	}
	headerBytes, err := json.Marshal(header)
	require.NoError(t, err)
	data := binary.LittleEndian.AppendUint64(nil, uint64(len(headerBytes)))
	data = append(data, headerBytes...)
	data = append(data, payload...)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "model.safetensors"), data, 0o600))
}

func TestEosDecoderEmbedderProvider(t *testing.T) {
	path := buildTestEosQwen3Package(t)
	const text = "hello"
	const instruction = "Find passages"

	full, err := OpenEosDecoderEmbedderProvider(path, WithEosDecoderQueryInstruction(instruction))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, full.Close()) })
	require.Equal(t, 4, full.Dim())
	fullRoles := full.(roleAwareProvider)
	fullQuery, err := fullRoles.EncodeQuery(text)
	require.NoError(t, err)
	fullDoc, err := fullRoles.EncodeDocument(text)
	require.NoError(t, err)
	require.NotEqual(t, fullQuery, fullDoc)
	formattedDoc, err := fullRoles.EncodeDocument("Instruct: " + instruction + "\nQuery: " + text)
	require.NoError(t, err)
	require.Equal(t, formattedDoc, fullQuery)

	t.Run("open_matryoshka", func(t *testing.T) {
		provider, err := OpenEosDecoderEmbedderProvider(path, WithOutputDim(2), WithEosDecoderQueryInstruction(instruction))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, provider.Close()) })
		checkEosDecoderEmbeddings(t, provider, text, fullQuery, fullDoc)

		fullSpace := full.(interface{ EmbeddingSpaceID() string }).EmbeddingSpaceID()
		require.NotEmpty(t, fullSpace)
		require.NotEqual(t, fullSpace, provider.(interface{ EmbeddingSpaceID() string }).EmbeddingSpaceID())
		require.NotEqual(t, describeEmbeddingProvider(full).ID, describeEmbeddingProvider(provider).ID)
	})

	t.Run("wrap_without_lm_head", func(t *testing.T) {
		pkg, err := eosruntime.LoadPretrainedLMPackage(path)
		require.NoError(t, err)
		pkg.Model.LMHead = nil
		emb, err := eosruntime.NewDecoderEmbedder(pkg.Model, instruction)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, emb.Close()) })
		_, err = NewEosDecoderEmbedderProvider(emb, WithOutputDim(5))
		require.ErrorContains(t, err, "outside [0, 4]")
		provider, err := NewEosDecoderEmbedderProvider(emb, WithOutputDim(2), WithEosProviderID("test-qwen3"))
		require.NoError(t, err)
		require.Equal(t, "test-qwen3", describeEmbeddingProvider(provider).ID)
		checkEosDecoderEmbeddings(t, provider, text, fullQuery, fullDoc)

		require.NoError(t, provider.Close())
		require.NoError(t, provider.Close())
		_, err = provider.Encode(text)
		require.ErrorContains(t, err, "closed")
		_, err = emb.Embed(t.Context(), eosruntime.EmbeddingRoleDocument, text)
		require.ErrorContains(t, err, "closed")
	})
}

func checkEosDecoderEmbeddings(t *testing.T, provider EmbeddingProvider, text string, fullQuery, fullDoc []float32) {
	t.Helper()
	require.Equal(t, 2, provider.Dim())
	roles := provider.(roleAwareProvider)
	query, err := roles.EncodeQuery(text)
	require.NoError(t, err)
	doc, err := roles.EncodeDocument(text)
	require.NoError(t, err)
	for _, pair := range []struct{ full, prefix []float32 }{{fullQuery, query}, {fullDoc, doc}} {
		want := slices.Clone(pair.full[:2])
		normalizeVector(want)
		require.InDeltaSlice(t, want, pair.prefix, 1e-6)
	}
	encoded, err := provider.Encode(text)
	require.NoError(t, err)
	require.Equal(t, query, encoded)
	other, err := roles.EncodeDocument("world")
	require.NoError(t, err)
	require.NotEqual(t, doc, other)
	texts := []string{text, "  ", "world", text}
	docs, err := roles.EncodeDocuments(texts)
	require.NoError(t, err)
	require.Equal(t, [][]float32{doc, {0, 0}, other, doc}, docs)
	batch, err := provider.EncodeBatch(texts)
	require.NoError(t, err)
	require.Equal(t, docs, batch)
}

func buildTestEosQwen3Package(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	vocab := map[string]int{"Ġ": 0, "Ċ": 1}
	for ch := '!'; ch <= '~'; ch++ {
		vocab[string(ch)] = len(vocab)
	}
	tokenizer, err := json.Marshal(map[string]any{
		"model": map[string]any{"type": "BPE", "vocab": vocab, "merges": []string{}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tokenizer.json"), tokenizer, 0o600))

	const hidden = 4
	config, err := json.Marshal(map[string]any{
		"architectures": []string{"Qwen3ForCausalLM"}, "model_type": "qwen3",
		"vocab_size": len(vocab), "hidden_size": hidden, "intermediate_size": hidden,
		"num_hidden_layers": 1, "num_attention_heads": 1, "num_key_value_heads": 1,
		"head_dim": hidden, "max_position_embeddings": 128,
		"rms_norm_eps": 1e-6, "rope_theta": 1000000, "tie_word_embeddings": true,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), config, 0o600))

	ones := eosTestTensor{shape: []int{hidden}, values: []float32{1, 1, 1, 1}}
	zero := eosTestTensor{shape: []int{hidden, hidden}, values: make([]float32, hidden*hidden)}
	identity := eosTestTensor{shape: zero.shape, values: make([]float32, hidden*hidden)}
	for i := range hidden {
		identity.values[i*hidden+i] = 1
	}
	embeddings := make([]float32, len(vocab)*hidden)
	for i := range embeddings {
		embeddings[i] = float32(math.Sin(float64(i*i + i + 1)))
	}
	const layer = "model.layers.0."
	// Zero query and key projections make the last token attend to the
	// preceding instruction tokens uniformly, so query formatting affects it.
	writeEosTestSafetensors(t, dir, map[string]eosTestTensor{
		"model.embed_tokens.weight":               {shape: []int{len(vocab), hidden}, values: embeddings},
		"model.norm.weight":                       ones,
		layer + "input_layernorm.weight":          ones,
		layer + "post_attention_layernorm.weight": ones,
		layer + "self_attn.q_norm.weight":         ones,
		layer + "self_attn.k_norm.weight":         ones,
		layer + "self_attn.q_proj.weight":         zero,
		layer + "self_attn.k_proj.weight":         zero,
		layer + "self_attn.v_proj.weight":         identity,
		layer + "self_attn.o_proj.weight":         identity,
		layer + "mlp.gate_proj.weight":            zero,
		layer + "mlp.up_proj.weight":              zero,
		layer + "mlp.down_proj.weight":            zero,
	})
	path := filepath.Join(t.TempDir(), "qwen3-embedder.mll")
	_, err = eosruntime.ImportPretrainedLMFromDir(eosruntime.PretrainedLMImportOptions{
		SourceDir: dir, OutPath: path, WeightFormat: eosruntime.WeightFormatF32,
	})
	require.NoError(t, err)
	return path
}

func verifyProviderDeterminismGate(t *testing.T, p EmbeddingProvider) {
	t.Helper()
	dp, ok := p.(deterministicProvider)
	if !ok || !dp.Deterministic() {
		t.Fatalf("provider %T Deterministic() = false, want true", p)
	}
	texts := []string{
		"ok",
		"hello world",
		"quick brown fox context sentence hello world short",
	}
	raggedBatch := make([]string, 0, len(texts)*2)
	offsets := make([]int, len(texts))
	for i, txt := range texts {
		offsets[i] = len(raggedBatch)
		raggedBatch = append(raggedBatch, txt)
		if len(txt) < 20 {
			raggedBatch = append(raggedBatch, "quick brown fox context sentence hello world context sentence")
		} else {
			raggedBatch = append(raggedBatch, "short")
		}
	}
	raggedOut, err := p.EncodeBatch(raggedBatch)
	if err != nil {
		t.Fatalf("EncodeBatch(ragged): %v", err)
	}
	for i, txt := range texts {
		singleBatch, err := p.EncodeBatch([]string{txt})
		if err != nil {
			t.Fatalf("EncodeBatch([%q]): %v", txt, err)
		}
		if !float32EqualSlice(singleBatch[0], raggedOut[offsets[i]]) {
			var maxDiff float32
			for j := range singleBatch[0] {
				d := singleBatch[0][j] - raggedOut[offsets[i]][j]
				if d < 0 {
					d = -d
				}
				if d > maxDiff {
					maxDiff = d
				}
			}
			t.Fatalf("determinism gate failure for %q: single-batch != ragged-batch (maxAbsDiff=%g)", txt, maxDiff)
		}
	}
}

func TestOpenEosEmbedderProviderXSTEAndXPBT(t *testing.T) {
	xstePath := buildTestXSTEEosPackage(t, "eos-embed-static-256-q8", 256)
	xpbtPath := buildTestXPBTEosPackage(t, "eos-embed-mini-3l-q8", 32)

	t.Run("XSTE_full_and_matryoshka_and_legacy_isolation", func(t *testing.T) {
		pFull, err := OpenEosEmbedderProvider(xstePath)
		if err != nil {
			t.Fatalf("OpenEosEmbedderProvider(XSTE): %v", err)
		}
		defer pFull.Close()

		// LoadEosProvider auto-detects single-file XSTE.
		pAuto, err := LoadEosProvider(xstePath)
		if err != nil {
			t.Fatalf("LoadEosProvider(XSTE): %v", err)
		}
		defer pAuto.Close()

		if pFull.Dim() != 256 || pAuto.Dim() != 256 {
			t.Fatalf("XSTE dims = %d/%d, want 256", pFull.Dim(), pAuto.Dim())
		}
		idFull := pFull.(providerIdentifier).ProviderID()
		if idFull == defaultEosProviderID {
			t.Fatalf("XSTE provider ID %q collided with legacy defaultEosProviderID", idFull)
		}
		fpFull := pFull.(backendFingerprintProvider).BackendFingerprint()
		spaceID := pFull.(interface{ EmbeddingSpaceID() string }).EmbeddingSpaceID()
		if spaceID == "" || !strings.Contains(fpFull, spaceID) {
			t.Fatalf("BackendFingerprint %q does not contain EmbeddingSpaceID %q", fpFull, spaceID)
		}

		// Matryoshka WithOutputDim(64) produces distinct dim, ProviderID, and BackendFingerprint.
		p64, err := OpenEosEmbedderProvider(xstePath, WithOutputDim(64))
		if err != nil {
			t.Fatalf("OpenEosEmbedderProvider(XSTE, WithOutputDim(64)): %v", err)
		}
		defer p64.Close()
		if p64.Dim() != 64 {
			t.Fatalf("Matryoshka dim = %d, want 64", p64.Dim())
		}
		if p64.(providerIdentifier).ProviderID() == idFull {
			t.Fatalf("Matryoshka ProviderID collided with full-dim ID %q", idFull)
		}
		if p64.(backendFingerprintProvider).BackendFingerprint() == fpFull {
			t.Fatalf("Matryoshka BackendFingerprint did not change from full-dim %q", fpFull)
		}

		// Determinism gate (ragged batch parity).
		verifyProviderDeterminismGate(t, pFull)
		verifyProviderDeterminismGate(t, p64)

		// Safe isolation: a legacy 256d DB must reject opening with the 256d XSTE provider.
		legacyDir := filepath.Join(t.TempDir(), "legacy256.csdb")
		legacyDB, err := Open(legacyDir)
		if err != nil {
			t.Fatalf("open legacy DB: %v", err)
		}
		if err := legacyDB.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(legacyDir, WithProvider(pFull)); err == nil || !strings.Contains(err.Error(), "embedding config mismatch") {
			t.Fatalf("expected embedding config mismatch opening legacy 256d DB with XSTE provider, got: %v", err)
		}

		// Works cleanly in a fresh recompute + auto-BM25 DB.
		freshDir := filepath.Join(t.TempDir(), "xste.csdb")
		db, err := Open(freshDir, WithProvider(pFull))
		if err != nil {
			t.Fatalf("open XSTE DB: %v", err)
		}
		coll := db.Collection("docs", WithBitWidth(2), WithRecomputeRawFromText(), WithRerank(2), WithAutoBM25())
		if coll.err != nil {
			t.Fatalf("recompute collection with XSTE: %v", coll.err)
		}
		if err := coll.PutBatch([]BatchEntry{
			{ID: "d1", Text: "hello world database search"},
			{ID: "d2", Text: "parse http request vector"},
		}); err != nil {
			t.Fatalf("PutBatch XSTE: %v", err)
		}
		hits, err := coll.SearchMulti(MultiQuery{Text: "hello world"}, 2)
		if err != nil || len(hits) == 0 {
			t.Fatalf("SearchMulti XSTE: hits=%+v err=%v", hits, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("XPBT_full_and_matryoshka_and_determinism", func(t *testing.T) {
		pFull, err := OpenEosEmbedderProvider(xpbtPath, WithEosHostOnly())
		if err != nil {
			t.Fatalf("OpenEosEmbedderProvider(XPBT): %v", err)
		}
		defer pFull.Close()

		if pFull.Dim() != 32 {
			t.Fatalf("XPBT dim = %d, want 32", pFull.Dim())
		}
		idFull := pFull.(providerIdentifier).ProviderID()
		if idFull == defaultEosProviderID {
			t.Fatalf("XPBT provider ID %q collided with defaultEosProviderID", idFull)
		}
		fpFull := pFull.(backendFingerprintProvider).BackendFingerprint()
		spaceID := pFull.(interface{ EmbeddingSpaceID() string }).EmbeddingSpaceID()
		if spaceID == "" || !strings.Contains(fpFull, spaceID) {
			t.Fatalf("XPBT BackendFingerprint %q missing EmbeddingSpaceID %q", fpFull, spaceID)
		}

		p16, err := OpenEosEmbedderProvider(xpbtPath, WithEosHostOnly(), WithOutputDim(16))
		if err != nil {
			t.Fatalf("OpenEosEmbedderProvider(XPBT, WithOutputDim(16)): %v", err)
		}
		defer p16.Close()
		if p16.Dim() != 16 {
			t.Fatalf("XPBT Matryoshka dim = %d, want 16", p16.Dim())
		}
		if p16.(backendFingerprintProvider).BackendFingerprint() == fpFull {
			t.Fatalf("XPBT Matryoshka BackendFingerprint did not change")
		}

		verifyProviderDeterminismGate(t, pFull)
		verifyProviderDeterminismGate(t, p16)

		// Also verify LoadEosProvider auto-detects single-file XPBT.
		pAuto, err := LoadEosProvider(xpbtPath)
		if err != nil {
			t.Fatalf("LoadEosProvider(XPBT): %v", err)
		}
		defer pAuto.Close()
		vec, err := pAuto.Encode("hello world")
		if err != nil || len(vec) != 32 {
			t.Fatalf("LoadEosProvider(XPBT) Encode: len=%d err=%v", len(vec), err)
		}
	})

	t.Run("OpenEosPresetHelpers", func(t *testing.T) {
		modelsDir := t.TempDir()
		rawStatic, err := os.ReadFile(xstePath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(modelsDir, "eos-embed-static-256-q8.mll"), rawStatic, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(modelsDir, "eos-embed-omni-static-256-q8.mll"), rawStatic, 0o644); err != nil {
			t.Fatal(err)
		}
		rawMini, err := os.ReadFile(xpbtPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(modelsDir, "eos-embed-mini-3l-q8.mll"), rawMini, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(modelsDir, "eos-embed-omni-mini-3l-q8.mll"), rawMini, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(modelsDir, "eos-embed-omni-base-6l-q8.mll"), rawMini, 0o644); err != nil {
			t.Fatal(err)
		}

		pStatic, err := OpenEosStatic256Provider(modelsDir, WithEosHostOnly())
		if err != nil {
			t.Fatalf("OpenEosStatic256Provider: %v", err)
		}
		defer pStatic.Close()
		if pStatic.Dim() != 256 {
			t.Fatalf("static preset dim=%d, want 256", pStatic.Dim())
		}

		pMini, err := OpenEosMini3LProvider(modelsDir, WithEosHostOnly())
		if err != nil {
			t.Fatalf("OpenEosMini3LProvider: %v", err)
		}
		defer pMini.Close()
		if pMini.Dim() != 32 {
			t.Fatalf("mini preset dim=%d, want 32", pMini.Dim())
		}

		omniPresets := []struct {
			name    string
			open    func(string, ...EosEmbedderOption) (EmbeddingProvider, error)
			wantDim int
			trunc   int
		}{
			{"omni-static-256", OpenEosOmniStatic256Provider, 256, 64},
			{"omni-mini-3l", OpenEosOmniMini3LProvider, 32, 16},
			{"omni-base-6l", OpenEosOmniBase6LProvider, 32, 16},
		}
		for _, tc := range omniPresets {
			p, err := tc.open(modelsDir, WithEosHostOnly())
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if p.Dim() != tc.wantDim {
				_ = p.Close()
				t.Fatalf("%s dim=%d, want %d", tc.name, p.Dim(), tc.wantDim)
			}
			_ = p.Close()

			pTrunc, err := tc.open(modelsDir, WithEosHostOnly(), WithOutputDim(tc.trunc))
			if err != nil {
				t.Fatalf("%s WithOutputDim(%d): %v", tc.name, tc.trunc, err)
			}
			if pTrunc.Dim() != tc.trunc {
				_ = pTrunc.Close()
				t.Fatalf("%s truncated dim=%d, want %d", tc.name, pTrunc.Dim(), tc.trunc)
			}
			_ = pTrunc.Close()
		}
	})
}

type roleRecordingProvider struct {
	dim    int
	events []string
}

func (r *roleRecordingProvider) Dim() int     { return r.dim }
func (r *roleRecordingProvider) Close() error { return nil }
func (r *roleRecordingProvider) Deterministic() bool {
	return true
}
func (r *roleRecordingProvider) vec(val float32) []float32 {
	out := make([]float32, r.dim)
	out[0] = val
	return out
}
func (r *roleRecordingProvider) Encode(text string) ([]float32, error) {
	r.events = append(r.events, "legacy-encode:"+text)
	return r.vec(0.25), nil
}
func (r *roleRecordingProvider) EncodeBatch(texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		r.events = append(r.events, "legacy-batch:"+text)
		out[i] = r.vec(0.25)
	}
	return out, nil
}
func (r *roleRecordingProvider) EncodeQuery(text string) ([]float32, error) {
	r.events = append(r.events, "query:"+text)
	return r.vec(1.0), nil
}
func (r *roleRecordingProvider) EncodeDocument(text string) ([]float32, error) {
	r.events = append(r.events, "doc:"+text)
	return r.vec(1.0), nil
}
func (r *roleRecordingProvider) EncodeDocuments(texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		r.events = append(r.events, "docs:"+text)
		out[i] = r.vec(1.0)
	}
	return out, nil
}

func TestRoleAwareDispatchAndXPBTBatchDeterminism(t *testing.T) {
	rec := &roleRecordingProvider{dim: 8}
	db, err := Open(filepath.Join(t.TempDir(), "roles.csdb"), WithProvider(rec))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	coll := db.Collection("docs", WithBitWidth(2))
	if err := coll.Put("single", Entry{Text: "alpha"}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := coll.PutBatch([]BatchEntry{{ID: "batched", Text: "beta"}}); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}
	if _, err := coll.Search("gamma", 2); err != nil {
		t.Fatalf("Search: %v", err)
	}
	if _, err := coll.SearchMulti(MultiQuery{Text: "delta"}, 2); err != nil {
		t.Fatalf("SearchMulti: %v", err)
	}

	want := []string{"doc:alpha", "docs:beta", "query:gamma", "query:delta"}
	if len(rec.events) != len(want) {
		t.Fatalf("events = %v, want %v", rec.events, want)
	}
	for i := range want {
		if rec.events[i] != want[i] {
			t.Fatalf("event[%d] = %q, want %q (all=%v)", i, rec.events[i], want[i], rec.events)
		}
	}

	xpbtPath := buildTestXPBTEosPackage(t, "eos-embed-omni-mini-3l-q8", 32)
	pDet, err := OpenEosEmbedderProvider(xpbtPath, WithEosHostOnly())
	if err != nil {
		t.Fatalf("OpenEosEmbedderProvider default batch: %v", err)
	}
	defer pDet.Close()
	if !pDet.(deterministicProvider).Deterministic() {
		t.Fatalf("XPBT default batch-1 provider must report Deterministic() == true")
	}

	pBatched, err := OpenEosEmbedderProvider(xpbtPath, WithEosHostOnly(), WithEosBatchSize(16))
	if err != nil {
		t.Fatalf("OpenEosEmbedderProvider batch=16: %v", err)
	}
	defer pBatched.Close()
	if pBatched.(deterministicProvider).Deterministic() {
		t.Fatalf("XPBT WithEosBatchSize(16) provider must report Deterministic() == false")
	}
}

func TestPeerClientBackendFingerprintMatchAndMismatch(t *testing.T) {
	_, matchAddr := startRemoteTestServer(t, WithProvider(&fingerprintMockProvider{&mockProvider{dim: 16}, "eos-open-embedder:cpu:space-1"}))
	_, mismatchAddr := startRemoteTestServer(t, WithProvider(&fingerprintMockProvider{&mockProvider{dim: 16}, "eos-open-embedder:cpu:space-2"}))

	localDB, err := Open(filepath.Join(t.TempDir(), "local.csdb"),
		WithProvider(&fingerprintMockProvider{&mockProvider{dim: 16}, "eos-open-embedder:cpu:space-1"}))
	if err != nil {
		t.Fatal(err)
	}
	defer localDB.Close()

	if _, err := localDB.peerClient(matchAddr); err != nil {
		t.Fatalf("peerClient matching fingerprint failed: %v", err)
	}
	if _, err := localDB.peerClient(mismatchAddr); err == nil || !strings.Contains(err.Error(), "peer embedding config mismatch") {
		t.Fatalf("peerClient mismatching fingerprint err = %v, want peer embedding config mismatch", err)
	}
}
