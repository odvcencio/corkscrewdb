package corkscrewdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	eosruntime "m31labs.dev/eos/runtime"
)

func TestMatryoshkaIncrementalPersistAndLowRAM(t *testing.T) {
	for _, dim := range []int{128, 256, 384, 512, 768, 1024, 1536, 2048} {
		spec, ok := DefaultMatryoshkaSpec(dim)
		require.True(t, ok, "expected DefaultMatryoshkaSpec(%d)", dim)
		require.NotEmpty(t, spec.BandDims)
		require.Equal(t, dim, spec.Dim())
	}
	_, ok := DefaultMatryoshkaSpec(123)
	require.False(t, ok)

	xstePath := buildTestXSTEEosPackage(t, "eos-embed-static-256-q8", 256)
	provider, err := OpenEosEmbedderProvider(xstePath)
	require.NoError(t, err)
	defer provider.Close()

	dbDir := filepath.Join(t.TempDir(), "matryoshka.csdb")
	db, err := Open(dbDir, WithProvider(provider))
	require.NoError(t, err)

	coll := db.Collection("docs", WithBitWidth(4), WithQuantizerSeed(42), WithAutoMatryoshka(4))
	for i := range 90 {
		text := fmt.Sprintf("context sentence vector number %d", i)
		if i == 17 {
			text = "hello world vector search parse http request database"
		}
		if i == 88 {
			text = "hello world quick fox context sentence"
		}
		require.NoError(t, coll.Put(fmt.Sprintf("doc-%03d", i), Entry{Text: text}))
	}

	// Update a document and delete >64 documents to exercise incremental
	// updates, tombstones, and corpus compaction.
	require.NoError(t, coll.Put("doc-017", Entry{Text: "hello world parse http request vector database search"}))
	for i := 20; i < 86; i++ {
		require.NoError(t, coll.Delete(fmt.Sprintf("doc-%03d", i)))
	}

	snapClock := coll.At(^uint64(0))
	res64, err := coll.SearchPrefix("hello world parse http request", 64, 5)
	require.NoError(t, err)
	require.NotEmpty(t, res64)
	require.Equal(t, "doc-017", res64[0].ID)

	res128, err := coll.SearchPrefix("hello world parse http request", 128, 5)
	require.NoError(t, err)
	require.NotEmpty(t, res128)
	require.Equal(t, "doc-017", res128[0].ID)

	view64, err := snapClock.SearchPrefix("hello world parse http request", 64, 5)
	require.NoError(t, err)
	require.NotEmpty(t, view64)
	require.Equal(t, "doc-017", view64[0].ID)

	require.NoError(t, db.Close())

	// Reopen WITHOUT re-passing WithAutoMatryoshka and confirm prefix search
	// still works cleanly from persisted metadata/codes.
	provider2, err := OpenEosEmbedderProvider(xstePath)
	require.NoError(t, err)
	defer provider2.Close()

	db2, err := Open(dbDir, WithProvider(provider2))
	require.NoError(t, err)
	defer db2.Close()

	coll2 := db2.Collection("docs")
	reopen64, err := coll2.SearchPrefix("hello world parse http request", 64, 5)
	require.NoError(t, err)
	require.NotEmpty(t, reopen64)
	require.Equal(t, "doc-017", reopen64[0].ID)

	reopen128, err := coll2.SearchPrefix("hello world parse http request", 128, 5)
	require.NoError(t, err)
	require.NotEmpty(t, reopen128)
	require.Equal(t, "doc-017", reopen128[0].ID)

	// ReQuantize requires WithRecomputeRawFromText; verify Matryoshka funnel
	// rebuilds and continues serving prefix search after ReQuantize.
	recomputeColl := db2.Collection("docs-recompute", WithBitWidth(4), WithQuantizerSeed(42), WithRecomputeRawFromText(), WithAutoMatryoshka(4))
	for i := range 20 {
		text := fmt.Sprintf("background item number %d", i)
		if i == 7 {
			text = "hello world parse http request vector database search"
		}
		require.NoError(t, recomputeColl.Put(fmt.Sprintf("rc-%02d", i), Entry{Text: text}))
	}
	require.NoError(t, recomputeColl.ReQuantize(4, 99, WithAllowReQuantizeDrift()))
	afterRequant, err := recomputeColl.SearchPrefix("hello world parse http request", 64, 5)
	require.NoError(t, err)
	require.NotEmpty(t, afterRequant)
	require.Equal(t, "rc-07", afterRequant[0].ID)
}

func TestWeightedFusionThreeChannelsAndColdRawRerank(t *testing.T) {
	t.Run("three_channel_vs_two_channel_compat", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "fusion.csdb"))
		require.NoError(t, err)
		defer db.Close()

		coll := db.Collection("hybrid", WithSparse(), WithAutoBM25())
		require.NoError(t, coll.Put("dense-hit", Entry{
			Text: "general storage note",
		}))
		// Overwrite dense vector cleanly so query aligns with dense-hit.
		dim := coll.dim
		denseVec := make([]float32, dim)
		denseVec[0] = 1
		require.NoError(t, coll.PutVector("dense-hit", denseVec, WithText("general storage note")))

		otherVec := make([]float32, dim)
		otherVec[1] = 1
		require.NoError(t, coll.Put("sparse-hit", Entry{
			Vector: otherVec,
			Text:   "another note",
			Sparse: &SparseVector{Indices: []uint32{7}, Values: []float32{8.0}},
		}))
		require.NoError(t, coll.Put("bm25-hit", Entry{
			Vector: otherVec,
			Text:   "ParseWidgetTimeout retry handler",
		}))

		// Heavy BM25 weight -> bm25-hit wins.
		resBM25, err := coll.SearchMulti(MultiQuery{
			Text:   "ParseWidgetTimeout",
			Dense:  denseVec,
			Sparse: &SparseVector{Indices: []uint32{7}, Values: []float32{8.0}},
			Fusion: WeightedFusion{Dense: 0.1, Sparse: 0.1, BM25: 5.0},
		}, 3)
		require.NoError(t, err)
		require.NotEmpty(t, resBM25)
		require.Equal(t, "bm25-hit", resBM25[0].ID)

		// Heavy Sparse weight -> sparse-hit wins.
		resSparse, err := coll.SearchMulti(MultiQuery{
			Text:   "ParseWidgetTimeout",
			Dense:  denseVec,
			Sparse: &SparseVector{Indices: []uint32{7}, Values: []float32{8.0}},
			Fusion: WeightedFusion{Dense: 0.1, Sparse: 5.0, BM25: 0.1},
		}, 3)
		require.NoError(t, err)
		require.NotEmpty(t, resSparse)
		require.Equal(t, "sparse-hit", resSparse[0].ID)

		// 2-channel compatibility (dense + bm25 collection without sparse query, BM25 weight == 0 uses Sparse).
		coll2 := db.Collection("dense-bm25-only", WithAutoBM25())
		require.NoError(t, coll2.PutVector("dense-only", denseVec, WithText("unrelated text")))
		require.NoError(t, coll2.PutVector("lexical-only", otherVec, WithText("ParseWidgetTimeout")))
		resCompat, err := coll2.SearchMulti(MultiQuery{
			Text:   "ParseWidgetTimeout",
			Dense:  denseVec,
			Fusion: WeightedFusion{Dense: 0.1, Sparse: 5.0},
		}, 2)
		require.NoError(t, err)
		require.NotEmpty(t, resCompat)
		require.Equal(t, "lexical-only", resCompat[0].ID)
	})

	t.Run("coldRaw_exact_rerank_in_SearchMulti", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "coldraw.csdb"))
		require.NoError(t, err)
		defer db.Close()

		coll := db.Collection("exact", WithBitWidth(2), WithQuantizerSeed(7), WithRerank(6))
		dim := db.provider.Dim()
		query := make([]float32, dim)
		query[0] = 1

		best := make([]float32, dim)
		best[0] = 1.0
		best[1] = 0.01

		near := make([]float32, dim)
		near[0] = 0.85
		near[1] = 0.52

		far := make([]float32, dim)
		far[2] = 1.0

		require.NoError(t, coll.PutVector("near", near, WithText("near doc")))
		require.NoError(t, coll.PutVector("best", best, WithText("best doc")))
		require.NoError(t, coll.PutVector("far", far, WithText("far doc")))

		res, err := coll.SearchMulti(MultiQuery{
			Dense: query,
		}, 2)
		require.NoError(t, err)
		require.Len(t, res, 2)
		require.Equal(t, "best", res[0].ID)
		require.InDelta(t, float32(1.0/61.0), res[0].Score, 1e-5)

		exactRes, err := coll.SearchVector(query, 2)
		require.NoError(t, err)
		require.Len(t, exactRes, 2)
		require.Equal(t, "best", exactRes[0].ID)
		require.InDelta(t, float32(1.0), exactRes[0].Score, 0.02)
	})
}

func TestHybridCrossEncoderRerankAndFactoryContext(t *testing.T) {
	rerankerPath := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(rerankerPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, reranker.Close()) }()

	provider := &roleRecordingProvider{dim: 8}
	db, err := Open(filepath.Join(t.TempDir(), "rerank-multi.csdb"), WithProvider(provider))
	require.NoError(t, err)
	defer db.Close()

	coll := db.Collection("repo", WithBitWidth(4), WithQuantizerSeed(42), WithAutoBM25())
	require.NoError(t, coll.PutVector("poor", provider.vec(5),
		WithText("poor"),
		WithMetadata(map[string]string{"path": "pkg/poor.go", "language": "go", "entity_name": "PoorFunc"})))
	require.NoError(t, coll.PutVector("fair", provider.vec(4),
		WithText("fair"),
		WithMetadata(map[string]string{"path": "pkg/fair.go", "language": "go", "entity_name": "FairFunc"})))
	require.NoError(t, coll.PutVector("good", provider.vec(1),
		WithText("good"),
		WithMetadata(map[string]string{"path": "pkg/good.go", "language": "go", "entity_name": "GoodFunc"})))

	// SearchMulti with inline Reranker
	mqRes, err := coll.SearchMulti(MultiQuery{
		Text:             "hello",
		Dense:            provider.vec(5),
		Reranker:         reranker,
		RerankCandidates: 3,
	}, 2)
	require.NoError(t, err)
	require.Len(t, mqRes, 2)
	require.Equal(t, "good", mqRes[0].ID)

	// Explicit SearchMultiReranked
	explRes, err := coll.SearchMultiReranked(MultiQuery{
		Text:  "hello",
		Dense: provider.vec(5),
	}, 2, 3, reranker)
	require.NoError(t, err)
	require.Equal(t, "good", explRes[0].ID)

	// CollectionView.SearchReranked
	viewRes, err := coll.At(^uint64(0)).SearchReranked("hello", 2, 3, reranker)
	require.NoError(t, err)
	require.Len(t, viewRes, 2)
	require.Equal(t, "good", viewRes[0].ID)

	// FactoryRepoContextProvider with cross-encoder reranker
	ctxProvider, err := NewFactoryRepoContextProvider(
		coll,
		WithFactoryContextTopK(1),
		WithFactoryContextLanguageFilter(true),
		WithFactoryContextReranker(reranker, 3),
	)
	require.NoError(t, err)
	formatted, err := ctxProvider.RetrieveContext(t.Context(), eosruntime.RepoContextRequest{
		Task:     "hello",
		Language: "go",
	})
	require.NoError(t, err)
	require.Contains(t, formatted, "pkg/good.go")
	require.NotContains(t, formatted, "pkg/poor.go")
}

func TestOpenEosCatalogProviderAndDecoderFingerprint(t *testing.T) {
	cat := EosCatalog()
	require.NotEmpty(t, cat)

	modelsDir := t.TempDir()
	staticSrc := buildTestXSTEEosPackage(t, "eos-embed-static-256-q8", 256)
	staticDst := filepath.Join(modelsDir, "eos-embed-static-256-q8.mll")
	data, err := os.ReadFile(staticSrc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(staticDst, data, 0o600))

	pCat, err := OpenEosCatalogProvider("eos-embed-static-256-q8", modelsDir, WithOutputDim(64))
	require.NoError(t, err)
	defer pCat.Close()
	require.Equal(t, 64, pCat.Dim())

	omniSrc := buildTestXPBTEosPackage(t, "eos-embed-omni-mini-3l-q8", 128)
	omniDst := filepath.Join(modelsDir, "eos-embed-omni-mini-3l-q8.mll")
	omniData, err := os.ReadFile(omniSrc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(omniDst, omniData, 0o600))

	pBest, err := OpenBestAvailableEosOmniProvider(modelsDir)
	require.NoError(t, err)
	defer pBest.Close()
	require.Equal(t, 128, pBest.Dim())
	require.Contains(t, pBest.(providerIdentifier).ProviderID(), "eos-embed-omni-mini-3l-q8")

	// Missing directory error must be explicit, not a hash fallback.
	_, err = OpenBestAvailableEosOmniProvider(filepath.Join(t.TempDir(), "empty"))
	require.Error(t, err)

	// WithEosOmniDefaults wires 4-bit quantization, auto BM25, auto Matryoshka, rerank 4.
	db, err := Open(filepath.Join(t.TempDir(), "omni-defaults.csdb"), WithProvider(pBest))
	require.NoError(t, err)
	defer db.Close()
	coll := db.Collection("code", WithEosOmniDefaults())
	require.Equal(t, 4, coll.bitWidth)
	require.True(t, coll.AutoBM25Enabled())
	require.True(t, coll.autoMatryoshka)
	require.Equal(t, 4, coll.rerankDepth)
	require.NoError(t, coll.Put("a", Entry{Text: "hello world"}))
	require.NotNil(t, coll.matryoshka)

	// Qwen3 decoder provider exposes BackendFingerprint including EmbeddingSpaceID.
	decPath := buildTestEosQwen3Package(t)
	decProv, err := OpenEosDecoderEmbedderProvider(decPath, WithOutputDim(2))
	require.NoError(t, err)
	defer decProv.Close()
	fp := decProv.(backendFingerprintProvider).BackendFingerprint()
	spaceID := decProv.(interface{ EmbeddingSpaceID() string }).EmbeddingSpaceID()
	require.NotEmpty(t, spaceID)
	require.Contains(t, fp, spaceID)
	require.Contains(t, fp, "eos-decoder:")
}

func TestRealLocalEosModelsEndToEnd(t *testing.T) {
	candidates := []string{
		"eos-embed-omni-base-6l-q8",
		"eos-embed-omni-mini-3l-q8",
		"eos-embed-mini-3l-q8",
		"eos-embed-static-256-q8",
	}
	var resolvedAlias, resolvedPath string
	for _, alias := range candidates {
		p, err := eosruntime.ResolveModelPath(alias, "")
		if err == nil && p != "" {
			resolvedAlias = alias
			resolvedPath = p
			break
		}
	}
	if resolvedPath == "" {
		t.Skip("no local Eos Omni/Suite models found in ~/.eos/models or $EOS_MODELS_DIR")
	}

	provider, err := OpenEosEmbedderProvider(resolvedPath)
	require.NoError(t, err)
	t.Logf("using real local Eos model %s (%s, dim=%d)", resolvedAlias, resolvedPath, provider.Dim())

	dbDir := filepath.Join(t.TempDir(), "real-eos.csdb")
	db, err := Open(dbDir, WithProvider(provider))
	require.NoError(t, err)

	coll := db.Collection("code", WithEosOmniDefaults())
	goSrc := []byte(`package auth

import "errors"

// ValidateSessionToken verifies caller bearer credentials before dispatch.
func ValidateSessionToken(token string) error {
	if token == "" {
		return errors.New("missing token")
	}
	return nil
}

// ComputeInvoiceTotals aggregates line item subtotals and tax.
func ComputeInvoiceTotals(amounts []int) int {
	total := 0
	for _, a := range amounts {
		total += a
	}
	return total
}
`)
	entities, err := coll.PutCodeFile("pkg/auth/session.go", goSrc, map[string]string{"repo": "core"})
	require.NoError(t, err)
	require.Len(t, entities, 2)

	resHybrid, err := coll.SearchMulti(MultiQuery{Text: "ValidateSessionToken bearer credentials"}, 2)
	require.NoError(t, err)
	require.NotEmpty(t, resHybrid)
	require.Contains(t, resHybrid[0].Text, "ValidateSessionToken")

	resBM25, err := coll.SearchBM25("ComputeInvoiceTotals", 2)
	require.NoError(t, err)
	require.NotEmpty(t, resBM25)
	require.Contains(t, resBM25[0].Text, "ComputeInvoiceTotals")

	if provider.Dim() >= 128 {
		resP64, err := coll.SearchPrefix("ValidateSessionToken bearer token", 64, 2)
		require.NoError(t, err)
		require.NotEmpty(t, resP64)

		resP128, err := coll.SearchPrefix("ValidateSessionToken bearer token", 128, 2)
		require.NoError(t, err)
		require.NotEmpty(t, resP128)
	}

	require.NoError(t, db.Close())

	// Reopen DB with the same real model and verify persistence.
	provider2, err := OpenEosEmbedderProvider(resolvedPath)
	require.NoError(t, err)
	db2, err := Open(dbDir, WithProvider(provider2))
	require.NoError(t, err)
	defer db2.Close()

	coll2 := db2.Collection("code")
	reopenHybrid, err := coll2.SearchMulti(MultiQuery{Text: "ValidateSessionToken"}, 2)
	require.NoError(t, err)
	require.NotEmpty(t, reopenHybrid)
	require.Contains(t, reopenHybrid[0].Text, "ValidateSessionToken")
}
