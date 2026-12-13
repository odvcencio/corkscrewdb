package corkscrewdb

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"m31labs.dev/turboquant"
)

type auditScorer struct {
	mu     sync.Mutex
	q      *turboquant.IPQuantizer
	corpus []turboquant.IPQuantized
}

func newAuditScorer() *auditScorer {
	return &auditScorer{q: turboquant.NewIPWithSeed(16, 4, 7)}
}

func (s *auditScorer) SetCorpus(corpus []turboquant.IPQuantized) {
	s.mu.Lock()
	s.corpus = append(s.corpus[:0], corpus...)
	s.mu.Unlock()
}

func (s *auditScorer) ScoreTopK(pq turboquant.PreparedQuery, k int, accept func(i int) bool) []ScoredHit {
	s.mu.Lock()
	snapshot := append([]turboquant.IPQuantized(nil), s.corpus...)
	s.mu.Unlock()
	if len(snapshot) == 0 || k <= 0 {
		return nil
	}
	var hits []ScoredHit
	for i := range snapshot {
		if accept != nil && !accept(i) {
			continue
		}
		hits = append(hits, ScoredHit{
			Index: i,
			Score: s.q.InnerProductPrepared(snapshot[i], pq),
		})
	}
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits
}

func (s *auditScorer) ScoreTopKMulti(pqs []turboquant.PreparedQuery, k int, accept func(i int) bool) [][]ScoredHit {
	out := make([][]ScoredHit, len(pqs))
	for i, pq := range pqs {
		out[i] = s.ScoreTopK(pq, k, accept)
	}
	return out
}

func (s *auditScorer) Close() error { return nil }

func makeAuditUnitVec(dim int, primary int, secondary int, alpha float32) []float32 {
	v := make([]float32, dim)
	if secondary >= 0 && secondary < dim && secondary != primary {
		v[primary] = 1 - alpha
		v[secondary] = alpha
	} else if primary >= 0 && primary < dim {
		v[primary] = 1
	}
	return v
}

func TestAuditHardening_ConcurrentMetaKeyIndexAndCollectionOpenRace(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "race.csdb"), WithProvider(&roleRecordingProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	seedColl := db.Collection("items", WithBitWidth(4), WithAutoBM25())
	require.NoError(t, seedColl.Err())
	require.NoError(t, seedColl.PutVector("seed", makeAuditUnitVec(16, 0, -1, 0),
		WithText("seed document"),
		WithMetadata(map[string]string{"path": "svc/prod/a.go", "date": "2026-01-10"})))

	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers*20)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				c := db.Collection("items", WithAutoBM25())
				if err := c.Err(); err != nil {
					errs <- err
					return
				}
				docID := fmt.Sprintf("w%d-%d", id, i)
				if err := c.PutVector(docID, makeAuditUnitVec(16, (id+i)%16, -1, 0),
					WithText("service handler"),
					WithMetadata(map[string]string{
						"path": fmt.Sprintf("svc/prod/%d.go", (id+i)%5),
						"date": fmt.Sprintf("2026-01-%02d", 1+((id+i)%25)),
					})); err != nil {
					errs <- err
					return
				}
				if _, err := c.SearchVector(makeAuditUnitVec(16, 0, -1, 0), 3,
					FilterPrefix("path", "svc/prod/"),
					FilterRange("date", "2026-01-01", "2026-01-20")); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestAuditHardening_FlatSearchWithScorerConcurrentDelete(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "scorer.csdb"))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	scorer := newAuditScorer()
	coll := db.Collection("flat", WithBitWidth(4), WithQuantizerSeed(7), WithScorer(scorer))
	require.NoError(t, coll.Err())

	const total = 120
	for i := 0; i < total; i++ {
		require.NoError(t, coll.PutVector(fmt.Sprintf("doc-%03d", i), makeAuditUnitVec(16, i%16, -1, 0)))
	}

	stop := make(chan struct{})
	var searchErr atomic.Value
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			q := makeAuditUnitVec(16, idx%16, -1, 0)
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := coll.SearchVector(q, 5); err != nil {
						searchErr.CompareAndSwap(nil, err)
						return
					}
				}
			}
		}(g)
	}

	for i := 0; i < total/2; i++ {
		require.NoError(t, coll.Delete(fmt.Sprintf("doc-%03d", i)))
	}
	close(stop)
	wg.Wait()
	if v := searchErr.Load(); v != nil {
		require.NoError(t, v.(error))
	}
}

func TestAuditHardening_ConcurrentDBCloseAndCollection(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		db, err := Open(filepath.Join(t.TempDir(), fmt.Sprintf("close-%d.csdb", iter)))
		require.NoError(t, err)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				c := db.Collection(fmt.Sprintf("c-%d", i%3))
				_ = c.Err()
			}
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			require.NoError(t, db.Close())
		}()
		wg.Wait()
	}
}

func TestAuditHardening_MatryoshkaReopenAndValidation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mat.csdb")
	spec := turboquant.MatryoshkaSpec{
		BandDims: []int{4, 12},
		BandBits: []int{2, 4},
	}

	db, err := Open(dir)
	require.NoError(t, err)

	badSpec := turboquant.MatryoshkaSpec{BandDims: []int{4}, Rounds: -1}
	badColl := db.Collection("invalid", WithMatryoshkaPrefixFunnel(badSpec, 4))
	require.Error(t, badColl.Err())

	coll := db.Collection("mat", WithBitWidth(4), WithQuantizerSeed(11), WithMatryoshkaPrefixFunnel(spec, 4))
	require.NoError(t, coll.Err())
	require.NoError(t, coll.PutVector("a", makeAuditUnitVec(16, 0, -1, 0), WithText("alpha")))
	require.NoError(t, coll.PutVector("b", makeAuditUnitVec(16, 1, -1, 0), WithText("beta")))
	require.NoError(t, db.Close())

	// Re-open with matching Matryoshka spec: preserved matryoshka.mqi codes should load cleanly.
	db2, err := Open(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db2.Close()) }()

	reopened := db2.Collection("mat", WithMatryoshkaPrefixFunnel(spec, 4))
	require.NoError(t, reopened.Err())
	require.NotNil(t, reopened.matryoshka)
	hits, err := reopened.SearchPrefixVector(makeAuditUnitVec(16, 0, -1, 0)[:4], 1)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Equal(t, "a", hits[0].ID)

	// WithAutoMatryoshka + provider (256d), writing a 384d vector succeeds without panic or mismatch crash.
	dbAuto, err := Open(filepath.Join(t.TempDir(), "auto-mat.csdb"), WithProvider(&roleRecordingProvider{dim: 256}))
	require.NoError(t, err)
	defer func() { require.NoError(t, dbAuto.Close()) }()

	autoColl := dbAuto.Collection("auto384", WithBitWidth(4), WithAutoMatryoshka())
	require.NoError(t, autoColl.Err())
	require.NoError(t, autoColl.PutVector("d384", makeAuditUnitVec(384, 3, -1, 0), WithText("wide")))
	vHits, err := autoColl.SearchPrefixVector(makeAuditUnitVec(384, 3, -1, 0)[:64], 1)
	require.NoError(t, err)
	require.Len(t, vHits, 1)
	require.Equal(t, "d384", vHits[0].ID)
}

func TestAuditHardening_ViewAtParity(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "view-parity.csdb"), WithProvider(&roleRecordingProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	spec := turboquant.MatryoshkaSpec{BandDims: []int{4, 12}, BandBits: []int{2, 4}}
	coll := db.Collection("docs",
		WithBitWidth(4),
		WithQuantizerSeed(29),
		WithAutoBM25(),
		WithRerank(4),
		WithMatryoshkaPrefixFunnel(spec, 4),
	)
	require.NoError(t, coll.Err())

	v1 := makeAuditUnitVec(16, 0, -1, 0)
	v2 := makeAuditUnitVec(16, 5, -1, 0)
	require.NoError(t, coll.PutVector("a", v1, WithText("uniquehistoricaltoken")))
	require.NoError(t, coll.PutVector("b", v2, WithText("other item")))
	histB, err := coll.History("b")
	require.NoError(t, err)
	require.NotEmpty(t, histB)
	t1 := histB[len(histB)-1].LamportClock

	// Overwrite "a" at t2 along dimension 9 instead of dimension 0.
	v1Head := makeAuditUnitVec(16, 9, -1, 0)
	require.NoError(t, coll.PutVector("a", v1Head, WithText("overwrittenheadtoken")))

	view := coll.At(t1)
	require.NoError(t, view.err)

	// Historical SearchPrefixVector querying dim 0 must rank "a" top (using historical v1, not post-t1 v1Head).
	prefHits, err := view.SearchPrefixVector(v1[:4], 2)
	require.NoError(t, err)
	require.Len(t, prefHits, 2)
	require.Equal(t, "a", prefHits[0].ID)

	// Querying dim 9 (post-t1 overwrite) must NOT match "a" strongly over historical view.
	postQueryHits, err := view.SearchPrefixVector(v1Head[:4], 2)
	require.NoError(t, err)
	require.Len(t, postQueryHits, 2)
	require.Less(t, postQueryHits[0].Score, float32(0.5))

	// CollectionView.SearchBM25 sees historical text, not head text.
	bmHits, err := view.SearchBM25("uniquehistoricaltoken", 5)
	require.NoError(t, err)
	require.Len(t, bmHits, 1)
	require.Equal(t, "a", bmHits[0].ID)
	headBmHits, err := view.SearchBM25("overwrittenheadtoken", 5)
	require.NoError(t, err)
	require.Empty(t, headBmHits)

	// CollectionView.SearchMultiReranked executes cleanly with reranker on historical view.
	rerankPath := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(rerankPath)
	require.NoError(t, err)
	defer func() { _ = reranker.Close() }()

	multiHits, err := view.SearchMultiReranked(MultiQuery{
		Text:   "hello",
		Dense:  v1,
		Fusion: &WeightedFusion{Dense: 0.5, BM25: 0.5},
	}, 2, 4, reranker)
	require.NoError(t, err)
	require.Len(t, multiHits, 2)
}

func TestAuditHardening_SearchPrefixHNSWAndGRPC(t *testing.T) {
	spec := turboquant.MatryoshkaSpec{BandDims: []int{8, 8}, BandBits: []int{2, 4}}
	localDB, err := Open(filepath.Join(t.TempDir(), "hnsw-mat.csdb"))
	require.NoError(t, err)
	defer func() { require.NoError(t, localDB.Close()) }()

	hnswColl := localDB.Collection("hmat",
		WithBitWidth(4),
		WithQuantizerSeed(17),
		WithIndexType(IndexHNSW),
		WithMatryoshkaPrefixFunnel(spec, 4),
	)
	require.NoError(t, hnswColl.Err())
	require.NoError(t, hnswColl.PutVector("h1", makeAuditUnitVec(16, 2, -1, 0), WithText("hnsw alpha")))
	require.NoError(t, hnswColl.PutVector("h2", makeAuditUnitVec(16, 10, -1, 0), WithText("hnsw beta")))

	hHits, err := hnswColl.SearchPrefixVector(makeAuditUnitVec(16, 2, -1, 0)[:8], 1)
	require.NoError(t, err)
	require.Len(t, hHits, 1)
	require.Equal(t, "h1", hHits[0].ID)

	// Remote gRPC parity for SearchPrefix, SearchPrefixVector, and At(clock).
	_, clientDB := startGRPCParityServer(t, "audit-prefix-token")
	remoteColl := clientDB.Collection("rmat",
		WithBitWidth(4),
		WithQuantizerSeed(19),
		WithIndexType(IndexHNSW),
		WithMatryoshkaPrefixFunnel(spec, 4),
	)
	require.NoError(t, remoteColl.Err())
	require.NoError(t, remoteColl.PutVector("r1", makeAuditUnitVec(16, 1, -1, 0), WithText("prefix doc one")))
	require.NoError(t, remoteColl.PutVector("r2", makeAuditUnitVec(16, 12, -1, 0), WithText("prefix doc two")))
	histR2, err := remoteColl.History("r2")
	require.NoError(t, err)
	require.NotEmpty(t, histR2)
	tSnap := histR2[len(histR2)-1].LamportClock

	require.NoError(t, remoteColl.PutVector("r1", makeAuditUnitVec(16, 14, -1, 0), WithText("prefix doc overwritten")))

	liveHits, err := remoteColl.SearchPrefixVector(makeAuditUnitVec(16, 14, -1, 0)[:8], 1)
	require.NoError(t, err)
	require.Len(t, liveHits, 1)
	require.Equal(t, "r1", liveHits[0].ID)

	textPrefixHits, err := remoteColl.SearchPrefix("prefix", 8, 2)
	require.NoError(t, err)
	require.NotEmpty(t, textPrefixHits)

	atHits, err := remoteColl.At(tSnap).SearchPrefixVector(makeAuditUnitVec(16, 1, -1, 0)[:8], 2)
	require.NoError(t, err)
	require.Len(t, atHits, 2)
	require.Equal(t, "r1", atHits[0].ID)
}

func TestAuditHardening_PutCodeFileStaleEntityDeletion(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "codefile.csdb"), WithProvider(&roleRecordingProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	coll := db.Collection("code", WithBitWidth(4), WithAutoBM25())
	require.NoError(t, coll.Err())

	srcBoth := "package sample\n\nfunc Alpha() int { return 1 }\n\nfunc Beta() int { return 2 }\n"
	entitiesBoth, err := coll.PutCodeFile("sample/mod.go", []byte(srcBoth), nil)
	require.NoError(t, err)
	require.Len(t, entitiesBoth, 2)
	idByName := make(map[string]string, len(entitiesBoth))
	for _, ent := range entitiesBoth {
		idByName[ent.QualifiedName] = "sample/mod.go#" + ent.Key
	}
	alphaID := idByName["Alpha"]
	betaID := idByName["Beta"]
	require.NotEmpty(t, alphaID)
	require.NotEmpty(t, betaID)

	histAlpha, err := coll.History(alphaID)
	require.NoError(t, err)
	require.NotEmpty(t, histAlpha)
	require.False(t, histAlpha[len(histAlpha)-1].Tombstone)
	histBeta, err := coll.History(betaID)
	require.NoError(t, err)
	require.NotEmpty(t, histBeta)
	require.False(t, histBeta[len(histBeta)-1].Tombstone)

	// Re-index same file with Beta removed: Beta must be deleted cleanly.
	srcAlphaOnly := "package sample\n\nfunc Alpha() int { return 1 }\n"
	entitiesOnly, err := coll.PutCodeFile("sample/mod.go", []byte(srcAlphaOnly), nil)
	require.NoError(t, err)
	require.Len(t, entitiesOnly, 1)
	histAlpha, err = coll.History(alphaID)
	require.NoError(t, err)
	require.False(t, histAlpha[len(histAlpha)-1].Tombstone)
	histBeta, err = coll.History(betaID)
	require.NoError(t, err)
	require.True(t, histBeta[len(histBeta)-1].Tombstone, "stale Beta entity ID should be tombstoned when removed from file")

	// Re-index with empty source (no AST entities): Alpha must also be deleted.
	_, err = coll.PutCodeFile("sample/mod.go", nil, nil)
	require.NoError(t, err)
	histAlpha, err = coll.History(alphaID)
	require.NoError(t, err)
	require.True(t, histAlpha[len(histAlpha)-1].Tombstone, "all stale entities should be tombstoned when file becomes empty")
}

func TestAuditHardening_FusionAndRerankerRace(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "fusion.csdb"))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	coll := db.Collection("fuse", WithBitWidth(4), WithAutoBM25())
	require.NoError(t, coll.Err())
	require.NoError(t, coll.PutVector("dense-only", makeAuditUnitVec(16, 0, -1, 0), WithText("unrelated text")))
	require.NoError(t, coll.PutVector("bm25-match", makeAuditUnitVec(16, 5, -1, 0), WithText("exactkeyword match")))

	// Weight=0 on dense must drop the dense channel so dense-only does not appear.
	for _, policy := range []FusionPolicy{
		WeightedFusion{Dense: 0, BM25: 1},
		&WeightedFusion{Dense: 0, BM25: 1},
	} {
		hits, err := coll.SearchMulti(MultiQuery{
			Text:   "exactkeyword",
			Dense:  makeAuditUnitVec(16, 0, -1, 0),
			Fusion: policy,
		}, 5)
		require.NoError(t, err)
		require.Len(t, hits, 1)
		require.Equal(t, "bm25-match", hits[0].ID)
	}

	// Non-positive RRFFusion.K defaults to 60 without division-by-zero / panic.
	for _, policy := range []FusionPolicy{
		RRFFusion{K: -5},
		&RRFFusion{K: 0},
	} {
		hits, err := coll.SearchMulti(MultiQuery{
			Text:   "exactkeyword",
			Dense:  makeAuditUnitVec(16, 0, -1, 0),
			Fusion: policy,
		}, 5)
		require.NoError(t, err)
		require.Len(t, hits, 2)
	}

	// Concurrent EosCrossEncoderReranker Rerank + Close must be race-free.
	rerankPath := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(rerankPath)
	require.NoError(t, err)

	cands := []SearchResult{
		{ID: "1", Text: "good", Score: 0.9},
		{ID: "2", Text: "poor", Score: 0.5},
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				_, _ = reranker.Rerank("hello", cands)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		_ = reranker.Close()
	}()
	wg.Wait()
}

func TestAuditHardening_BM25CompactionReQuantizeAndPrune(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "bm25-req.csdb"), WithProvider(&roleRecordingProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	spec := turboquant.MatryoshkaSpec{BandDims: []int{4, 12}, BandBits: []int{2, 4}}
	coll := db.Collection("bcoll", WithBitWidth(4), WithAutoBM25(), WithRecomputeRawFromText(), WithMatryoshkaPrefixFunnel(spec, 4))
	require.NoError(t, coll.Err())

	// ReQuantize on empty (c.dim==0) collection updates parameters cleanly without panic,
	// while invalid bitWidth (<2) and negative seed are rejected.
	require.NoError(t, coll.ReQuantize(6, 7))
	require.NoError(t, coll.PutVector("survivor", makeAuditUnitVec(16, 0, -1, 0), WithText("survivor term")))
	require.Error(t, coll.ReQuantize(1, 42))
	require.Error(t, coll.ReQuantize(4, -1))
	require.NoError(t, coll.ReQuantize(8, 42))

	// Populate >256 dead BM25 docs to trigger compactLocked (>256 dead && >50% dead).
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("tmp-%03d", i)
		require.NoError(t, coll.PutVector(id, makeAuditUnitVec(16, (i%15)+1, -1, 0), WithText("transient noise")))
	}
	pruneIDs := make([]string, 0, 300)
	for i := 0; i < 300; i++ {
		pruneIDs = append(pruneIDs, fmt.Sprintf("tmp-%03d", i))
	}
	require.NoError(t, coll.removeLocalIDs(pruneIDs))

	coll.bm25.mu.RLock()
	docLen := len(coll.bm25.docs)
	docCount := coll.bm25.docCount
	coll.bm25.mu.RUnlock()
	require.Equal(t, uint32(1), docCount)
	require.Less(t, docLen, 100, "bm25Index should compact dead slots after >256 tombstones")

	bmHits, err := coll.SearchBM25("survivor", 5)
	require.NoError(t, err)
	require.Len(t, bmHits, 1)
	require.Equal(t, "survivor", bmHits[0].ID)

	// removeLocalIDs also prunes Matryoshka codesByID.
	coll.matryoshka.mu.RLock()
	_, tmpExists := coll.matryoshka.codesByID["tmp-000"]
	_, survExists := coll.matryoshka.codesByID["survivor"]
	coll.matryoshka.mu.RUnlock()
	require.False(t, tmpExists)
	require.True(t, survExists)
}

func TestAuditHardening_EntityLockFixes(t *testing.T) {
	mgr := NewEntityLockManager()

	// 1. Re-entrant same-owner resize checked against ALL non-owner conflicts BEFORE renewing.
	_, err := mgr.Acquire(EntityLockRequest{
		FilePath:  "pkg/f.go",
		Entity:    "FuncA",
		Owner:     "owner-1",
		StartByte: 10,
		EndByte:   20,
		TTL:       time.Minute,
	})
	require.NoError(t, err)
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath:  "pkg/f.go",
		Entity:    "FuncB",
		Owner:     "owner-2",
		StartByte: 30,
		EndByte:   50,
		TTL:       time.Minute,
	})
	require.NoError(t, err)

	// owner-1 tries to expand its span into owner-2's range while matching FuncA key: must fail and NOT stomp owner-1's original lease.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath:  "pkg/f.go",
		Entity:    "FuncA",
		Owner:     "owner-1",
		StartByte: 10,
		EndByte:   35,
		TTL:       time.Minute,
	})
	require.Error(t, err)

	// 2. Windows backslash normalization conflicts with forward-slash lock.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath:  `pkg\f.go`,
		Entity:    "FuncB",
		Owner:     "owner-3",
		StartByte: 30,
		EndByte:   50,
		TTL:       time.Minute,
	})
	require.Error(t, err)

	// 3. Invalid byte spans rejected.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath:  "pkg/span.go",
		Owner:     "owner-1",
		StartByte: 50,
		EndByte:   10,
	})
	require.Error(t, err)
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath:  "pkg/span.go",
		Source:    []byte("package span\n"),
		Owner:     "owner-1",
		StartByte: 0,
		EndByte:   999,
	})
	require.Error(t, err)

	// 4. Empty Go file (valid Go syntax, zero entities) rejects named symbol request.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/empty.go",
		Source:   []byte("package empty\n"),
		Entity:   "MissingFunc",
		Owner:    "owner-1",
	})
	require.Error(t, err)

	// 5. Unqualified vs qualified symbol name conflict when Source is omitted.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/sym.go",
		Entity:   "Type.Handle",
		Owner:    "owner-1",
		TTL:      time.Minute,
	})
	require.NoError(t, err)
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/sym.go",
		Entity:   "Handle",
		Owner:    "owner-2",
		TTL:      time.Minute,
	})
	require.Error(t, err)
}
