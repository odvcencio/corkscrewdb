package corkscrewdb

import (
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func startGRPCParityServer(t *testing.T, token string, extraOpts ...Option) (*DB, *DB) {
	t.Helper()
	opts := append([]Option{WithToken(token)}, extraOpts...)
	serverDB, err := Open(filepath.Join(t.TempDir(), "server.csdb"), opts...)
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serverDB.Serve(ln)
	}()

	clientDB, err := Connect(ln.Addr().String(), WithToken(token))
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, clientDB.Close())
		_ = ln.Close()
		<-serveDone
		require.NoError(t, serverDB.Close())
	})
	return serverDB, clientDB
}

func TestGRPCParityFiltersBatchEnsureSearchMultiBM25AndLocks(t *testing.T) {
	serverDB, clientDB := startGRPCParityServer(t, "grpc-parity-token")

	t.Run("ensure_collection_options_put_batch_and_five_filter_ops", func(t *testing.T) {
		coll := clientDB.Collection("parity",
			WithBitWidth(4),
			WithSparse(),
			WithAutoBM25(),
			WithAutoMatryoshka(),
			WithIndexType(IndexHNSW),
		)

		dim := 256
		info, err := clientDB.RemoteInfo()
		require.NoError(t, err)
		if info.Embedding.Dim > 0 {
			dim = info.Embedding.Dim
		}

		vA := make([]float32, dim)
		vB := make([]float32, dim)
		vC := make([]float32, dim)
		vA[0] = 1
		vB[0] = 0.9
		vB[1] = 0.1
		vC[0] = 0.8
		vC[2] = 0.2

		err = coll.PutBatch([]BatchEntry{
			{
				ID:     "a",
				Vector: vA,
				Text:   "auth token validator handler",
				Metadata: map[string]string{
					"env":     "prod",
					"tier":    "gold",
					"service": "auth-core",
					"score":   "0080",
				},
				Sparse: &SparseVector{Indices: []uint32{1}, Values: []float32{3.0}},
			},
			{
				ID:     "b",
				Vector: vB,
				Text:   "billing invoice tax calculator",
				Metadata: map[string]string{
					"env":     "staging",
					"tier":    "silver",
					"service": "billing-api",
					"score":   "0050",
				},
				Sparse: &SparseVector{Indices: []uint32{2}, Values: []float32{6.0}},
			},
			{
				ID:     "c",
				Vector: vC,
				Text:   "auth gateway router proxy",
				Metadata: map[string]string{
					"env":     "prod",
					"tier":    "bronze",
					"service": "auth-edge",
					"score":   "0020",
				},
				Sparse: &SparseVector{Indices: []uint32{3}, Values: []float32{2.0}},
			},
		})
		require.NoError(t, err)

		// Verify EnsureCollection propagated options to the server collection.
		srvColl := serverDB.Collection("parity")
		require.Equal(t, 4, srvColl.bitWidth)
		require.True(t, srvColl.sparseEnabled)
		require.True(t, srvColl.AutoBM25Enabled())
		require.Equal(t, IndexHNSW, srvColl.indexType)
		require.True(t, srvColl.autoMatryoshka)

		// Filter Equal + FilterNotEqual + FilterIn + FilterPrefix + FilterRange on Search & SearchVector.
		resEq, err := coll.SearchVector(vA, 5, Filter("env", "prod"))
		require.NoError(t, err)
		require.Len(t, resEq, 2)

		resNotEq, err := coll.SearchVector(vA, 5, FilterNotEqual("env", "prod"))
		require.NoError(t, err)
		require.Len(t, resNotEq, 1)
		require.Equal(t, "b", resNotEq[0].ID)

		resIn, err := coll.Search("auth", 5, FilterIn("tier", "gold", "silver"))
		require.NoError(t, err)
		require.Len(t, resIn, 2)
		for _, r := range resIn {
			require.NotEqual(t, "c", r.ID)
		}

		resPrefix, err := coll.Search("auth", 5, FilterPrefix("service", "auth-"))
		require.NoError(t, err)
		require.Len(t, resPrefix, 2)
		for _, r := range resPrefix {
			require.NotEqual(t, "b", r.ID)
		}

		resRange, err := coll.SearchVector(vA, 5, FilterRange("score", "0040", "0090"))
		require.NoError(t, err)
		require.Len(t, resRange, 2)
		for _, r := range resRange {
			require.NotEqual(t, "c", r.ID)
		}
	})

	t.Run("search_multi_bm25_and_point_in_time_over_grpc", func(t *testing.T) {
		coll := clientDB.Collection("hybrid-grpc",
			WithBitWidth(4),
			WithSparse(),
			WithAutoBM25(),
		)
		dim := 256
		info, err := clientDB.RemoteInfo()
		require.NoError(t, err)
		if info.Embedding.Dim > 0 {
			dim = info.Embedding.Dim
		}

		v1 := make([]float32, dim)
		v2 := make([]float32, dim)
		v1[0] = 1
		v2[1] = 1

		require.NoError(t, coll.PutVector("dense-doc", v1, WithText("alpha record")))
		require.NoError(t, coll.Put("sparse-bm25-doc", Entry{
			Vector: v2,
			Text:   "ParseGRPCTimeoutError handler",
			Sparse: &SparseVector{Indices: []uint32{9}, Values: []float32{7.5}},
		}))

		hist, err := coll.History("sparse-bm25-doc")
		require.NoError(t, err)
		require.NotEmpty(t, hist)
		beforeOverwriteClock := hist[len(hist)-1].LamportClock

		// Overwrite text AFTER capturing beforeOverwriteClock.
		require.NoError(t, coll.PutVector("sparse-bm25-doc", v2, WithText("completely unrelated overwrite")))

		// Live SearchBM25 misses old token and finds updated token, while At(beforeOverwriteClock) recovers old token!
		liveBM25, err := coll.SearchBM25("ParseGRPCTimeoutError", 5)
		require.NoError(t, err)
		require.Empty(t, liveBM25)

		liveUpdated, err := coll.SearchBM25("completely unrelated overwrite", 5)
		require.NoError(t, err)
		require.Len(t, liveUpdated, 1)
		require.Equal(t, "sparse-bm25-doc", liveUpdated[0].ID)

		pastBM25, err := coll.At(beforeOverwriteClock).SearchMulti(MultiQuery{
			Text:   "ParseGRPCTimeoutError",
			Fusion: WeightedFusion{BM25: 1.0},
		}, 5)
		require.NoError(t, err)
		require.NotEmpty(t, pastBM25)
		require.Equal(t, "sparse-bm25-doc", pastBM25[0].ID)
		require.Greater(t, pastBM25[0].Score, float32(0.5))

		// SearchMulti with RRF & WeightedFusion at past clock and live.
		pastMulti, err := coll.At(beforeOverwriteClock).SearchMulti(MultiQuery{
			Text:   "ParseGRPCTimeoutError",
			Dense:  v1,
			Sparse: &SparseVector{Indices: []uint32{9}, Values: []float32{7.5}},
			Fusion: WeightedFusion{Dense: 0.05, Sparse: 1.0, BM25: 5.0},
		}, 2)
		require.NoError(t, err)
		require.NotEmpty(t, pastMulti)
		require.Equal(t, "sparse-bm25-doc", pastMulti[0].ID)

		rrfLive, err := coll.SearchMulti(MultiQuery{
			Dense:  v1,
			Sparse: &SparseVector{Indices: []uint32{9}, Values: []float32{7.5}},
			Fusion: RRFFusion{K: 60},
		}, 2)
		require.NoError(t, err)
		require.Len(t, rrfLive, 2)
	})

	t.Run("entity_locks_over_grpc_with_conflict_holder", func(t *testing.T) {
		src := []byte(`package sample

func FirstEntity() int {
	return 1
}

func SecondEntity() int {
	return 2
}
`)
		pySrc := []byte(`class AuthService:
    def verify_token(self, token):
        return bool(token)
`)
		lease1, err := clientDB.AcquireEntityLock(EntityLockRequest{
			FilePath: "pkg/sample.go",
			Entity:   "FirstEntity",
			Source:   src,
			Owner:    "agent-alpha",
			TTL:      10 * time.Second,
		})
		require.NoError(t, err)
		require.NotEmpty(t, lease1.LeaseID)
		require.Equal(t, "agent-alpha", lease1.Owner)

		// Disjoint entity in the SAME file succeeds concurrently.
		lease2, err := clientDB.AcquireEntityLock(EntityLockRequest{
			FilePath: "pkg/sample.go",
			Entity:   "SecondEntity",
			Source:   src,
			Owner:    "agent-beta",
			TTL:      10 * time.Second,
		})
		require.NoError(t, err)
		require.NotEmpty(t, lease2.LeaseID)

		// Conflicting acquire returns ErrEntityLocked + *EntityLockConflictError with Holder.
		_, err = clientDB.AcquireEntityLock(EntityLockRequest{
			FilePath: "pkg/sample.go",
			Entity:   "FirstEntity",
			Source:   src,
			Owner:    "agent-gamma",
			TTL:      10 * time.Second,
		})
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrEntityLocked), "expected ErrEntityLocked, got %v", err)
		var conflict *EntityLockConflictError
		require.True(t, errors.As(err, &conflict), "expected *EntityLockConflictError, got %T", err)
		require.Equal(t, "agent-alpha", conflict.Holder.Owner)
		require.Equal(t, lease1.LeaseID, conflict.Holder.LeaseID)

		// Nested method under Python class overlaps a lock on the enclosing class.
		leaseCls, err := clientDB.AcquireEntityLock(EntityLockRequest{
			FilePath: "pkg/auth.py",
			Entity:   "AuthService",
			Source:   pySrc,
			Owner:    "agent-alpha",
			TTL:      10 * time.Second,
		})
		require.NoError(t, err)
		_, err = clientDB.AcquireEntityLock(EntityLockRequest{
			FilePath: "pkg/auth.py",
			Entity:   "verify_token",
			Source:   pySrc,
			Owner:    "agent-gamma",
			TTL:      10 * time.Second,
		})
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrEntityLocked), "expected nested overlap ErrEntityLocked, got %v", err)
		var nestedConflict *EntityLockConflictError
		require.True(t, errors.As(err, &nestedConflict))
		require.Equal(t, leaseCls.Entity, nestedConflict.Holder.Entity)

		// Renew & List over gRPC.
		renewed, err := clientDB.RenewEntityLock(leaseCls.LeaseID, "agent-alpha", 30*time.Second)
		require.NoError(t, err)
		require.True(t, renewed.ExpiresAt.After(leaseCls.ExpiresAt) || renewed.ExpiresAt.Equal(leaseCls.ExpiresAt))

		listed, err := clientDB.ListEntityLocks("pkg/sample.go")
		require.NoError(t, err)
		require.Len(t, listed, 2)

		// Release leases cleanly.
		require.NoError(t, clientDB.ReleaseEntityLock(lease1.LeaseID, "agent-alpha"))
		require.NoError(t, clientDB.ReleaseEntityLock(lease2.LeaseID, "agent-beta"))
		require.NoError(t, clientDB.ReleaseEntityLock(leaseCls.LeaseID, "agent-alpha"))

		listedAfter, err := clientDB.ListEntityLocks("pkg/sample.go")
		require.NoError(t, err)
		require.Empty(t, listedAfter)
	})
}

func TestGRPCParityClientAndServerReranker(t *testing.T) {
	rerankerPath := buildTestEosCrossEncoderPackage(t)
	reranker, err := OpenEosCrossEncoderReranker(rerankerPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, reranker.Close()) }()

	_, clientDB := startGRPCParityServer(t, "grpc-rerank-token", WithReranker(reranker))
	coll := clientDB.Collection("reranked", WithBitWidth(4))

	info, err := clientDB.RemoteInfo()
	require.NoError(t, err)
	dim := info.Embedding.Dim
	vPoor := make([]float32, dim)
	vGood := make([]float32, dim)
	vQuery := make([]float32, dim)
	vQuery[0] = 1
	vPoor[0] = 1
	vGood[1] = 1

	require.NoError(t, coll.PutVector("poor", vPoor, WithText("poor")))
	require.NoError(t, coll.PutVector("good", vGood, WithText("good")))

	// Server-side reranker triggers when client passes RerankCandidates without client Reranker.
	srvRes, err := coll.SearchMulti(MultiQuery{
		Text:             "hello",
		Dense:            vQuery,
		RerankCandidates: 2,
	}, 2)
	require.NoError(t, err)
	require.Len(t, srvRes, 2)
	require.Equal(t, "good", srvRes[0].ID)

	// Client-side reranker works cleanly even when querying over gRPC.
	cliRes, err := coll.SearchMulti(MultiQuery{
		Text:             "hello",
		Dense:            vQuery,
		Reranker:         reranker,
		RerankCandidates: 2,
	}, 2)
	require.NoError(t, err)
	require.Len(t, cliRes, 2)
	require.Equal(t, "good", cliRes[0].ID)
}

// TestGRPCParityNewFilterOps covers the filter ops added after the
// original five (Exists/NotExists/NotIn/RangeFloat/RangeInt)
// round-tripping over gRPC via the existing Op+Values wire fields.
func TestGRPCParityNewFilterOps(t *testing.T) {
	_, clientDB := startGRPCParityServer(t, "grpc-new-filters-token")
	coll := clientDB.Collection("new-filters", WithBitWidth(4))

	info, err := clientDB.RemoteInfo()
	require.NoError(t, err)
	dim := info.Embedding.Dim
	vA := make([]float32, dim)
	vB := make([]float32, dim)
	vC := make([]float32, dim)
	vA[0] = 1
	vB[0] = 0.9
	vB[1] = 0.1
	vC[0] = 0.8
	vC[2] = 0.2

	require.NoError(t, coll.PutBatch([]BatchEntry{
		{ID: "a", Vector: vA, Text: "alpha doc", Metadata: map[string]string{
			"env": "prod", "tier": "gold", "score": "1.5", "count": "10", "region": "eu",
		}},
		{ID: "b", Vector: vB, Text: "beta doc", Metadata: map[string]string{
			"env": "staging", "tier": "silver", "score": "2.5", "count": "20",
		}},
		{ID: "c", Vector: vC, Text: "gamma doc", Metadata: map[string]string{
			"env": "prod", "tier": "bronze", "score": "3.5", "count": "30", "region": "us",
		}},
	}))

	ids := func(results []SearchResult) []string {
		out := make([]string, len(results))
		for i, r := range results {
			out[i] = r.ID
		}
		return out
	}

	resExists, err := coll.SearchVector(vA, 5, FilterExists("region"))
	require.NoError(t, err)
	require.Len(t, resExists, 2)
	require.NotContains(t, ids(resExists), "b")

	resNotExists, err := coll.SearchVector(vA, 5, FilterNotExists("region"))
	require.NoError(t, err)
	require.Len(t, resNotExists, 1)
	require.Equal(t, "b", resNotExists[0].ID)

	resNotIn, err := coll.SearchVector(vA, 5, FilterNotIn("tier", "gold", "bronze"))
	require.NoError(t, err)
	require.Len(t, resNotIn, 1)
	require.Equal(t, "b", resNotIn[0].ID)

	resRangeFloat, err := coll.SearchVector(vA, 5, FilterRangeFloat("score", 2.0, 3.0))
	require.NoError(t, err)
	require.Len(t, resRangeFloat, 1)
	require.Equal(t, "b", resRangeFloat[0].ID)

	resRangeInt, err := coll.SearchVector(vA, 5, FilterRangeInt("count", 15, 25))
	require.NoError(t, err)
	require.Len(t, resRangeInt, 1)
	require.Equal(t, "b", resRangeInt[0].ID)

	// The text Search path carries the same filters over gRPC.
	resSearchExists, err := coll.Search("doc", 5, FilterExists("region"))
	require.NoError(t, err)
	require.Len(t, resSearchExists, 2)
	require.NotContains(t, ids(resSearchExists), "b")
}
