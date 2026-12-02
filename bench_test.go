package corkscrewdb

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
)

const (
	benchDim  = 384
	benchBits = 2
	benchSeed = int64(12345)
)

func benchRandVec(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = rng.Float32()*2 - 1
	}
	return v
}

func benchOpenDB(b *testing.B) *DB {
	b.Helper()
	path := filepath.Join(b.TempDir(), "bench.csdb")
	db, err := Open(path, WithProvider(&mockProvider{dim: benchDim}))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

func benchPopulate(b *testing.B, db *DB, n int) *Collection {
	b.Helper()
	rng := rand.New(rand.NewSource(benchSeed))
	coll := db.Collection("bench", WithBitWidth(benchBits))
	for i := 0; i < n; i++ {
		vec := benchRandVec(rng, benchDim)
		if err := coll.PutVector(fmt.Sprintf("v%d", i), vec); err != nil {
			b.Fatal(err)
		}
	}
	return coll
}

func BenchmarkPut(b *testing.B) {
	db := benchOpenDB(b)
	coll := db.Collection("bench", WithBitWidth(benchBits))
	rng := rand.New(rand.NewSource(benchSeed))
	vecs := make([][]float32, b.N)
	for i := range vecs {
		vecs[i] = benchRandVec(rng, benchDim)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := coll.PutVector(fmt.Sprintf("v%d", i), vecs[i]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutBatch64(b *testing.B) {
	db := benchOpenDB(b)
	coll := db.Collection("bench", WithBitWidth(benchBits))
	rng := rand.New(rand.NewSource(benchSeed))
	const batchSize = 64
	batches := make([][]BatchEntry, b.N)
	for i := 0; i < b.N; i++ {
		batch := make([]BatchEntry, batchSize)
		for j := 0; j < batchSize; j++ {
			batch[j] = BatchEntry{
				ID:     fmt.Sprintf("b%d-%d", i, j),
				Vector: benchRandVec(rng, benchDim),
			}
		}
		batches[i] = batch
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := coll.PutBatch(batches[i]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchB4_10K(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_b4.csdb")
	db, err := Open(path, WithProvider(&mockProvider{dim: benchDim}), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	coll := db.Collection("bench", WithBitWidth(4), WithQuantizerSeed(benchSeed))
	rng := rand.New(rand.NewSource(benchSeed))
	entries := make([]BatchEntry, 10_000)
	for i := range entries {
		entries[i] = BatchEntry{ID: fmt.Sprintf("v%d", i), Vector: benchRandVec(rng, benchDim)}
	}
	if err := coll.PutBatch(entries); err != nil {
		b.Fatal(err)
	}
	query := benchRandVec(rand.New(rand.NewSource(benchSeed+1)), benchDim)
	// Warm lazy FastScan corpus once before timing queries.
	if _, err := coll.SearchVector(query, 10); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchVector(query, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchMatryoshka_10K(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_mat.csdb")
	db, err := Open(path, WithProvider(&mockProvider{dim: benchDim}), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	spec, _ := DefaultMatryoshkaSpec(benchDim)
	coll := db.Collection("bench", WithBitWidth(4), WithQuantizerSeed(benchSeed), WithMatryoshkaPrefixFunnel(spec, 6))
	rng := rand.New(rand.NewSource(benchSeed))
	entries := make([]BatchEntry, 10_000)
	for i := range entries {
		entries[i] = BatchEntry{ID: fmt.Sprintf("v%d", i), Vector: benchRandVec(rng, benchDim)}
	}
	if err := coll.PutBatch(entries); err != nil {
		b.Fatal(err)
	}
	query := benchRandVec(rand.New(rand.NewSource(benchSeed+1)), benchDim)
	if _, err := coll.SearchVector(query, 10); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchVector(query, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchMultiBM25F_10K(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_bm25.csdb")
	db, err := Open(path, WithProvider(&mockProvider{dim: benchDim}), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	coll := db.Collection("code", WithBitWidth(benchBits), WithAutoBM25())
	rng := rand.New(rand.NewSource(benchSeed))
	snippets := []string{
		"func parseHTTPRequest(req *http.Request) error { return decodeHeader(req) }",
		"func append_wal_batch(entries []Entry) error { return syncSegment() }",
		"class VectorIndexQuantizer { encodeMatrix(values) {} }",
		"async fn reconcile_raft_snapshot(term: u64, log_idx: u64) -> Result<()>",
		"def compute_bm25f_inverted_posting_scores(query_terms, postings):",
	}
	entries := make([]BatchEntry, 10_000)
	for i := range entries {
		entries[i] = BatchEntry{
			ID:       fmt.Sprintf("src/pkg_%d/file_%d.go", i%50, i),
			Text:     fmt.Sprintf("%s symbol_%d", snippets[i%len(snippets)], i),
			Vector:   benchRandVec(rng, benchDim),
			Metadata: map[string]string{"lang": "go", "bucket": fmt.Sprintf("b%02d", i%20)},
		}
	}
	if err := coll.PutBatch(entries); err != nil {
		b.Fatal(err)
	}
	queryVec := benchRandVec(rand.New(rand.NewSource(benchSeed+1)), benchDim)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchMulti(MultiQuery{
			Text:  "parseHTTPRequest symbol_4242",
			Dense: queryVec,
		}, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchFilteredRoaring_10K(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_roaring.csdb")
	db, err := Open(path, WithProvider(&mockProvider{dim: benchDim}), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	coll := db.Collection("bench", WithBitWidth(benchBits))
	rng := rand.New(rand.NewSource(benchSeed))
	entries := make([]BatchEntry, 10_000)
	for i := range entries {
		entries[i] = BatchEntry{
			ID:     fmt.Sprintf("v%d", i),
			Vector: benchRandVec(rng, benchDim),
			Metadata: map[string]string{
				"bucket": fmt.Sprintf("b%03d", i%100), // 1% selectivity
				"env":    []string{"prod", "staging", "dev", "canary"}[i%4],
			},
		}
	}
	if err := coll.PutBatch(entries); err != nil {
		b.Fatal(err)
	}
	query := benchRandVec(rand.New(rand.NewSource(benchSeed+1)), benchDim)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchVector(query, 10, Filter("bucket", "b007"), FilterNotEqual("env", "dev")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutText(b *testing.B) {
	db := benchOpenDB(b)
	coll := db.Collection("bench", WithBitWidth(benchBits))
	texts := []string{
		"the auth module uses webauthn passkeys",
		"database migrations are append only",
		"vector quantization reduces memory usage",
		"distributed systems need consensus",
		"the corkscrew rotation decorrelates coordinates",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		text := texts[i%len(texts)]
		if err := coll.Put(fmt.Sprintf("doc-%d", i), Entry{Text: text}); err != nil {
			b.Fatal(err)
		}
	}
}

func benchSearch(b *testing.B, n int) {
	db := benchOpenDB(b)
	coll := benchPopulate(b, db, n)
	rng := rand.New(rand.NewSource(benchSeed + 1))
	query := benchRandVec(rng, benchDim)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchVector(query, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearch1K(b *testing.B)   { benchSearch(b, 1_000) }
func BenchmarkSearch10K(b *testing.B)  { benchSearch(b, 10_000) }
func BenchmarkSearch100K(b *testing.B) { benchSearch(b, 100_000) }

func BenchmarkSearchParallel10K(b *testing.B) {
	db := benchOpenDB(b)
	coll := benchPopulate(b, db, 10_000)
	rng := rand.New(rand.NewSource(benchSeed + 1))
	query := benchRandVec(rng, benchDim)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := coll.SearchVector(query, 10); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSearchWithFilter10K(b *testing.B) {
	db := benchOpenDB(b)
	rng := rand.New(rand.NewSource(benchSeed))
	coll := db.Collection("bench", WithBitWidth(benchBits))
	sources := []string{"review", "design", "code", "test"}
	for i := 0; i < 10_000; i++ {
		vec := benchRandVec(rng, benchDim)
		meta := map[string]string{"source": sources[i%len(sources)]}
		if err := coll.PutVector(fmt.Sprintf("v%d", i), vec, WithMetadata(meta)); err != nil {
			b.Fatal(err)
		}
	}
	query := benchRandVec(rand.New(rand.NewSource(benchSeed+1)), benchDim)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.SearchVector(query, 10, Filter("source", "review")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHistory(b *testing.B) {
	db := benchOpenDB(b)
	coll := db.Collection("bench", WithBitWidth(benchBits))
	rng := rand.New(rand.NewSource(benchSeed))
	for i := 0; i < 100; i++ {
		if err := coll.PutVector("target", benchRandVec(rng, benchDim)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := coll.History("target"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenClose(b *testing.B) {
	// Populate a database, then benchmark Open + Close (snapshot + WAL recovery).
	path := filepath.Join(b.TempDir(), "lifecycle.csdb")
	provider := &mockProvider{dim: benchDim}
	db, err := Open(path, WithProvider(provider))
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(benchSeed))
	coll := db.Collection("bench", WithBitWidth(benchBits))
	for i := 0; i < 1000; i++ {
		if err := coll.PutVector(fmt.Sprintf("v%d", i), benchRandVec(rng, benchDim)); err != nil {
			b.Fatal(err)
		}
	}
	db.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db, err := Open(path, WithProvider(provider))
		if err != nil {
			b.Fatal(err)
		}
		db.Close()
	}
}
