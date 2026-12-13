package corkscrewdb

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type countingBatchProvider struct {
	dim        int
	batchCalls atomic.Int64
	singleCall atomic.Int64
}

func (p *countingBatchProvider) Dim() int     { return p.dim }
func (p *countingBatchProvider) Close() error { return nil }
func (p *countingBatchProvider) ProviderID() string {
	return fmt.Sprintf("counting-batch-%d", p.dim)
}
func (p *countingBatchProvider) Deterministic() bool { return true }

func (p *countingBatchProvider) encodeDeterministic(text string) []float32 {
	v := make([]float32, p.dim)
	var h uint64 = 14695981039346656037
	for i := 0; i < len(text); i++ {
		h ^= uint64(text[i])
		h *= 1099511628211
	}
	for i := 0; i < p.dim; i++ {
		h ^= h >> 12
		h ^= h << 25
		h ^= h >> 27
		x := h * 2685821657736338717
		v[i] = float32(int32(x%2000)-1000) / 1000.0
	}
	return v
}

func (p *countingBatchProvider) Encode(text string) ([]float32, error) {
	p.singleCall.Add(1)
	return p.encodeDeterministic(text), nil
}

func (p *countingBatchProvider) EncodeBatch(texts []string) ([][]float32, error) {
	p.batchCalls.Add(1)
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = p.encodeDeterministic(t)
	}
	return out, nil
}

func TestPutBatchSingleEncodeBatchAndWALDurability(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "batch.csdb")
	prov := &countingBatchProvider{dim: 64}
	db, err := Open(dir, WithProvider(prov), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	coll := db.Collection("docs", WithBitWidth(2), WithQuantizerSeed(42), WithAutoBM25())
	if coll.err != nil {
		t.Fatalf("collection: %v", coll.err)
	}

	entries := make([]BatchEntry, 64)
	for i := range entries {
		entries[i] = BatchEntry{
			ID:       fmt.Sprintf("doc-%03d", i),
			Text:     fmt.Sprintf("parseHTTPRequest handler_%d for service %d", i, i%4),
			Metadata: map[string]string{"lang": "go", "idx": fmt.Sprintf("%03d", i)},
		}
	}
	if err := coll.PutBatch(entries); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}
	if got := prov.batchCalls.Load(); got != 1 {
		t.Fatalf("EncodeBatch calls = %d, want 1", got)
	}
	if got := prov.singleCall.Load(); got != 0 {
		t.Fatalf("Encode calls = %d, want 0", got)
	}

	// Verify quantizer was cached and reused (not rebuilt on subsequent Put).
	coll.mu.RLock()
	cachedQ := coll.quantizer
	coll.mu.RUnlock()
	if cachedQ == nil {
		t.Fatal("expected collection quantizer to be cached after PutBatch")
	}
	if err := coll.Put("doc-extra", Entry{Text: "extra single put"}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	coll.mu.RLock()
	afterQ := coll.quantizer
	coll.mu.RUnlock()
	if afterQ != cachedQ {
		t.Fatal("expected Put to reuse cached *turboquant.IPQuantizer instance")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify all 65 entries persisted and autoBM25 survived.
	db2, err := Open(dir, WithProvider(prov))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	coll2 := db2.Collection("docs")
	if !coll2.AutoBM25Enabled() {
		t.Fatal("expected AutoBM25Enabled() == true after reopen")
	}
	hits, err := coll2.SearchBM25("handler_17", 5)
	if err != nil {
		t.Fatalf("SearchBM25: %v", err)
	}
	if len(hits) == 0 || hits[0].ID != "doc-017" {
		t.Fatalf("SearchBM25(handler_17) = %+v, want top doc-017", hits)
	}
}

func TestPutBatchValidationAtomic(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "atomic.csdb"), WithProvider(&countingBatchProvider{dim: 16}))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	coll := db.Collection("docs", WithBitWidth(2))

	err = coll.PutBatch([]BatchEntry{
		{ID: "ok-1", Text: "valid text"},
		{ID: "   ", Text: "invalid empty id"},
	})
	if err == nil {
		t.Fatal("expected error for blank id in PutBatch")
	}
	// Ensure ok-1 was NOT partially written.
	hist, err := coll.History("ok-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 0 {
		t.Fatalf("expected zero partial writes on validation error, got %d versions", len(hist))
	}
}

func TestTokenizeCodeAware(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"parseHTTPRequest", []string{"parsehttprequest", "parse", "http", "request"}},
		{"bm25_index", []string{"bm25_index", "bm25", "index"}},
		{"getUserID2", []string{"getuserid2", "get", "user", "id2"}},
		{"v2Encoder", []string{"v2encoder", "v2", "encoder"}},
		{"http.ServeMux/handleSearch", []string{"http", "servemux", "serve", "mux", "handlesearch", "handle", "search"}},
	}
	for _, tc := range cases {
		got := TokenizeCodeAware(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("TokenizeCodeAware(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestAutoBM25HybridSearchAndViews(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bm25.csdb")
	db, err := Open(dir, WithProvider(&countingBatchProvider{dim: 32}))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	coll := db.Collection("code", WithBitWidth(2), WithAutoBM25())
	if err := coll.PutBatch([]BatchEntry{
		{
			ID:       "pkg/http/router.go",
			Text:     "func parseHTTPRequest(req *http.Request) error { return decodeHeader(req) }",
			Metadata: map[string]string{"lang": "go", "symbol": "parseHTTPRequest"},
		},
		{
			ID:       "pkg/db/wal.go",
			Text:     "func append_wal_batch(entries []Entry) error { return syncSegment() }",
			Metadata: map[string]string{"lang": "go", "symbol": "append_wal_batch"},
		},
		{
			ID:       "pkg/ui/theme.ts",
			Text:     "export function renderDarkThemePalette(colors: string[]) {}",
			Metadata: map[string]string{"lang": "ts", "symbol": "renderDarkThemePalette"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Code-aware sub-token query matches camelCase and snake_case symbols cleanly.
	res, err := coll.SearchMulti(MultiQuery{Text: "http request decode"}, 3)
	if err != nil {
		t.Fatalf("SearchMulti: %v", err)
	}
	if len(res) == 0 || res[0].ID != "pkg/http/router.go" {
		t.Fatalf("hybrid top = %+v, want pkg/http/router.go", res)
	}

	// Filter pushdown on BM25 + dense hybrid.
	resFiltered, err := coll.SearchMulti(MultiQuery{
		Text:    "wal batch",
		Filters: []FilterOption{Filter("lang", "go")},
	}, 3)
	if err != nil {
		t.Fatalf("SearchMulti filtered: %v", err)
	}
	if len(resFiltered) == 0 || resFiltered[0].ID != "pkg/db/wal.go" {
		t.Fatalf("filtered hybrid top = %+v, want pkg/db/wal.go", resFiltered)
	}

	// Capture point-in-time clock, then delete pkg/http/router.go and verify At() view still finds it.
	hist, err := coll.History("pkg/http/router.go")
	if err != nil || len(hist) == 0 {
		t.Fatalf("history: %v", err)
	}
	hlcBeforeDelete := hist[len(hist)-1].LamportClock
	if err := coll.Delete("pkg/http/router.go"); err != nil {
		t.Fatal(err)
	}

	afterDel, err := coll.SearchBM25("parseHTTPRequest", 5)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range afterDel {
		if r.ID == "pkg/http/router.go" {
			t.Fatalf("deleted doc still returned by SearchBM25: %+v", afterDel)
		}
	}

	viewRes, err := coll.At(hlcBeforeDelete).SearchMulti(MultiQuery{Text: "parseHTTPRequest"}, 3)
	if err != nil {
		t.Fatalf("view SearchMulti: %v", err)
	}
	if len(viewRes) == 0 || viewRes[0].ID != "pkg/http/router.go" {
		t.Fatalf("view SearchMulti top = %+v, want pkg/http/router.go", viewRes)
	}
}

func TestRoaringBitsetFiltersFlatAndHNSW(t *testing.T) {
	dim := 32
	rng := rand.New(rand.NewSource(777))

	for _, idxType := range []IndexType{IndexFlat, IndexHNSW} {
		name := "flat"
		if idxType == IndexHNSW {
			name = "hnsw"
		}
		t.Run(name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), name+".csdb"), WithProvider(nil), WithWALSyncMode(WALSyncOnRotate))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			coll := db.Collection("items", WithBitWidth(2), WithQuantizerSeed(11), WithIndexType(idxType))

			n := 300
			entries := make([]BatchEntry, n)
			envs := []string{"prod", "staging", "dev", "canary"}
			for i := 0; i < n; i++ {
				vec := make([]float32, dim)
				for j := range vec {
					vec[j] = rng.Float32()*2 - 1
				}
				entries[i] = BatchEntry{
					ID:     fmt.Sprintf("item-%03d", i),
					Vector: vec,
					Metadata: map[string]string{
						"env":  envs[i%len(envs)],
						"path": fmt.Sprintf("svc/%s/mod_%02d", envs[i%len(envs)], i%20),
						"date": fmt.Sprintf("2026-%02d-%02d", 1+(i%12), 1+(i%28)),
						"rare": fmt.Sprintf("bucket_%03d", i%100), // 1% selectivity -> triggers HNSW bitset fallback
					},
				}
			}
			if err := coll.PutBatch(entries); err != nil {
				t.Fatal(err)
			}
			// Delete a few entries to exercise bitset removal / swap-remove / tombstones.
			for i := 0; i < 20; i += 4 {
				if err := coll.Delete(fmt.Sprintf("item-%03d", i)); err != nil {
					t.Fatal(err)
				}
			}

			query := make([]float32, dim)
			query[0] = 1.0

			filterCases := []struct {
				label   string
				filters []FilterOption
			}{
				{"eq", []FilterOption{Filter("env", "prod")}},
				{"neq", []FilterOption{FilterNotEqual("env", "dev")}},
				{"in", []FilterOption{FilterIn("env", "prod", "canary")}},
				{"prefix", []FilterOption{FilterPrefix("path", "svc/staging/")}},
				{"range_closed", []FilterOption{FilterRange("date", "2026-03-01", "2026-06-30")}},
				{"range_open_min", []FilterOption{FilterRange("date", "", "2026-02-28")}},
				{"range_open_max", []FilterOption{FilterRange("date", "2026-11-01", "")}},
				{"low_selectivity", []FilterOption{Filter("rare", "bucket_007")}},
				{"compound", []FilterOption{
					FilterIn("env", "prod", "staging"),
					FilterNotEqual("rare", "bucket_001"),
					FilterRange("date", "2026-01-01", "2026-08-31"),
				}},
			}

			for _, fc := range filterCases {
				t.Run(fc.label, func(t *testing.T) {
					res, err := coll.SearchVector(query, 10, fc.filters...)
					if err != nil {
						t.Fatalf("SearchVector(%s): %v", fc.label, err)
					}
					if len(res) == 0 {
						t.Fatalf("SearchVector(%s) returned 0 results", fc.label)
					}
					for _, r := range res {
						if !matchesFilters(r.Metadata, fc.filters) {
							t.Fatalf("result %s metadata %v violated filters %s", r.ID, r.Metadata, fc.label)
						}
					}
				})
			}

			// Disjoint filter returns empty immediately.
			empty, err := coll.SearchVector(query, 10, Filter("env", "prod"), FilterNotEqual("env", "prod"))
			if err != nil {
				t.Fatal(err)
			}
			if len(empty) != 0 {
				t.Fatalf("contradictory filter returned %d hits, want 0", len(empty))
			}
		})
	}
}

func TestIncrementalHNSWWALCatchup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inc_hnsw.csdb")
	dim := 16
	rng := rand.New(rand.NewSource(909))

	// 1. Create HNSW collection, populate 120 vectors, Close cleanly (writes snapshot + .tqi + graph.hnsw).
	db, err := Open(dir, WithProvider(nil))
	if err != nil {
		t.Fatal(err)
	}
	coll := db.Collection("hnsw", WithBitWidth(2), WithQuantizerSeed(55), WithIndexType(IndexHNSW))
	baseEntries := make([]BatchEntry, 120)
	for i := range baseEntries {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()*2 - 1
		}
		baseEntries[i] = BatchEntry{ID: fmt.Sprintf("base-%03d", i), Vector: v}
	}
	if err := coll.PutBatch(baseEntries); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Reopen, apply WAL tail mutations (add, update, delete), and simulate crash
	//    (close WAL without calling db.Close so snapshot + graph.hnsw stay at snapshotMax!).
	dbCrash, err := Open(dir, WithProvider(nil))
	if err != nil {
		t.Fatal(err)
	}
	cCrash := dbCrash.Collection("hnsw")
	newVec := make([]float32, dim)
	newVec[0] = 10.0
	if err := cCrash.PutVector("tail-added", newVec); err != nil {
		t.Fatal(err)
	}
	updVec := make([]float32, dim)
	updVec[1] = 10.0
	if err := cCrash.PutVector("base-005", updVec); err != nil {
		t.Fatal(err)
	}
	if err := cCrash.Delete("base-010"); err != nil {
		t.Fatal(err)
	}
	// Close WAL directly without persisting a new snapshot/graph cache (simulates crash).
	if err := cCrash.wal.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate the OS releasing the crashed process's directory flock on exit.
	if dbCrash.lock != nil {
		if err := dbCrash.lock.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// 3. Reopen and verify incremental WAL catch-up ADOPTS graph.hnsw instead of rebuilding!
	adopted, rebuilt := 0, 0
	cacheAdoptHook = func() { adopted++ }
	cacheRebuildHook = func() { rebuilt++ }
	defer func() { cacheAdoptHook, cacheRebuildHook = nil, nil }()

	dbRecovered, err := Open(dir, WithProvider(nil))
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer dbRecovered.Close()

	if adopted != 1 || rebuilt != 0 {
		t.Fatalf("incremental HNSW catch-up: adopted=%d rebuilt=%d, want adopted=1 rebuilt=0", adopted, rebuilt)
	}

	cRec := dbRecovered.Collection("hnsw")
	// Added vector must be top-1 for newVec.
	resAdd, err := cRec.SearchVector(newVec, 3)
	if err != nil || len(resAdd) == 0 || resAdd[0].ID != "tail-added" {
		t.Fatalf("search tail-added = %+v, err=%v", resAdd, err)
	}
	// Updated vector must be top-1 for updVec.
	resUpd, err := cRec.SearchVector(updVec, 3)
	if err != nil || len(resUpd) == 0 || resUpd[0].ID != "base-005" {
		t.Fatalf("search updated base-005 = %+v, err=%v", resUpd, err)
	}
	// Deleted vector must NOT appear in results.
	resDel, err := cRec.SearchVector(baseEntries[10].Vector, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range resDel {
		if r.ID == "base-010" {
			t.Fatalf("deleted base-010 resurrected after incremental HNSW catch-up")
		}
	}
}

func TestHNSWConcurrentSearchVisitedPoolRace(t *testing.T) {
	dim := 32
	rng := rand.New(rand.NewSource(1234))
	db, err := Open(filepath.Join(t.TempDir(), "race_hnsw.csdb"), WithProvider(nil), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	coll := db.Collection("hnsw", WithBitWidth(2), WithQuantizerSeed(7), WithIndexType(IndexHNSW))

	entries := make([]BatchEntry, 200)
	for i := range entries {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()*2 - 1
		}
		entries[i] = BatchEntry{ID: fmt.Sprintf("n-%03d", i), Vector: v}
	}
	if err := coll.PutBatch(entries); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			q := make([]float32, dim)
			for iter := 0; iter < 25; iter++ {
				for j := range q {
					q[j] = r.Float32()*2 - 1
				}
				hits, err := coll.SearchVector(q, 5)
				if err != nil || len(hits) != 5 {
					t.Errorf("concurrent HNSW search failed: len=%d err=%v", len(hits), err)
					return
				}
			}
		}(int64(g + 100))
	}
	wg.Wait()
}

func TestWithAutoGPUScorerFallback(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "autogpu.csdb"), WithProvider(nil), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	coll := db.Collection("vecs", WithBitWidth(2), WithQuantizerSeed(9), WithAutoGPUScorer())
	if coll.err != nil {
		t.Fatal(coll.err)
	}
	entries := make([]BatchEntry, 32)
	for i := range entries {
		v := make([]float32, 16)
		v[i%16] = float32(i + 1)
		entries[i] = BatchEntry{ID: fmt.Sprintf("v-%02d", i), Vector: v}
	}
	if err := coll.PutBatch(entries); err != nil {
		t.Fatal(err)
	}
	q := make([]float32, 16)
	q[0] = 1
	// Run twice: first call probes GPU and falls back cleanly; second call hits fast CPU path directly.
	for attempt := 0; attempt < 2; attempt++ {
		hits, err := coll.SearchVector(q, 5)
		if err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
		if len(hits) != 5 {
			t.Fatalf("attempt %d: len=%d want 5", attempt, len(hits))
		}
		if !strings.HasPrefix(hits[0].ID, "v-") {
			t.Fatalf("unexpected hit: %+v", hits[0])
		}
	}
	_ = os.RemoveAll(t.TempDir())
}

func TestMatryoshkaPrefixFunnelAndFastScan(t *testing.T) {
	dim := 384
	spec, ok := DefaultMatryoshkaSpec(dim)
	if !ok {
		t.Fatal("DefaultMatryoshkaSpec(384) = false")
	}

	db, err := Open(filepath.Join(t.TempDir(), "matryoshka.csdb"), WithProvider(nil), WithWALSyncMode(WALSyncOnRotate))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	coll := db.Collection("mat", WithBitWidth(4), WithQuantizerSeed(77), WithMatryoshkaPrefixFunnel(spec, 6))
	if coll.err != nil {
		t.Fatal(coll.err)
	}

	rng := rand.New(rand.NewSource(4242))
	n := 400
	entries := make([]BatchEntry, n)
	var targetVec []float32
	for i := 0; i < n; i++ {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()*2 - 1
		}
		if i == 137 {
			// Make entry 137 strongly aligned with query across B0 and full dim.
			for j := 0; j < dim; j++ {
				v[j] = 1.0
			}
			targetVec = v
		}
		entries[i] = BatchEntry{
			ID:       fmt.Sprintf("m-%03d", i),
			Vector:   v,
			Metadata: map[string]string{"grp": fmt.Sprintf("g%d", i%4)},
		}
	}
	if err := coll.PutBatch(entries); err != nil {
		t.Fatal(err)
	}

	// Full 384d two-stage Matryoshka funnel (B0 -> B1..Bm).
	hitsFull, err := coll.SearchVector(targetVec, 5)
	if err != nil {
		t.Fatalf("SearchVector Matryoshka: %v", err)
	}
	if len(hitsFull) != 5 || hitsFull[0].ID != "m-137" {
		t.Fatalf("Matryoshka full top = %+v, want m-137", hitsFull)
	}

	// Prefix 64d query (B0 only) via SearchPrefixVector.
	hitsB0, err := coll.SearchPrefixVector(targetVec[:64], 5)
	if err != nil {
		t.Fatalf("SearchPrefixVector(64d): %v", err)
	}
	if len(hitsB0) != 5 || hitsB0[0].ID != "m-137" {
		t.Fatalf("Matryoshka 64d prefix top = %+v, want m-137", hitsB0)
	}

	// Filtered Matryoshka query (m-137 has grp=g1 because 137%4 == 1).
	hitsFilt, err := coll.SearchPrefixVector(targetVec[:128], 5, Filter("grp", "g1"))
	if err != nil {
		t.Fatalf("SearchPrefixVector(128d, filtered): %v", err)
	}
	if len(hitsFilt) == 0 || hitsFilt[0].ID != "m-137" {
		t.Fatalf("Matryoshka filtered top = %+v, want m-137", hitsFilt)
	}
	for _, h := range hitsFilt {
		if h.Metadata["grp"] != "g1" {
			t.Fatalf("filtered Matryoshka result violated filter: %+v", h)
		}
	}

	// Standard FastScan b=4 flat collection (n >= 256 exercises AVX2 FastScan ADC).
	fsColl := db.Collection("fs_b4", WithBitWidth(4), WithQuantizerSeed(77))
	if err := fsColl.PutBatch(entries); err != nil {
		t.Fatal(err)
	}
	hitsFS, err := fsColl.SearchVector(targetVec, 5)
	if err != nil {
		t.Fatalf("FastScan b=4 SearchVector: %v", err)
	}
	if len(hitsFS) != 5 || hitsFS[0].ID != "m-137" {
		t.Fatalf("FastScan b=4 top = %+v, want m-137", hitsFS)
	}
}
