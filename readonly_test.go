package corkscrewdb

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// seedReadOnlyTestDB creates a database with one AutoBM25 collection and a
// few text documents, closes it (persisting a snapshot), and returns the path.
func seedReadOnlyTestDB(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ro.csdb")
	db, err := Open(dir, WithProvider(&mockProvider{dim: 16}))
	require.NoError(t, err)

	coll := db.Collection("docs", WithBitWidth(4), WithAutoBM25())
	require.NoError(t, coll.Err())
	require.NoError(t, coll.Put("doc-golang", Entry{
		Text:     "golang concurrency patterns goroutines channels workers",
		Metadata: map[string]string{"topic": "go"},
	}))
	require.NoError(t, coll.Put("doc-python", Entry{
		Text:     "python data pipelines pandas transformations dataframe",
		Metadata: map[string]string{"topic": "python"},
	}))
	require.NoError(t, coll.Put("doc-rust", Entry{
		Text:     "rust ownership borrowing memory safety lifetimes",
		Metadata: map[string]string{"topic": "rust"},
	}))
	require.NoError(t, db.Close())
	return dir
}

func openReadOnlyTestDB(dir string) (*DB, error) {
	return OpenReadOnly(dir, WithProvider(&mockProvider{dim: 16}))
}

// checkReadOnlyTestDB exercises the read paths a read-only handle must serve.
// It returns an error instead of failing a test so it is safe to call from
// goroutines.
func checkReadOnlyTestDB(db *DB) error {
	coll := db.Collection("docs")
	if err := coll.Err(); err != nil {
		return fmt.Errorf("Collection(docs).Err: %w", err)
	}

	hits, err := coll.Search("golang concurrency", 3)
	if err != nil {
		return fmt.Errorf("Search: %w", err)
	}
	if len(hits) == 0 {
		return errors.New("Search: no hits")
	}

	hits, err = coll.SearchBM25("golang", 3)
	if err != nil {
		return fmt.Errorf("SearchBM25: %w", err)
	}
	if len(hits) == 0 {
		return errors.New("SearchBM25: no hits")
	}
	found := false
	for _, h := range hits {
		if h.ID == "doc-golang" {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("SearchBM25(golang): doc-golang not in hits %v", hits)
	}

	hits, err = coll.SearchMulti(MultiQuery{Text: "golang concurrency patterns"}, 3)
	if err != nil {
		return fmt.Errorf("SearchMulti: %w", err)
	}
	if len(hits) == 0 {
		return errors.New("SearchMulti: no hits")
	}

	info, err := db.RemoteInfo()
	if err != nil {
		return fmt.Errorf("RemoteInfo: %w", err)
	}
	found = false
	for _, c := range info.Collections {
		if c.Name == "docs" {
			found = true
			if c.BitWidth != 4 {
				return fmt.Errorf("RemoteInfo: docs bit width = %d, want 4", c.BitWidth)
			}
		}
	}
	if !found {
		return fmt.Errorf("RemoteInfo: docs not in collections %v", info.Collections)
	}
	return nil
}

func TestReadOnlyConcurrentHandles(t *testing.T) {
	dir := seedReadOnlyTestDB(t)

	// At least three read-only handles held simultaneously.
	const handles = 4
	dbs := make([]*DB, 0, handles)
	for i := 0; i < handles; i++ {
		db, err := openReadOnlyTestDB(dir)
		require.NoError(t, err, "OpenReadOnly handle %d", i)
		require.NotNil(t, db)
		dbs = append(dbs, db)
	}
	defer func() {
		for _, db := range dbs {
			require.NoError(t, db.Close())
		}
	}()

	// Each handle serves reads...
	for i, db := range dbs {
		require.NoError(t, checkReadOnlyTestDB(db), "handle %d", i)
	}

	// ...including concurrently.
	var wg sync.WaitGroup
	errs := make(chan error, handles*3)
	for i, db := range dbs {
		for j := 0; j < 3; j++ {
			wg.Add(1)
			go func(i int, db *DB) {
				defer wg.Done()
				if err := checkReadOnlyTestDB(db); err != nil {
					errs <- fmt.Errorf("handle %d: %w", i, err)
				}
			}(i, db)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestReadOnlyFileLockExclusivity(t *testing.T) {
	dir := seedReadOnlyTestDB(t)

	// While a read-only handle is held, an exclusive Open must fail...
	ro, err := openReadOnlyTestDB(dir)
	require.NoError(t, err)

	// ...but a second read-only handle may be held alongside it (shared lock).
	roSecond, err := openReadOnlyTestDB(dir)
	require.NoError(t, err, "second concurrent OpenReadOnly")
	require.NoError(t, roSecond.Close())

	writer, err := Open(dir, WithProvider(&mockProvider{dim: 16}))
	if writer != nil {
		defer func() { _ = writer.Close() }()
	}
	require.True(t, errors.Is(err, ErrDatabaseLocked),
		"Open while OpenReadOnly held: err = %v, want ErrDatabaseLocked", err)

	// After closing the read-only handle, exclusive Open succeeds.
	require.NoError(t, ro.Close())
	writer, err = Open(dir, WithProvider(&mockProvider{dim: 16}))
	require.NoError(t, err, "Open after OpenReadOnly closed")

	// While the exclusive handle is held, OpenReadOnly must fail.
	ro2, err := openReadOnlyTestDB(dir)
	if ro2 != nil {
		defer func() { _ = ro2.Close() }()
	}
	require.True(t, errors.Is(err, ErrDatabaseLocked),
		"OpenReadOnly while Open held: err = %v, want ErrDatabaseLocked", err)

	// After closing the writer, OpenReadOnly succeeds again.
	require.NoError(t, writer.Close())
	ro3, err := openReadOnlyTestDB(dir)
	require.NoError(t, err, "OpenReadOnly after Open closed")
	require.NoError(t, checkReadOnlyTestDB(ro3))
	require.NoError(t, ro3.Close())
}

func TestReadOnlyManifestUntouchedAndMissing(t *testing.T) {
	dir := seedReadOnlyTestDB(t)
	manifestPath := filepath.Join(dir, "manifest.json")

	beforeBytes, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	beforeInfo, err := os.Stat(manifestPath)
	require.NoError(t, err)

	db, err := openReadOnlyTestDB(dir)
	require.NoError(t, err)
	require.NoError(t, checkReadOnlyTestDB(db))
	// Even attempted mutations must not rewrite the manifest.
	_ = db.Collection("docs").Put("sneaky", Entry{Text: "sneaky document"})
	require.NoError(t, db.Close())

	afterBytes, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	require.True(t, bytes.Equal(beforeBytes, afterBytes), "manifest.json contents changed under OpenReadOnly")
	afterInfo, err := os.Stat(manifestPath)
	require.NoError(t, err)
	require.True(t, beforeInfo.ModTime().Equal(afterInfo.ModTime()),
		"manifest.json mtime changed: before %v after %v", beforeInfo.ModTime(), afterInfo.ModTime())
	require.Equal(t, beforeInfo.Size(), afterInfo.Size())

	// Missing database: nonexistent directory.
	missing := filepath.Join(t.TempDir(), "does-not-exist.csdb")
	_, err = openReadOnlyTestDB(missing)
	require.Error(t, err)
	require.True(t, errors.Is(err, os.ErrNotExist),
		"OpenReadOnly(missing): err = %v, want wrap os.ErrNotExist", err)
	_, statErr := os.Stat(missing)
	require.True(t, os.IsNotExist(statErr), "OpenReadOnly created missing directory %q", missing)

	// Missing manifest: existing but empty directory.
	empty := filepath.Join(t.TempDir(), "empty.csdb")
	require.NoError(t, os.MkdirAll(empty, 0o755))
	_, err = openReadOnlyTestDB(empty)
	require.Error(t, err)
	require.True(t, errors.Is(err, os.ErrNotExist),
		"OpenReadOnly(no manifest): err = %v, want wrap os.ErrNotExist", err)
	entries, err := os.ReadDir(empty)
	require.NoError(t, err)
	require.Empty(t, entries, "OpenReadOnly on manifest-less dir created files: %v", entries)

	// Empty path is rejected outright.
	_, err = OpenReadOnly("")
	require.Error(t, err)
}

func TestReadOnlyMutationsRejected(t *testing.T) {
	dir := seedReadOnlyTestDB(t)

	db, err := openReadOnlyTestDB(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	coll := db.Collection("docs")
	require.NoError(t, coll.Err())

	// Every mutation entry point must fail with ErrReadOnly.
	require.True(t, errors.Is(coll.Put("new-doc", Entry{Text: "brand new document"}), ErrReadOnly),
		"Put: want ErrReadOnly")
	require.True(t, errors.Is(coll.PutBatch([]BatchEntry{{ID: "batch-doc", Text: "batched document"}}), ErrReadOnly),
		"PutBatch: want ErrReadOnly")
	require.True(t, errors.Is(coll.PutVector("vec-doc", make([]float32, 16)), ErrReadOnly),
		"PutVector: want ErrReadOnly")
	require.True(t, errors.Is(coll.Delete("doc-golang"), ErrReadOnly),
		"Delete: want ErrReadOnly")
	require.True(t, errors.Is(db.DropCollection("docs"), ErrReadOnly),
		"DropCollection: want ErrReadOnly")
	require.True(t, errors.Is(coll.RebuildIndex(IndexHNSW), ErrReadOnly),
		"RebuildIndex(HNSW): want ErrReadOnly")
	require.True(t, errors.Is(coll.RebuildIndex(IndexFlat), ErrReadOnly),
		"RebuildIndex(Flat): want ErrReadOnly")
	require.True(t, errors.Is(coll.ReQuantize(2, 42), ErrReadOnly),
		"ReQuantize: want ErrReadOnly")

	// Creating a new collection is a mutation too: it must surface ErrReadOnly
	// via Err(), and must not materialize the collection.
	newColl := db.Collection("newcoll")
	require.True(t, errors.Is(newColl.Err(), ErrReadOnly),
		"Collection(newcoll).Err() = %v, want ErrReadOnly", newColl.Err())
	require.True(t, errors.Is(newColl.Put("x", Entry{Text: "x document"}), ErrReadOnly),
		"newcoll.Put: want ErrReadOnly")

	// Nothing above disturbed the existing data: reads still work, the
	// collection still exists, and "newcoll" was never created.
	require.NoError(t, checkReadOnlyTestDB(db))

	info, err := db.RemoteInfo()
	require.NoError(t, err)
	names := make([]string, 0, len(info.Collections))
	for _, c := range info.Collections {
		names = append(names, c.Name)
	}
	require.Contains(t, names, "docs")
	require.NotContains(t, names, "newcoll")

	require.NoError(t, db.Close())

	// Reopen read-write: seeded docs survive and the rejected writes are absent.
	rw, err := Open(dir, WithProvider(&mockProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { _ = rw.Close() }()

	info, err = rw.RemoteInfo()
	require.NoError(t, err)
	for _, c := range info.Collections {
		require.NotEqual(t, "newcoll", c.Name)
	}
	hits, err := rw.Collection("docs").SearchBM25("golang", 5)
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	require.Equal(t, "doc-golang", hits[0].ID)
}

func TestReadOnlyColdRawPermissionsAndGetRaw(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ro-perms.csdb")
	rw, err := Open(dir, WithProvider(&mockProvider{dim: 16}))
	require.NoError(t, err)

	// Default coldRaw collection with exact rerank enabled (exercises rawstore.Get).
	coll := rw.Collection("docs", WithBitWidth(4), WithAutoBM25(), WithRerank(4))
	require.NoError(t, coll.Err())
	require.NoError(t, coll.Put("doc-golang", Entry{
		Text:     "golang concurrency patterns goroutines channels workers",
		Metadata: map[string]string{"topic": "go"},
	}))
	require.NoError(t, coll.Put("doc-python", Entry{
		Text:     "python data pipelines pandas transformations dataframe",
		Metadata: map[string]string{"topic": "python"},
	}))

	// Second coldRaw collection whose raw/ directory is removed before OpenReadOnly.
	emptyRawColl := rw.Collection("emptyraw", WithBitWidth(4))
	require.NoError(t, emptyRawColl.Err())
	require.NoError(t, rw.Close())

	removedRawDir := filepath.Join(dir, "collections", "emptyraw", "raw")
	require.NoError(t, os.RemoveAll(removedRawDir))

	// Lock down permissions across the DB tree (files 0444, dirs bottom-up 0555)
	// to prove OpenReadOnly performs zero writes or directory creations.
	if os.Geteuid() != 0 {
		var files []string
		var dirs []string
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				dirs = append(dirs, p)
			} else {
				files = append(files, p)
			}
			return nil
		})
		require.NoError(t, err)

		for _, f := range files {
			require.NoError(t, os.Chmod(f, 0o444))
		}
		for i := len(dirs) - 1; i >= 0; i-- {
			require.NoError(t, os.Chmod(dirs[i], 0o555))
		}
		t.Cleanup(func() {
			for _, d := range dirs {
				_ = os.Chmod(d, 0o755)
			}
			for _, f := range files {
				_ = os.Chmod(f, 0o644)
			}
		})
	}

	ro, err := OpenReadOnly(dir, WithProvider(&mockProvider{dim: 16}))
	require.NoError(t, err)
	defer func() { require.NoError(t, ro.Close()) }()

	roDocs := ro.Collection("docs")
	require.NoError(t, roDocs.Err())

	hits, err := roDocs.Search("golang concurrency", 2)
	require.NoError(t, err)
	require.NotEmpty(t, hits)

	hits, err = roDocs.SearchBM25("golang", 2)
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	require.Equal(t, "doc-golang", hits[0].ID)

	hits, err = roDocs.SearchMulti(MultiQuery{Text: "golang concurrency"}, 2)
	require.NoError(t, err)
	require.NotEmpty(t, hits)

	hist, err := roDocs.History("doc-golang")
	require.NoError(t, err)
	require.Len(t, hist, 1)

	require.NoError(t, ro.Close())

	_, statErr := os.Stat(removedRawDir)
	require.True(t, os.IsNotExist(statErr), "OpenReadOnly recreated missing raw dir %q: %v", removedRawDir, statErr)
}

func TestReadOnlyRebalanceReplicateAndGRPCMutationsRejected(t *testing.T) {
	dir := seedReadOnlyTestDB(t)

	ro, err := openReadOnlyTestDB(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, ro.Close()) }()

	coll := ro.Collection("docs")
	require.NoError(t, coll.Err())

	_, err = coll.PutCodeFile("main.go", []byte("package main\nfunc hello() {}\n"), nil)
	require.True(t, errors.Is(err, ErrReadOnly), "PutCodeFile: err=%v, want ErrReadOnly", err)

	err = coll.PutMultiVector("mv-1", MultiVectorEntry{
		Text:     "parent",
		Children: []MultiVectorChild{{ID: "c1", Vector: make([]float32, 16)}},
	})
	require.True(t, errors.Is(err, ErrReadOnly), "PutMultiVector: err=%v, want ErrReadOnly", err)

	shard := ShardAssignment{ID: "s0", Owner: LocalShardOwner, Start: 0, End: ^uint64(0)}
	require.True(t, errors.Is(ro.RebalanceShards(shard), ErrReadOnly), "RebalanceShards: want ErrReadOnly")
	require.True(t, errors.Is(ro.OrchestrateRebalance(shard), ErrReadOnly), "OrchestrateRebalance: want ErrReadOnly")
	require.True(t, errors.Is(ro.ForceAbortRebalance(1), ErrReadOnly), "ForceAbortRebalance: want ErrReadOnly")

	_, err = NewDBApplier(ro)
	require.True(t, errors.Is(err, ErrReadOnly), "NewDBApplier: err=%v, want ErrReadOnly", err)

	// Serve the read-only DB over gRPC and verify reads succeed while mutations reject with ErrReadOnly.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- ro.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-serveErrCh
	})

	client, err := Connect(ln.Addr().String())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	require.NoError(t, checkReadOnlyTestDB(client))

	remoteDocs := client.Collection("docs")
	require.NoError(t, remoteDocs.Err())

	require.True(t, errors.Is(remoteDocs.Put("grpc-doc", Entry{Text: "hello"}), ErrReadOnly),
		"gRPC Put: want ErrReadOnly")
	require.True(t, errors.Is(remoteDocs.PutBatch([]BatchEntry{{ID: "grpc-batch", Text: "hello"}}), ErrReadOnly),
		"gRPC PutBatch: want ErrReadOnly")
	require.True(t, errors.Is(remoteDocs.PutVector("grpc-vec", make([]float32, 16)), ErrReadOnly),
		"gRPC PutVector: want ErrReadOnly")
	require.True(t, errors.Is(remoteDocs.Delete("doc-golang"), ErrReadOnly),
		"gRPC Delete: want ErrReadOnly")
	require.True(t, errors.Is(client.DropCollection("docs"), ErrReadOnly),
		"gRPC DropCollection: want ErrReadOnly")

	remoteNew := client.Collection("grpc-newcoll")
	require.True(t, errors.Is(remoteNew.Err(), ErrReadOnly),
		"gRPC Collection(newcoll).Err() = %v, want ErrReadOnly", remoteNew.Err())
}
