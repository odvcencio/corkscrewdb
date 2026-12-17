package offload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestFSBackendPushListPullDelete(t *testing.T) {
	root := t.TempDir()
	b := NewFSBackend(root)

	data := []byte("hello cold storage")
	if err := b.Push("wal/000001.wal", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}

	keys, err := b.List("wal/000001.wal")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != "wal/000001.wal" {
		t.Fatalf("keys = %v, want [wal/000001.wal]", keys)
	}

	var buf bytes.Buffer
	if err := b.Pull("wal/000001.wal", &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "hello cold storage" {
		t.Fatalf("pulled = %q", buf.String())
	}

	if err := b.Delete("wal/000001.wal"); err != nil {
		t.Fatal(err)
	}
	keys, err = b.List("wal/000001.wal")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 0 {
		t.Fatalf("keys after delete = %v", keys)
	}
}

func TestManagerPushNow(t *testing.T) {
	dbDir := t.TempDir()
	coldDir := t.TempDir()

	// Create a fake collection with WAL segments and a snapshot.
	walDir := filepath.Join(dbDir, "collections", "docs", "wal")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Sealed segment.
	if err := os.WriteFile(filepath.Join(walDir, "000001.wal"), []byte("sealed"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Active segment (should NOT be pushed).
	if err := os.WriteFile(filepath.Join(walDir, "000002.wal"), []byte("active"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Snapshot.
	collDir := filepath.Join(dbDir, "collections", "docs")
	if err := os.WriteFile(filepath.Join(collDir, "snapshot-00042.csdb"), []byte("snap"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(Config{
		Backend: NewFSBackend(coldDir),
		DBPath:  dbDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}

	// Check sealed WAL was pushed.
	data, err := os.ReadFile(filepath.Join(coldDir, "collections", "docs", "wal", "000001.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "sealed" {
		t.Fatalf("sealed content = %q", string(data))
	}

	// Check active WAL was NOT pushed.
	if _, err := os.Stat(filepath.Join(coldDir, "collections", "docs", "wal", "000002.wal")); !os.IsNotExist(err) {
		t.Fatal("active WAL segment should not be pushed")
	}

	// Check snapshot was pushed.
	data, err = os.ReadFile(filepath.Join(coldDir, "collections", "docs", "snapshot-00042.csdb"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "snap" {
		t.Fatalf("snapshot content = %q", string(data))
	}
}

func TestManagerIdempotent(t *testing.T) {
	dbDir := t.TempDir()
	coldDir := t.TempDir()

	walDir := filepath.Join(dbDir, "collections", "docs", "wal")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "000001.wal"), []byte("sealed"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "000002.wal"), []byte("active"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(Config{
		Backend: NewFSBackend(coldDir),
		DBPath:  dbDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	// Second push should be a no-op.
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
}

func TestManagerRequiresConfig(t *testing.T) {
	if _, err := NewManager(Config{}); err == nil {
		t.Fatal("expected error for empty config")
	}
	if _, err := NewManager(Config{Backend: NewFSBackend(".")}); err == nil {
		t.Fatal("expected error for missing db path")
	}
}

// ---- hardening, encryption, HEAD dedup, manifest, prune, stats ----

// recordedWrites captures PUT / multipart-initiate headers from a fake server.
type recordedWrites struct {
	mu    sync.Mutex
	puts  []http.Header
	inits []http.Header
}

// recordingHandler forwards every request to inner while recording write
// request headers.
type recordingHandler struct {
	inner http.Handler
	rec   *recordedWrites
}

func (h recordingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.rec.mu.Lock()
	switch {
	case r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "":
		h.rec.puts = append(h.rec.puts, r.Header.Clone())
	case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
		h.rec.inits = append(h.rec.inits, r.Header.Clone())
	}
	h.rec.mu.Unlock()
	h.inner.ServeHTTP(w, r)
}

func newRecordedFakeServer(t *testing.T, f *fakeStore) (*httptest.Server, *recordedWrites) {
	t.Helper()
	rec := &recordedWrites{}
	srv := httptest.NewServer(recordingHandler{inner: f, rec: rec})
	t.Cleanup(srv.Close)
	return srv, rec
}

func TestS3SSEKMSStorageClassSignedOnPutAndMultipart(t *testing.T) {
	f := newFakeStore(1000, true, "AK", "SK")
	srv, rec := newRecordedFakeServer(t, f)
	b, err := NewS3Backend(S3Config{
		Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true,
		AccessKeyID: "AK", SecretAccessKey: "SK", PartSize: 16,
		ServerSideEncryption:    "aws:kms",
		SSEKMSKeyID:             "arn:aws:kms:us-east-1:111:key/abc",
		SSEKMSEncryptionContext: "eyJhIjoiYiJ9",
		StorageClass:            "STANDARD_IA",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("small.bin", bytes.NewReader([]byte("tiny"))); err != nil {
		t.Fatalf("single put: %v", err)
	}
	if err := b.Push("big.bin", bytes.NewReader(bytes.Repeat([]byte("m"), 40))); err != nil {
		t.Fatalf("multipart: %v", err)
	}
	if _, _, _, _, _, verr := f.lastValues(); verr != "" {
		t.Fatalf("sigv4 verify failed: %s", verr)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.puts) == 0 || len(rec.inits) == 0 {
		t.Fatalf("recorded puts=%d inits=%d", len(rec.puts), len(rec.inits))
	}
	for _, h := range append(append([]http.Header{}, rec.puts...), rec.inits...) {
		if got := h.Get("x-amz-server-side-encryption"); got != "aws:kms" {
			t.Fatalf("sse = %q", got)
		}
		if got := h.Get("x-amz-server-side-encryption-aws-kms-key-id"); got != "arn:aws:kms:us-east-1:111:key/abc" {
			t.Fatalf("kms key = %q", got)
		}
		if got := h.Get("x-amz-server-side-encryption-context"); got != "eyJhIjoiYiJ9" {
			t.Fatalf("encryption context = %q", got)
		}
		if got := h.Get("x-amz-storage-class"); got != "STANDARD_IA" {
			t.Fatalf("storage class = %q", got)
		}
	}
}

func TestS3OptionalHeadersOmittedWhenUnset(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	srv, rec := newRecordedFakeServer(t, f)
	b, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true, ServerSideEncryption: "AES256"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("x", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	h := rec.puts[0]
	if h.Get("x-amz-server-side-encryption") != "AES256" {
		t.Fatalf("sse = %q", h.Get("x-amz-server-side-encryption"))
	}
	if h.Get("x-amz-server-side-encryption-aws-kms-key-id") != "" || h.Get("x-amz-storage-class") != "" {
		t.Fatal("kms key / storage class must be omitted when unset")
	}
}

func TestGCSCMEKAndStorageClassSigned(t *testing.T) {
	f := newFakeStore(1000, true, "GK", "GS")
	srv, rec := newRecordedFakeServer(t, f)
	b, err := NewGCSBackend(GCSConfig{
		Bucket: "gb", Endpoint: srv.URL,
		AccessKeyID: "GK", SecretAccessKey: "GS",
		KMSKeyName:   "projects/p/locations/l/keyRings/r/cryptoKeys/k",
		StorageClass: "NEARLINE",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("obj", bytes.NewReader([]byte("gcs"))); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, _, verr := f.lastValues(); verr != "" {
		t.Fatalf("sigv4 verify: %s", verr)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	h := rec.puts[0]
	if got := h.Get("x-goog-encryption-kms-key-name"); got != "projects/p/locations/l/keyRings/r/cryptoKeys/k" {
		t.Fatalf("cmek = %q", got)
	}
	if got := h.Get("x-goog-storage-class"); got != "NEARLINE" {
		t.Fatalf("gcs storage class = %q", got)
	}
}

// pullCounter wraps an S3Backend and counts body downloads.
type pullCounter struct {
	*S3Backend
	mu sync.Mutex
	n  int
}

func (p *pullCounter) Pull(key string, w io.Writer) error {
	p.mu.Lock()
	p.n++
	p.mu.Unlock()
	return p.S3Backend.Pull(key, w)
}

func (p *pullCounter) PullContext(ctx context.Context, key string, w io.Writer) error {
	p.mu.Lock()
	p.n++
	p.mu.Unlock()
	return p.S3Backend.PullContext(ctx, key, w)
}

func (p *pullCounter) pulls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n
}

// headServer answers HEAD (size + x-amz-meta-* captured from PUT) and
// delegates everything else to the fake store. It records PUT metadata.
type headServer struct {
	f    *fakeStore
	mu   sync.Mutex
	meta map[string]http.Header
}

func (h *headServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/bkt/")
	if r.Method == http.MethodHead {
		data, ok := h.f.getObject(key)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		h.mu.Lock()
		hdr := h.meta[key]
		h.mu.Unlock()
		for k, vs := range hdr {
			if strings.HasPrefix(strings.ToLower(k), "x-amz-meta-") {
				w.Header()[k] = vs
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "" {
		h.mu.Lock()
		h.meta[key] = r.Header.Clone()
		h.mu.Unlock()
	}
	h.f.ServeHTTP(w, r)
}

func TestHeadMetadataDedupAvoidsDownloadOnRestart(t *testing.T) {
	dbDir := writeTestDB(t)
	f := newFakeStore(1000, false, "", "")
	srv := httptest.NewServer(&headServer{f: f, meta: map[string]http.Header{}})
	t.Cleanup(srv.Close)
	sb, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Config{Backend: sb, DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	info, err := sb.Head(context.Background(), "manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	if info.Meta["sha256"] == "" {
		t.Fatalf("manifest.json missing sha256 metadata: %+v", info)
	}

	// Restart: a fresh manager must dedup the mutable manifest via HEAD.
	pc := &pullCounter{S3Backend: sb}
	mgr2, err := NewManager(Config{Backend: pc, DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr2.PushNow(); err != nil {
		t.Fatal(err)
	}
	if n := pc.pulls(); n != 0 {
		t.Fatalf("restart downloaded %d objects; want 0 (HEAD metadata dedup)", n)
	}
}

func TestManifestParallelRestoreAndTamperDetection(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	mgr, err := NewManager(Config{Backend: NewFSBackend(coldDir), DBPath: dbDir, Concurrency: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(coldDir, ManifestKey))
	if err != nil {
		t.Fatalf("manifest not committed: %v", err)
	}
	var man Manifest
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	if len(man.Objects) != 5 {
		t.Fatalf("manifest objects = %d want 5", len(man.Objects))
	}
	for _, e := range man.Objects {
		if e.SHA256 == "" || e.Size == 0 {
			t.Fatalf("bad manifest entry %+v", e)
		}
	}

	target := t.TempDir()
	if err := RestoreWithOptions(context.Background(), NewFSBackend(coldDir), target, RestoreOptions{Concurrency: 4}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(target, "collections/docs/wal/000001.wal"))
	if err != nil || string(got) != "sealed-wal" {
		t.Fatalf("restored wal = %q err=%v", got, err)
	}

	// Tamper with a remote object without changing its length.
	if err := os.WriteFile(filepath.Join(coldDir, "collections/docs/wal/000001.wal"), []byte("SEALED-WAL"), 0o644); err != nil {
		t.Fatal(err)
	}
	target2 := t.TempDir()
	err = Restore(context.Background(), NewFSBackend(coldDir), target2)
	if err == nil || !strings.Contains(err.Error(), "manifest verification failed") {
		t.Fatalf("tampered restore err = %v, want manifest verification failure", err)
	}
	if _, serr := os.Stat(filepath.Join(target2, "collections/docs/wal/000001.wal")); !os.IsNotExist(serr) {
		t.Fatal("tampered file must not remain in restore target")
	}
}

func TestPruneRemoteDeletesSupersededOnly(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	cold := NewFSBackend(coldDir)
	mgr, err := NewManager(Config{Backend: cold, DBPath: dbDir, PruneRemote: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	if err := cold.Push("collections/docs/snapshot-00001.csdb", bytes.NewReader([]byte("old"))); err != nil {
		t.Fatal(err)
	}
	if err := cold.Push("unrelated/keep.txt", bytes.NewReader([]byte("k"))); err != nil {
		t.Fatal(err)
	}
	if err := mgr.PruneRemoteNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(coldDir, "collections/docs/snapshot-00001.csdb")); !os.IsNotExist(err) {
		t.Fatal("superseded remote object should be pruned")
	}
	if _, err := os.Stat(filepath.Join(coldDir, "collections/docs/snapshot-00042.csdb")); err != nil {
		t.Fatalf("live object pruned: %v", err)
	}
	if _, err := os.Stat(filepath.Join(coldDir, "unrelated/keep.txt")); err != nil {
		t.Fatalf("unmanaged key pruned: %v", err)
	}
}

func TestFSBackendRejectsPathTraversal(t *testing.T) {
	root := t.TempDir()
	b := NewFSBackend(root)
	for _, k := range []string{"../escape.txt", "a/../../escape.txt", "/etc/passwd", ""} {
		if err := b.Push(k, bytes.NewReader([]byte("x"))); err == nil {
			t.Fatalf("Push(%q) accepted", k)
		}
		var buf bytes.Buffer
		if err := b.Pull(k, &buf); err == nil {
			t.Fatalf("Pull(%q) accepted", k)
		}
		if err := b.Delete(k); err == nil {
			t.Fatalf("Delete(%q) accepted", k)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(root), "escape.txt")); !os.IsNotExist(err) {
		t.Fatal("traversal wrote outside root")
	}
	if err := b.Push("ok/nested.txt", bytes.NewReader([]byte("fine"))); err != nil {
		t.Fatalf("safe push: %v", err)
	}
}

func TestFSBackendAndRestoreRejectSymlinkEscape(t *testing.T) {
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim")
	if err := os.WriteFile(victim, []byte("safe"), 0o600); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	b := NewFSBackend(root)
	var buf bytes.Buffer
	if err := b.Pull("escape/victim", &buf); err == nil {
		t.Fatal("Pull followed symlink outside backend root")
	}
	if err := b.Push("escape/victim", bytes.NewReader([]byte("overwrite"))); err == nil {
		t.Fatal("Push followed symlink outside backend root")
	}
	if err := b.Delete("escape/victim"); err == nil {
		t.Fatal("Delete followed symlink outside backend root")
	}
	if got, err := os.ReadFile(victim); err != nil || string(got) != "safe" {
		t.Fatalf("outside victim changed: %q err=%v", got, err)
	}

	remote := t.TempDir()
	if err := NewFSBackend(remote).Push("collections/docs/wal/000001.wal", bytes.NewReader([]byte("remote"))); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(target, "collections")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := Restore(context.Background(), NewFSBackend(remote), target); err == nil {
		t.Fatal("Restore followed target symlink outside restore root")
	}
	if got, err := os.ReadFile(victim); err != nil || string(got) != "safe" {
		t.Fatalf("restore changed outside victim: %q err=%v", got, err)
	}
}

func TestManagerImmutableHashMismatchReuploads(t *testing.T) {
	dbDir := writeTestDB(t)
	local := filepath.Join(dbDir, "collections", "docs", "wal", "000001.wal")
	content := []byte("replacement local bytes")
	if err := os.WriteFile(local, content, 0o644); err != nil {
		t.Fatal(err)
	}
	cold := t.TempDir()
	backend := NewFSBackend(cold)
	key := "collections/docs/wal/000001.wal"
	if err := backend.Push(key, bytes.NewReader([]byte("stale remote bytes"))); err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Config{Backend: backend, DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(cold, filepath.FromSlash(key)))
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("remote = %q err=%v, want replacement", got, err)
	}
	manifest, err := os.ReadFile(filepath.Join(cold, ManifestKey))
	if err != nil {
		t.Fatal(err)
	}
	var man Manifest
	if err := json.Unmarshal(manifest, &man); err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(content)
	for _, entry := range man.Objects {
		if entry.Key == key {
			if entry.SHA256 != hex.EncodeToString(want[:]) {
				t.Fatalf("manifest SHA256 = %q want %x", entry.SHA256, want)
			}
			return
		}
	}
	t.Fatalf("manifest has no entry for %q", key)
}

func TestManagerStatsCounters(t *testing.T) {
	dbDir := writeTestDB(t)
	mgr, err := NewManager(Config{Backend: NewFSBackend(t.TempDir()), DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if st := mgr.Stats(); !st.LastPush.IsZero() || st.ObjectsPushed != 0 {
		t.Fatalf("initial stats = %+v", st)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	st := mgr.Stats()
	// 5 data objects; the offload-manifest.json commit is not counted.
	if st.ObjectsPushed != 5 || st.BytesPushed == 0 || st.LastPush.IsZero() || st.LastErr != nil {
		t.Fatalf("after first sweep stats = %+v", st)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	st2 := mgr.Stats()
	if st2.ObjectsSkipped < 5 || st2.ObjectsPushed != st.ObjectsPushed {
		t.Fatalf("second sweep should skip: before=%+v after=%+v", st, st2)
	}
}

// errBackend fails every push, so Stats must record the error.
type errBackend struct{ FSBackend }

func (e *errBackend) Push(string, io.Reader) error { return errors.New("boom") }
func (e *errBackend) PushContext(context.Context, string, io.Reader) error {
	return errors.New("boom")
}

func TestManagerStatsRecordsErrors(t *testing.T) {
	mgr, err := NewManager(Config{Backend: &errBackend{FSBackend: *NewFSBackend(t.TempDir())}, DBPath: writeTestDB(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err == nil {
		t.Fatal("expected push error")
	}
	st := mgr.Stats()
	if st.LastErr == nil || st.Errors == 0 {
		t.Fatalf("stats did not record error: %+v", st)
	}
}

func TestPushContextCancelAbortsInFlight(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	sb, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sb.PushContext(ctx, "x", bytes.NewReader([]byte("x"))); err == nil {
		t.Fatal("cancelled push should fail")
	}
}
