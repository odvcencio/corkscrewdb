// Package offload provides cold storage push for sealed WAL segments and snapshots.
//
// Backends include a filesystem backend (for testing/dev), a pure-stdlib
// S3-compatible backend (offload/s3.go), and a pure-stdlib Google Cloud
// Storage XML API backend (offload/gcs.go). No build tags are required
// and no third-party dependencies are introduced.
package offload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Backend is the interface for pushing files to cold storage.
type Backend interface {
	// Push copies a local file to cold storage under the given key.
	Push(key string, reader io.Reader) error
	// List returns keys under a prefix, sorted lexicographically.
	List(prefix string) ([]string, error)
	// Pull copies a cold storage object to a local writer.
	Pull(key string, writer io.Writer) error
	// Delete removes a cold storage object.
	Delete(key string) error
}

// ContextBackend is a Backend whose operations accept a context.
type ContextBackend interface {
	Backend
	PushContext(ctx context.Context, key string, reader io.Reader) error
	ListContext(ctx context.Context, prefix string) ([]string, error)
	PullContext(ctx context.Context, key string, writer io.Writer) error
	DeleteContext(ctx context.Context, key string) error
}

// RangeBackend is a Backend supporting ranged reads. length < 0 reads
// from offset to the end of the object.
type RangeBackend interface {
	Backend
	PullRange(ctx context.Context, key string, offset, length int64, w io.Writer) error
}

// Config configures the offload manager.
type Config struct {
	Backend  Backend
	DBPath   string
	Interval time.Duration
	// Concurrency bounds the worker pool used for a push sweep.
	// Zero (or negative) defaults to 4.
	Concurrency int
	// IncludeCaches also offloads regenerable index caches
	// (collections/<name>/index/{quantized.tqi,graph.hnsw,matryoshka.mqi}).
	IncludeCaches bool
	// PruneRemote deletes remote objects that are no longer present locally
	// after each sweep commits its manifest. Off by default.
	PruneRemote bool
}

// ManifestKey is the remote key of the verified manifest, written last in
// every sweep.
const ManifestKey = "offload-manifest.json"

// Manifest is the verified listing of everything uploaded by a sweep.
type Manifest struct {
	Version int             `json:"version"`
	Objects []ManifestEntry `json:"objects"`
}

// ManifestEntry describes one remote object.
type ManifestEntry struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Stats is a snapshot of Manager activity.
type Stats struct {
	LastPush       time.Time
	LastErr        error
	ObjectsPushed  int64
	ObjectsSkipped int64
	BytesPushed    int64
	Errors         int64
}

// fileStat is the cached (size, modTime, sha256) for a local file so
// periodic sweeps skip re-hashing unchanged files.
type fileStat struct {
	size    int64
	modTime time.Time
	sha256  string
}

// Manager periodically pushes sealed WAL segments and snapshots to cold storage.
type Manager struct {
	backend       Backend
	dbPath        string
	interval      time.Duration
	concurrency   int
	includeCaches bool

	mu      sync.Mutex
	stopCh  chan struct{}
	doneCh  chan struct{}
	running bool

	pruneRemote bool

	// cacheMu guards pushed (key -> SHA-256 of the content we pushed or
	// confirmed remotely) and hashCache (local path -> stat + hash).
	cacheMu   sync.Mutex
	pushed    map[string]string
	hashCache map[string]fileStat

	// statsMu guards stats.
	statsMu sync.Mutex
	stats   Stats

	// runCancel cancels the in-flight loop context (set by Start).
	runCancel context.CancelFunc
	// committed is the key set of the last committed manifest (nil until
	// one is written); used by PruneRemoteNow.
	committed map[string]struct{}
}

// NewManager creates an offload manager.
func NewManager(cfg Config) (*Manager, error) {
	if cfg.Backend == nil {
		return nil, errors.New("offload: backend is required")
	}
	if cfg.DBPath == "" {
		return nil, errors.New("offload: db path is required")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Minute
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	return &Manager{
		backend:       cfg.Backend,
		dbPath:        cfg.DBPath,
		interval:      cfg.Interval,
		concurrency:   cfg.Concurrency,
		includeCaches: cfg.IncludeCaches,
		pruneRemote:   cfg.PruneRemote,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		pushed:        make(map[string]string),
		hashCache:     make(map[string]fileStat),
	}, nil
}

// Start begins the periodic offload loop.
func (m *Manager) Start() {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return
	}
	m.running = true
	ctx, cancel := context.WithCancel(context.Background())
	m.runCancel = cancel
	m.mu.Unlock()
	go m.loop(ctx)
}

// Stop halts the offload loop and aborts any in-flight sweep (cancelling
// the HTTP calls it has started).
func (m *Manager) Stop() {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return
	}
	m.running = false
	cancel := m.runCancel
	m.runCancel = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	close(m.stopCh)
	<-m.doneCh
}

// PushNow performs a single offload pass immediately.
func (m *Manager) PushNow() error {
	return m.pushAll(context.Background())
}

// PruneRemoteNow deletes remote objects that were superseded: anything
// under the managed key space (manifest.json and collections/) that is not
// listed in the most recently committed manifest. It is a no-op when no
// manifest has been committed yet.
func (m *Manager) PruneRemoteNow(ctx context.Context) error {
	return m.pruneRemote_(ctx)
}

// Stats returns a snapshot of Manager activity counters.
func (m *Manager) Stats() Stats {
	m.statsMu.Lock()
	defer m.statsMu.Unlock()
	return m.stats
}

func (m *Manager) loop(ctx context.Context) {
	defer close(m.doneCh)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = m.pushAll(ctx)
		}
	}
}

// fileJob is one candidate file for a push sweep.
type fileJob struct {
	key       string
	localPath string
	// mutable files (manifest.json, active raw segment, index caches)
	// are re-pushed whenever their content hash changes, even if a
	// remote object already exists. Immutable files (sealed WAL
	// segments, snapshots, sealed raw segments) are skipped when a
	// remote object exists and this Manager has not pushed a different
	// content hash under the key.
	mutable bool
}

// jobResult reports the outcome of one job for the manifest and stats.
type jobResult struct {
	entry   ManifestEntry
	pushed  bool
	skipped bool
}

// pushAll runs one sweep. Per-object HTTP calls honour ctx, so cancelling
// ctx (Stop) aborts in-flight requests. The manifest is written last and
// only when every object succeeded.
func (m *Manager) pushAll(ctx context.Context) (err error) {
	defer func() {
		m.statsMu.Lock()
		m.stats.LastPush = time.Now()
		if err != nil {
			m.stats.LastErr = err
		}
		m.statsMu.Unlock()
	}()

	jobs, err := m.collectJobs()
	if err != nil {
		return m.fail(err)
	}
	if len(jobs) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return m.fail(err)
	}

	// Single prefix List per sweep; decisions below are made against
	// this remote set plus the in-memory pushed-hash cache.
	remoteKeys, err := backendList(ctx, m.backend, "")
	if err != nil {
		return m.fail(fmt.Errorf("offload: list remote keys: %w", err))
	}
	remote := make(map[string]struct{}, len(remoteKeys))
	for _, k := range remoteKeys {
		remote[k] = struct{}{}
	}

	workers := m.concurrency
	if workers <= 0 {
		workers = 4
	}
	if workers > len(jobs) {
		workers = len(jobs)
	}

	jobCh := make(chan fileJob)
	results := make([]jobResult, len(jobs))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var errs []error
	recordErr := func(err error) {
		errMu.Lock()
		errs = append(errs, err)
		errMu.Unlock()
		m.statsMu.Lock()
		m.stats.Errors++
		m.statsMu.Unlock()
	}

	idxOf := make(map[string]int, len(jobs))
	for i, job := range jobs {
		idxOf[job.key] = i
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobCh {
				if err := ctx.Err(); err != nil {
					recordErr(err)
					continue
				}
				res, err := m.processJob(ctx, job, remote)
				if err != nil {
					recordErr(err)
					continue
				}
				results[idxOf[job.key]] = res
			}
		}()
	}
	for _, job := range jobs {
		select {
		case jobCh <- job:
		case <-ctx.Done():
		}
	}
	close(jobCh)
	wg.Wait()

	if len(errs) > 0 {
		return m.fail(errors.Join(errs...))
	}
	if err := ctx.Err(); err != nil {
		return m.fail(err)
	}

	// Aggregate per-object stats and build the verified manifest.
	man := Manifest{Version: 1}
	for _, r := range results {
		if r.skipped {
			m.bump(0, 1, 0)
		}
		if r.pushed {
			m.bump(1, 0, r.entry.Size)
		}
		man.Objects = append(man.Objects, r.entry)
	}
	sort.Slice(man.Objects, func(i, j int) bool { return man.Objects[i].Key < man.Objects[j].Key })

	// Manifest is committed last; only then may superseded objects go.
	if err := m.commitManifest(ctx, man); err != nil {
		return m.fail(err)
	}
	m.rememberManifest(man)
	if m.pruneRemote {
		if err := m.pruneRemote_(ctx); err != nil {
			return m.fail(err)
		}
	}
	return nil
}

func (m *Manager) fail(err error) error {
	if err == nil {
		return nil
	}
	m.statsMu.Lock()
	m.stats.LastErr = err
	m.statsMu.Unlock()
	return err
}

func (m *Manager) bump(pushed, skipped int64, bytes int64) {
	m.statsMu.Lock()
	m.stats.ObjectsPushed += pushed
	m.stats.ObjectsSkipped += skipped
	m.stats.BytesPushed += bytes
	m.statsMu.Unlock()
}

// localStat returns (sha256, size) for path, reusing the cached hash when
// size and modTime are unchanged (immutable files are never re-hashed).
func (m *Manager) localStat(path string) (string, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", 0, err
	}
	m.cacheMu.Lock()
	cached, ok := m.hashCache[path]
	m.cacheMu.Unlock()
	if ok && cached.size == info.Size() && cached.modTime.Equal(info.ModTime()) {
		return cached.sha256, info.Size(), nil
	}
	hash, err := hashFile(path)
	if err != nil {
		return "", 0, err
	}
	m.cacheMu.Lock()
	m.hashCache[path] = fileStat{size: info.Size(), modTime: info.ModTime(), sha256: hash}
	m.cacheMu.Unlock()
	return hash, info.Size(), nil
}

func (m *Manager) processJob(ctx context.Context, job fileJob, remote map[string]struct{}) (jobResult, error) {
	hash, size, err := m.localStat(job.localPath)
	if err != nil {
		return jobResult{}, fmt.Errorf("offload %s: %w", job.key, err)
	}
	entry := ManifestEntry{Key: job.key, Size: size, SHA256: hash}

	m.cacheMu.Lock()
	knownHash, known := m.pushed[job.key]
	m.cacheMu.Unlock()

	if known && knownHash == hash {
		return jobResult{entry: entry, skipped: true}, nil // unchanged since we pushed it
	}
	if _, exists := remote[job.key]; exists && !job.mutable && !known {
		// A reused immutable key may refer to stale content; confirm it.
		if remoteHash, herr := m.remoteHash(ctx, job.key); herr == nil && remoteHash == hash {
			m.rememberPushed(job.key, hash)
			return jobResult{entry: entry, skipped: true}, nil
		}
	}
	if _, exists := remote[job.key]; exists && job.mutable && !known {
		// Mutable object from a prior process: compare remote SHA-256
		// metadata via HEAD (no body download). Fall back to a full
		// download only when the metadata is absent.
		if remoteHash, herr := m.remoteHash(ctx, job.key); herr == nil && remoteHash == hash {
			m.rememberPushed(job.key, hash)
			return jobResult{entry: entry, skipped: true}, nil
		}
	}

	file, err := os.Open(job.localPath)
	if err != nil {
		return jobResult{}, fmt.Errorf("offload %s: %w", job.key, err)
	}
	pushErr := m.pushOne(ctx, job.key, file, hash)
	closeErr := file.Close()
	if pushErr != nil {
		return jobResult{}, fmt.Errorf("offload %s: %w", job.key, pushErr)
	}
	if closeErr != nil {
		return jobResult{}, fmt.Errorf("offload %s: %w", job.key, closeErr)
	}
	m.rememberPushed(job.key, hash)
	return jobResult{entry: entry, pushed: true}, nil
}

// pushOne uploads reader with the content SHA-256 attached as metadata
// when the backend supports it.
func (m *Manager) pushOne(ctx context.Context, key string, r io.Reader, hash string) error {
	if mb, ok := m.backend.(metadataBackend); ok {
		return mb.PushWithMetadata(ctx, key, r, map[string]string{"sha256": hash})
	}
	if cb, ok := m.backend.(ContextBackend); ok {
		return cb.PushContext(ctx, key, r)
	}
	return m.backend.Push(key, r)
}

// metadataBackend is implemented by remote backends that can attach and
// read back user metadata (S3 and GCS).
type metadataBackend interface {
	PushWithMetadata(ctx context.Context, key string, r io.Reader, meta map[string]string) error
	Head(ctx context.Context, key string) (ObjectInfo, error)
}

// remoteHash returns the SHA-256 recorded on a remote object. It uses HEAD
// when the backend supports it and falls back to hashing a downloaded body.
func (m *Manager) remoteHash(ctx context.Context, key string) (string, error) {
	if mb, ok := m.backend.(metadataBackend); ok {
		info, err := mb.Head(ctx, key)
		if err == nil {
			if h := info.Meta["sha256"]; h != "" {
				return h, nil
			}
		}
	}
	return m.hashRemote(ctx, key)
}

// hashRemote streams a remote object through SHA-256.
func (m *Manager) hashRemote(ctx context.Context, key string) (string, error) {
	h := sha256.New()
	if err := backendPull(ctx, m.backend, key, h); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (m *Manager) rememberPushed(key, hash string) {
	m.cacheMu.Lock()
	if m.pushed == nil {
		m.pushed = make(map[string]string)
	}
	m.pushed[key] = hash
	m.cacheMu.Unlock()
}

// rememberManifest records the committed manifest for PruneRemoteNow.
func (m *Manager) rememberManifest(man Manifest) {
	keys := make(map[string]struct{}, len(man.Objects)+1)
	for _, e := range man.Objects {
		keys[e.Key] = struct{}{}
	}
	keys[ManifestKey] = struct{}{}
	m.cacheMu.Lock()
	m.committed = keys
	m.cacheMu.Unlock()
}

// commitManifest uploads the verified manifest; it is always the last
// object written in a sweep.
func (m *Manager) commitManifest(ctx context.Context, man Manifest) error {
	data, err := json.Marshal(man)
	if err != nil {
		return fmt.Errorf("offload: encode manifest: %w", err)
	}
	return m.backendPushBytes(ctx, ManifestKey, data)
}

func (m *Manager) backendPushBytes(ctx context.Context, key string, data []byte) error {
	if cb, ok := m.backend.(ContextBackend); ok {
		return cb.PushContext(ctx, key, bytes.NewReader(data))
	}
	return m.backend.Push(key, bytes.NewReader(data))
}

// pruneRemote_ deletes managed remote keys absent from the committed
// manifest. Keys outside manifest.json / collections/ are never touched.
func (m *Manager) pruneRemote_(ctx context.Context) error {
	m.cacheMu.Lock()
	committed := m.committed
	m.cacheMu.Unlock()
	if committed == nil {
		return nil
	}
	keys, err := backendList(ctx, m.backend, "")
	if err != nil {
		return fmt.Errorf("offload: prune list: %w", err)
	}
	var errs []error
	for _, k := range keys {
		if _, keep := committed[k]; keep {
			continue
		}
		if k != "manifest.json" && !strings.HasPrefix(k, "collections/") {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := backendDelete(ctx, m.backend, k); err != nil {
			errs = append(errs, fmt.Errorf("offload: prune %s: %w", k, err))
			continue
		}
		m.cacheMu.Lock()
		delete(m.pushed, k)
		m.cacheMu.Unlock()
	}
	return errors.Join(errs...)
}

func backendDelete(ctx context.Context, b Backend, key string) error {
	if cb, ok := b.(ContextBackend); ok {
		return cb.DeleteContext(ctx, key)
	}
	return b.Delete(key)
}

// collectJobs scans the database directory for offloadable files:
// the top-level manifest.json, sealed WAL segments, .csdb snapshots,
// raw/*.rvs segments, and (optionally) regenerable index caches.
func (m *Manager) collectJobs() ([]fileJob, error) {
	var jobs []fileJob

	manifestPath := filepath.Join(m.dbPath, "manifest.json")
	if info, err := os.Stat(manifestPath); err == nil && !info.IsDir() {
		jobs = append(jobs, fileJob{key: "manifest.json", localPath: manifestPath, mutable: true})
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	collectionsDir := filepath.Join(m.dbPath, "collections")
	entries, err := os.ReadDir(collectionsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return jobs, nil
		}
		return nil, err
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		collDir := filepath.Join(collectionsDir, name)

		// Sealed WAL segments: all but the last (active) one.
		walFiles, err := listFiles(filepath.Join(collDir, "wal"), ".wal")
		if err != nil {
			return nil, fmt.Errorf("offload %s: %w", name, err)
		}
		if len(walFiles) > 1 {
			for _, path := range walFiles[:len(walFiles)-1] {
				jobs = append(jobs, fileJob{
					key:       "collections/" + name + "/wal/" + filepath.Base(path),
					localPath: path,
				})
			}
		}

		// Snapshots.
		snapFiles, err := listFiles(collDir, ".csdb")
		if err != nil {
			return nil, fmt.Errorf("offload %s: %w", name, err)
		}
		for _, path := range snapFiles {
			jobs = append(jobs, fileJob{
				key:       "collections/" + name + "/" + filepath.Base(path),
				localPath: path,
			})
		}

		// Raw-store segments. All but the last are sealed (immutable);
		// the last is the active append target, so it is re-pushed
		// whenever its content hash changes.
		rawFiles, err := listFiles(filepath.Join(collDir, "raw"), ".rvs")
		if err != nil {
			return nil, fmt.Errorf("offload %s: %w", name, err)
		}
		for i, path := range rawFiles {
			jobs = append(jobs, fileJob{
				key:       "collections/" + name + "/raw/" + filepath.Base(path),
				localPath: path,
				mutable:   i == len(rawFiles)-1,
			})
		}

		// Regenerable index caches (opt-in).
		if m.includeCaches {
			for _, cacheName := range []string{"quantized.tqi", "graph.hnsw", "matryoshka.mqi"} {
				path := filepath.Join(collDir, "index", cacheName)
				if info, err := os.Stat(path); err == nil && !info.IsDir() {
					jobs = append(jobs, fileJob{
						key:       "collections/" + name + "/index/" + cacheName,
						localPath: path,
						mutable:   true,
					})
				} else if err != nil && !os.IsNotExist(err) {
					return nil, err
				}
			}
		}
	}
	return jobs, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func listFiles(dir, suffix string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), suffix) {
			continue
		}
		paths = append(paths, filepath.Join(dir, entry.Name()))
	}
	sort.Strings(paths)
	return paths, nil
}

// backendList and backendPull dispatch to the ContextBackend variants
// when available (Restore carries a real caller context).
func backendList(ctx context.Context, b Backend, prefix string) ([]string, error) {
	if cb, ok := b.(ContextBackend); ok {
		return cb.ListContext(ctx, prefix)
	}
	return b.List(prefix)
}

func backendPull(ctx context.Context, b Backend, key string, w io.Writer) error {
	if cb, ok := b.(ContextBackend); ok {
		return cb.PullContext(ctx, key, w)
	}
	return b.Pull(key, w)
}

// RestoreOptions tunes Restore.
type RestoreOptions struct {
	// Concurrency bounds parallel downloads. Zero (or negative) defaults to 4.
	Concurrency int
}

// Restore downloads every object visible through backend.List("") into
// targetDir, preserving key paths, writing each file atomically
// (temp file + rename). Keys that would escape targetDir are rejected.
// When the remote manifest (ManifestKey) is present, each restored file
// is verified against its recorded size and SHA-256; a mismatch fails the
// restore and removes the bad file.
func Restore(ctx context.Context, backend Backend, targetDir string) error {
	return RestoreWithOptions(ctx, backend, targetDir, RestoreOptions{})
}

// RestoreWithOptions is Restore with explicit options.
func RestoreWithOptions(ctx context.Context, backend Backend, targetDir string, opts RestoreOptions) error {
	if backend == nil {
		return errors.New("offload: backend is required")
	}
	if targetDir == "" {
		return errors.New("offload: restore target dir is required")
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	keys, err := backendList(ctx, backend, "")
	if err != nil {
		return fmt.Errorf("offload: restore list: %w", err)
	}
	sort.Strings(keys)

	// Validate every destination up front so no partial escape occurs.
	type target struct{ key, dest string }
	var todo []target
	var haveManifest bool
	for _, key := range keys {
		if key == ManifestKey {
			haveManifest = true
		}
		if strings.HasSuffix(key, "/") {
			continue // directory placeholder
		}
		dest, err := restoreDestPath(targetDir, key)
		if err != nil {
			return err
		}
		todo = append(todo, target{key, dest})
	}

	// Load the manifest (if any) before downloading objects so every
	// object can be verified against it.
	expected := map[string]ManifestEntry{}
	if haveManifest {
		var buf bytes.Buffer
		if err := backendPull(ctx, backend, ManifestKey, &buf); err != nil {
			return fmt.Errorf("offload: restore manifest: %w", err)
		}
		var man Manifest
		if err := json.Unmarshal(buf.Bytes(), &man); err != nil {
			return fmt.Errorf("offload: restore: parse manifest: %w", err)
		}
		for _, e := range man.Objects {
			expected[e.Key] = e
		}
	}

	workers := opts.Concurrency
	if workers <= 0 {
		workers = 4
	}
	if workers > len(todo) {
		workers = len(todo)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobCh := make(chan target)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	setErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobCh {
				if ctx.Err() != nil {
					continue
				}
				if err := restoreOne(ctx, backend, t.key, t.dest, expected); err != nil {
					setErr(err)
				}
			}
		}()
	}
	for _, t := range todo {
		select {
		case jobCh <- t:
		case <-ctx.Done():
		}
	}
	close(jobCh)
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// restoreOne downloads key to dest atomically and verifies it against the
// manifest entry when one exists.
func restoreOne(ctx context.Context, backend Backend, key, dest string, expected map[string]ManifestEntry) error {
	base := dest
	for range strings.Split(filepath.ToSlash(key), "/") {
		base = filepath.Dir(base)
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, err := filepath.Rel(base, dest)
	if err != nil {
		return err
	}
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmpName := filepath.Join(dir, fmt.Sprintf(".offload-restore-%d", time.Now().UnixNano()))
	tmp, err := root.OpenFile(tmpName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = root.Remove(tmpName)
		}
	}()
	h := sha256.New()
	if err := backendPull(ctx, backend, key, io.MultiWriter(tmp, h)); err != nil {
		return fmt.Errorf("offload: restore %q: %w", key, err)
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	size, _ := tmp.Seek(0, io.SeekCurrent)
	if err := tmp.Close(); err != nil {
		return err
	}
	if want, exists := expected[key]; exists {
		got := hex.EncodeToString(h.Sum(nil))
		if got != want.SHA256 || size != want.Size {
			return fmt.Errorf("offload: restore %q: manifest verification failed (size %d want %d, sha256 %s want %s)", key, size, want.Size, got, want.SHA256)
		}
	}
	if err := root.Rename(tmpName, rel); err != nil {
		return fmt.Errorf("offload: restore %q: %w", key, err)
	}
	ok = true
	syncDirBestEffort(filepath.Dir(dest))
	return nil
}

func restoreDestPath(targetDir, key string) (string, error) {
	slashKey := strings.TrimPrefix(filepath.ToSlash(key), "/")
	if slashKey == "" || slashKey == "." {
		return "", fmt.Errorf("offload: restore: invalid key %q", key)
	}
	dest := filepath.Join(targetDir, filepath.FromSlash(slashKey))
	rel, err := filepath.Rel(targetDir, dest)
	if err != nil {
		return "", fmt.Errorf("offload: restore: invalid key %q: %w", key, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("offload: restore: key %q escapes target dir", key)
	}
	return dest, nil
}

func syncDirBestEffort(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// FSBackend implements Backend using a local directory (for testing/dev).
type FSBackend struct {
	root string
}

// resolve maps key to a path under b.root, rejecting absolute keys and any
// key that would escape the root (e.g. "../x").
func (b *FSBackend) resolve(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("offload: fs: empty key")
	}
	clean := filepath.Clean(filepath.FromSlash(key))
	if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("offload: fs: key %q escapes backend root", key)
	}
	return filepath.Join(b.root, clean), nil
}

// NewFSBackend creates a filesystem-backed cold storage backend.
func NewFSBackend(root string) *FSBackend {
	return &FSBackend{root: root}
}

// Push atomically writes the object: stream to a temp file in the
// destination directory, fsync, then rename over the destination.
func (b *FSBackend) Push(key string, reader io.Reader) error {
	return b.PushContext(context.Background(), key, reader)
}

func (b *FSBackend) PushContext(ctx context.Context, key string, reader io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.resolve(key)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(b.root, name)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return err
	}
	defer root.Close()
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmpName := filepath.Join(dir, fmt.Sprintf(".offload-tmp-%d", time.Now().UnixNano()))
	tmp, err := root.OpenFile(tmpName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = root.Remove(tmpName)
		}
	}()
	if _, err := io.Copy(tmp, reader); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := root.Rename(tmpName, rel); err != nil {
		return err
	}
	ok = true
	return nil
}

// List walks the backend root recursively and returns every key with
// the given string prefix, sorted lexicographically.
func (b *FSBackend) List(prefix string) ([]string, error) {
	return b.ListContext(context.Background(), prefix)
}

func (b *FSBackend) ListContext(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := os.Stat(b.root); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var keys []string
	err := filepath.WalkDir(b.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".offload-tmp-") || strings.HasPrefix(d.Name(), ".offload-restore-") {
			return nil
		}
		rel, err := filepath.Rel(b.root, path)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(keys)
	return keys, nil
}

func (b *FSBackend) Pull(key string, writer io.Writer) error {
	return b.PullContext(context.Background(), key, writer)
}

func (b *FSBackend) PullContext(ctx context.Context, key string, writer io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.resolve(key)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(b.root, name)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return err
	}
	defer root.Close()
	file, err := root.Open(rel)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = io.Copy(writer, file)
	return err
}

// PullRange copies at most length bytes starting at offset (to EOF when
// length < 0).
func (b *FSBackend) PullRange(ctx context.Context, key string, offset, length int64, w io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if offset < 0 {
		return errors.New("offload: pull range offset must be >= 0")
	}
	if length == 0 {
		return nil
	}
	path, err := b.resolve(key)
	if err != nil {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if offset > 0 {
		if _, err := file.Seek(offset, io.SeekStart); err != nil {
			return err
		}
	}
	var copyErr error
	if length > 0 {
		_, copyErr = io.CopyN(w, file, length)
		if copyErr == io.EOF {
			copyErr = nil
		}
	} else {
		_, copyErr = io.Copy(w, file)
	}
	return copyErr
}

func (b *FSBackend) Delete(key string) error {
	return b.DeleteContext(context.Background(), key)
}

func (b *FSBackend) DeleteContext(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.resolve(key)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(b.root, name)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return err
	}
	defer root.Close()
	return root.Remove(rel)
}

var (
	_ Backend        = (*FSBackend)(nil)
	_ ContextBackend = (*FSBackend)(nil)
	_ RangeBackend   = (*FSBackend)(nil)
)
