// Package offload provides cold storage push for sealed WAL segments and snapshots.
//
// Backends include a filesystem backend (for testing/dev), a pure-stdlib
// S3-compatible backend (offload/s3.go), and a pure-stdlib Google Cloud
// Storage XML API backend (offload/gcs.go). No build tags are required
// and no third-party dependencies are introduced.
package offload

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

	// cacheMu guards pushed, the in-memory key -> SHA-256 content hash
	// cache of objects this Manager has pushed (or confirmed remotely).
	cacheMu sync.Mutex
	pushed  map[string]string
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
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		pushed:        make(map[string]string),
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
	m.mu.Unlock()
	go m.loop()
}

// Stop halts the offload loop.
func (m *Manager) Stop() {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return
	}
	m.running = false
	m.mu.Unlock()
	close(m.stopCh)
	<-m.doneCh
}

// PushNow performs a single offload pass immediately.
func (m *Manager) PushNow() error {
	return m.pushAll(context.Background())
}

func (m *Manager) loop() {
	defer close(m.doneCh)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			_ = m.pushAll(context.Background())
		}
	}
}

// fileJob is one candidate file for a push sweep.
type fileJob struct {
	key      string
	localPath string
	// mutable files (manifest.json, active raw segment, index caches)
	// are re-pushed whenever their content hash changes, even if a
	// remote object already exists. Immutable files (sealed WAL
	// segments, snapshots, sealed raw segments) are skipped when a
	// remote object exists and this Manager has not pushed a different
	// content hash under the key.
	mutable bool
}

func (m *Manager) pushAll(ctx context.Context) error {
	jobs, err := m.collectJobs()
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		return nil
	}

	// Single prefix List per sweep; decisions below are made against
	// this remote set plus the in-memory pushed-hash cache. The plain
	// Backend methods are used (PushNow has no caller context), which
	// also honours wrappers that only intercept Push/List.
	remoteKeys, err := m.backend.List("")
	if err != nil {
		return fmt.Errorf("offload: list remote keys: %w", err)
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
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var errs []error
	recordErr := func(err error) {
		errMu.Lock()
		errs = append(errs, err)
		errMu.Unlock()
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
				if err := m.processJob(ctx, job, remote); err != nil {
					recordErr(err)
				}
			}
		}()
	}
	for _, job := range jobs {
		jobCh <- job
	}
	close(jobCh)
	wg.Wait()
	return errors.Join(errs...)
}

func (m *Manager) processJob(ctx context.Context, job fileJob, remote map[string]struct{}) error {
	hash, err := hashFile(job.localPath)
	if err != nil {
		return fmt.Errorf("offload %s: %w", job.key, err)
	}

	m.cacheMu.Lock()
	knownHash, known := m.pushed[job.key]
	m.cacheMu.Unlock()

	if known && knownHash == hash {
		return nil // unchanged since we pushed it
	}
	if _, exists := remote[job.key]; exists && !job.mutable && !known {
		// Immutable object already in cold storage (pushed by a prior
		// process): trust its name and skip the upload, but remember
		// the local hash so a later in-place change is detected.
		m.rememberPushed(job.key, hash)
		return nil
	}
	if _, exists := remote[job.key]; exists && job.mutable && !known {
		// Mutable object from a prior process: re-push only when the
		// remote content hash differs (or cannot be determined).
		if remoteHash, herr := m.hashRemote(job.key); herr == nil && remoteHash == hash {
			m.rememberPushed(job.key, hash)
			return nil
		}
	}

	file, err := os.Open(job.localPath)
	if err != nil {
		return fmt.Errorf("offload %s: %w", job.key, err)
	}
	pushErr := m.backend.Push(job.key, file)
	closeErr := file.Close()
	if pushErr != nil {
		return fmt.Errorf("offload %s: %w", job.key, pushErr)
	}
	if closeErr != nil {
		return fmt.Errorf("offload %s: %w", job.key, closeErr)
	}
	m.rememberPushed(job.key, hash)
	return nil
}

// hashRemote streams a remote object through SHA-256.
func (m *Manager) hashRemote(key string) (string, error) {
	h := sha256.New()
	if err := m.backend.Pull(key, h); err != nil {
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

// Restore downloads every object visible through backend.List("") into
// targetDir, preserving key paths, writing each file atomically
// (temp file + rename). Keys that would escape targetDir are rejected.
func Restore(ctx context.Context, backend Backend, targetDir string) error {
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
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.HasSuffix(key, "/") {
			continue // directory placeholder
		}
		dest, err := restoreDestPath(targetDir, key)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return err
		}
		tmp, err := os.CreateTemp(filepath.Dir(dest), ".offload-restore-*")
		if err != nil {
			return err
		}
		tmpName := tmp.Name()
		if err := backendPull(ctx, backend, key, tmp); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return fmt.Errorf("offload: restore %q: %w", key, err)
		}
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return fmt.Errorf("offload: restore %q: %w", key, err)
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmpName)
			return fmt.Errorf("offload: restore %q: %w", key, err)
		}
		if err := os.Rename(tmpName, dest); err != nil {
			_ = os.Remove(tmpName)
			return fmt.Errorf("offload: restore %q: %w", key, err)
		}
		syncDirBestEffort(filepath.Dir(dest))
	}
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
	path := filepath.Join(b.root, key)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".offload-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := io.Copy(tmp, reader); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	syncDirBestEffort(dir)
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
		if d.IsDir() {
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
	file, err := os.Open(filepath.Join(b.root, key))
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
	file, err := os.Open(filepath.Join(b.root, key))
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
	return os.Remove(filepath.Join(b.root, key))
}

var (
	_ Backend         = (*FSBackend)(nil)
	_ ContextBackend  = (*FSBackend)(nil)
	_ RangeBackend    = (*FSBackend)(nil)
)
