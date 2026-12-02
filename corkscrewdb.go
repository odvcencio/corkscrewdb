package corkscrewdb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"m31labs.dev/corkscrewdb/rawstore"
	"m31labs.dev/corkscrewdb/replica"
	snap "m31labs.dev/corkscrewdb/snapshot"
	walpkg "m31labs.dev/corkscrewdb/wal"
)

const (
	defaultBitWidth   = 2
	defaultWALMaxSize = 8 << 20
)

// WALSyncMode controls when WAL segments are fsynced to disk.
type WALSyncMode = walpkg.SyncMode

const (
	// WALSyncEvery fsyncs after every WAL commit (default; strongest durability).
	WALSyncEvery WALSyncMode = walpkg.SyncEvery
	// WALSyncOnRotate fsyncs only on segment rotation and Close (higher write throughput).
	WALSyncOnRotate WALSyncMode = walpkg.SyncOnRotate
)

type dbConfig struct {
	provider       EmbeddingProvider
	providerSet    bool
	defaultBits    int
	walSegmentSize int64
	walSyncMode    WALSyncMode
	peers          []string
	shards         []ShardAssignment
	token          string
}

// Option configures Open.
type Option interface {
	applyDB(*dbConfig)
}

type dbOptionFunc func(*dbConfig)

func (f dbOptionFunc) applyDB(cfg *dbConfig) {
	f(cfg)
}

// WithProvider overrides the default embedded Eos text embedding provider.
func WithProvider(provider EmbeddingProvider) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.provider = provider
		cfg.providerSet = true
	})
}

// WithWALSegmentSize configures WAL segment rotation.
func WithWALSegmentSize(size int64) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.walSegmentSize = size
	})
}

// WithWALSyncMode configures when the WAL calls fsync (WALSyncEvery or WALSyncOnRotate).
func WithWALSyncMode(mode WALSyncMode) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.walSyncMode = mode
	})
}

// WithPeers records remote peer seed addresses for future federation/cluster use.
func WithPeers(peers ...string) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.peers = sanitizePeers(peers)
	})
}

// WithShards configures explicit shard ownership ranges for federation routing.
func WithShards(shards ...ShardAssignment) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.shards = cloneShardAssignments(shards)
	})
}

// WithToken configures the in-memory auth token used for future remote access.
func WithToken(token string) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.token = token
	})
}

// DB is an embedded CorkScrewDB instance.
type DB struct {
	path           string
	provider       EmbeddingProvider
	encoder        *encoder
	providerSet    bool // true iff WithProvider was explicitly passed to Open (M2)
	walSegmentSize int64
	walSyncMode    WALSyncMode
	peers          []string
	token          string
	remote         remoteClient
	serveAddr      string

	mu          sync.RWMutex
	manifest    manifest
	collections map[string]*Collection
	peerClients map[string]remoteClient
	streamer    *replica.Streamer
	closed      bool

	// rebalance holds the in-memory 2PC rebalance state (epoch / phase /
	// coordinator / pending layout), guarded by db.mu and mirrored to the
	// manifest on FROZEN/PREPARED transitions for crash recovery.
	rebalance rebalanceState

	// rebalanceHooks is a test-only injectable set of function seams used to
	// deterministically interleave the 2PC phases (freeze barrier, gainer pull,
	// durable decide) without time.Sleep. Nil in production.
	rebalanceHooks *rebalanceHooks
}

// rebalanceHooks are test-only seams fired during OrchestrateRebalance so the
// freeze-barrier proof, PREPARE-race, and coordinator-crash tests are
// deterministic under -race. All fields are nil in production.
type rebalanceHooks struct {
	afterFreezeBarrier func(epoch uint64)
	beforePull         func(target string)
	afterDurableDecide func(epoch uint64)
}

type manifest struct {
	FormatVersion   int                       `json:"format_version"`
	FormatFloor     string                    `json:"format_floor"`
	ModuleVersion   string                    `json:"module_version"`
	ActorID         string                    `json:"actor_id"`
	DefaultBitWidth int                       `json:"default_bit_width"`
	Peers           []string                  `json:"peers,omitempty"`
	Shards          []ShardAssignment         `json:"shards,omitempty"`
	Embedding       embeddingConfig           `json:"embedding"`
	Collections     map[string]collectionMeta `json:"collections"`
	CreatedAt       time.Time                 `json:"created_at"`
	UpdatedAt       time.Time                 `json:"updated_at"`

	// Rebalance 2PC durable state (§5.2, §5.3). RebalancePhase is "" / "IDLE"
	// when no rebalance is pending. RebalanceCoordinator is the coordinator's
	// serve address, persisted so a recovering PREPARED participant can dial it
	// directly even when the coordinator gave away all of its shards.
	RebalanceEpoch         uint64            `json:"rebalance_epoch,omitempty"`           // committed floor (linearization point)
	RebalanceInFlightEpoch uint64            `json:"rebalance_in_flight_epoch,omitempty"` // in-flight epoch while non-IDLE
	RebalanceCoordinator   string            `json:"rebalance_coordinator,omitempty"`
	RebalanceIsCoordinator bool              `json:"rebalance_is_coordinator,omitempty"` // this node drove the in-flight epoch
	PendingShards          []ShardAssignment `json:"pending_shards,omitempty"`
	RebalancePhase         string            `json:"rebalance_phase,omitempty"`
}

type embeddingConfig struct {
	ID                 string `json:"id"`
	Dim                int    `json:"dim"`
	BackendFingerprint string `json:"backend_fingerprint,omitempty"`
}

type collectionMeta struct {
	BitWidth      int         `json:"bit_width"`
	Seed          int64       `json:"seed"`
	Dim           int         `json:"dim"`
	RawStore      bool        `json:"raw_store"`
	SparseEnabled bool        `json:"sparse_enabled"`
	AutoBM25      bool        `json:"auto_bm25,omitempty"`
	IndexType     string      `json:"index_type"` // "flat" | "hnsw"
	HNSW          *HNSWParams `json:"hnsw,omitempty"`
	ColdTier      string      `json:"cold_tier,omitempty"`    // "raw" | "none" | "recompute"; absent = v0.3.x compat
	RerankDepth   int         `json:"rerank_depth,omitempty"` // 0 = no rerank (default)
}

type providerIdentifier interface {
	ProviderID() string
}

// Open creates or opens an embedded CorkScrewDB at path.
func Open(path string, opts ...Option) (*DB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("corkscrewdb: path is required")
	}
	cfg := dbConfig{
		defaultBits:    defaultBitWidth,
		walSegmentSize: defaultWALMaxSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt.applyDB(&cfg)
		}
	}
	if !cfg.providerSet {
		cfg.provider = newDefaultProvider()
	}
	cleanPath := filepath.Clean(path)
	if err := ensureDBDir(cleanPath); err != nil {
		return nil, err
	}
	manifestData, err := loadOrCreateManifest(cleanPath, cfg.defaultBits)
	if err != nil {
		return nil, err
	}
	if err := applyRuntimeConfig(&manifestData, cfg.provider, cfg.peers, cfg.shards); err != nil {
		return nil, err
	}

	db := &DB{
		path:           cleanPath,
		provider:       cfg.provider,
		encoder:        newEncoder(cfg.provider),
		providerSet:    cfg.providerSet,
		walSegmentSize: cfg.walSegmentSize,
		walSyncMode:    cfg.walSyncMode,
		peers:          append([]string(nil), manifestData.Peers...),
		token:          cfg.token,
		manifest:       manifestData,
		collections:    make(map[string]*Collection),
		peerClients:    make(map[string]remoteClient),
		streamer:       replica.NewStreamer(),
	}
	db.rebalance = rebalanceStateFromManifest(manifestData)
	if err := db.saveManifest(); err != nil {
		return nil, err
	}

	for name, meta := range manifestData.Collections {
		coll, err := db.loadCollection(name, meta)
		if err != nil {
			return nil, err
		}
		db.collections[name] = coll
	}

	// Recover a non-IDLE pending rebalance left behind by a crash (§5.3). Remote
	// (Connect) clients never drive a local rebalance, so skip them.
	if db.remote == nil {
		if err := db.recoverPendingRebalance(); err != nil {
			return nil, err
		}
	}
	return db, nil
}

// Collection opens or creates a named collection.
func (db *DB) Collection(name string, opts ...CollectionOption) *Collection {
	if db == nil {
		return &Collection{err: errors.New("corkscrewdb: nil database")}
	}
	if db.isClosed() {
		return &Collection{err: errors.New("corkscrewdb: database is closed"), db: db, encoder: db.encoder}
	}
	if !validCollectionName(name) {
		return &Collection{err: fmt.Errorf("corkscrewdb: invalid collection name %q", name), db: db, encoder: db.encoder}
	}
	if db.remote != nil {
		return db.remoteCollection(name, opts...)
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if existing, ok := db.collections[name]; ok {
		var cfg collectionConfig
		for _, opt := range opts {
			if opt != nil {
				opt.applyCollection(&cfg)
			}
		}
		if cfg.seed < 0 {
			return &Collection{db: db, name: name, bitWidth: existing.bitWidth, seed: existing.seed, encoder: db.encoder, err: errors.New("corkscrewdb: quantizer seed must be >= 0")}
		}
		if cfg.bitWidth != 0 && cfg.bitWidth != existing.bitWidth {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      fmt.Errorf("corkscrewdb: collection %q already exists with bit width %d", name, existing.bitWidth),
			}
		}
		if cfg.seed != 0 && cfg.seed != existing.seed {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      fmt.Errorf("corkscrewdb: collection %q already exists with quantizer seed %d", name, existing.seed),
			}
		}
		if cfg.rawStoreSet && cfg.rawStore != existing.rawStoreEnabled {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      fmt.Errorf("corkscrewdb: collection %q already exists with raw store %v", name, existing.rawStoreEnabled),
			}
		}
		// WithSparse on an existing non-sparse collection is a silent no-op that
		// later surfaces as a confusing SearchMulti rejection; report a clear
		// mismatch instead, mirroring the seed/bitWidth/rawStore checks above.
		if cfg.sparseEnabled && !existing.sparseEnabled {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      fmt.Errorf("corkscrewdb: collection %q already exists without the sparse channel (WithSparse)", name),
			}
		}
		// WithIndexType that disagrees with the persisted index type is likewise a
		// silent drop today; surface it. (Switching index type is RebuildIndex's
		// job, not a re-open option.)
		if cfg.indexTypeSet && cfg.indexType != existing.indexType {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      fmt.Errorf("corkscrewdb: collection %q already exists with index type %q", name, indexTypeString(existing.indexType)),
			}
		}
		// Re-apply runtime-only scorer options on the resident collection.
		if cfg.scorer != nil {
			existing.scorer = cfg.scorer
		}
		if cfg.autoGPUScorer {
			existing.autoGPUScorer = true
		}
		if cfg.matryoshkaEnabled {
			existing.mu.Lock()
			existing.matryoshka = newMatryoshkaIndex(cfg.matryoshkaSpec, existing.seed, cfg.matryoshkaShortMul)
			existing.mu.Unlock()
		}
		// Enable auto-BM25 on an existing collection lazily by backfilling its
		// inverted index from live history and persisting the manifest flag.
		if cfg.autoBM25 && !existing.autoBM25 {
			existing.enableAutoBM25()
			meta := db.manifest.Collections[name]
			meta.AutoBM25 = true
			db.manifest.Collections[name] = meta
			_ = db.saveManifestLocked()
		}
		return existing
	}

	cfg := defaultCollectionConfig(db.manifest.DefaultBitWidth)
	for _, opt := range opts {
		if opt != nil {
			opt.applyCollection(&cfg)
		}
	}
	if cfg.bitWidth < 2 {
		return &Collection{db: db, name: name, encoder: db.encoder, err: errors.New("corkscrewdb: bit width must be >= 2")}
	}
	if cfg.seed < 0 {
		return &Collection{db: db, name: name, encoder: db.encoder, err: errors.New("corkscrewdb: quantizer seed must be >= 0")}
	}

	// Mutual exclusion: WithRecomputeRawFromText + WithoutRawStore is invalid
	// regardless of the order the options are applied. recomputeSet is a sticky
	// flag that survives even if WithoutRawStore overrides cfg.coldTier afterward.
	if cfg.recomputeSet && cfg.rawStoreSet {
		return &Collection{
			db:      db,
			name:    name,
			encoder: db.encoder,
			err:     fmt.Errorf("corkscrewdb: WithRecomputeRawFromText and WithoutRawStore are mutually exclusive"),
		}
	}

	// Recompute create gate (Resolution 4, plan ~:248-267).
	if cfg.coldTier == coldRecompute {
		// (a) Active provider must be deterministic.
		if !providerDeterministic(db.encoder) {
			return &Collection{
				db:      db,
				name:    name,
				encoder: db.encoder,
				err:     ErrRecomputeRequiresDeterministicProvider,
			}
		}
		// (b) Reject the silent builtin fallback when no explicit WithProvider was given.
		// If providerSet==false, the default config path was taken (intended=Eos).
		// If the active provider is the builtin (ProviderID=="builtin-deterministic-v1"),
		// it means newDefaultProvider() fell back silently — reject it.
		if !db.providerSet {
			if pid, ok := db.provider.(providerIdentifier); ok {
				if pid.ProviderID() == "builtin-deterministic-v1" {
					return &Collection{
						db:      db,
						name:    name,
						encoder: db.encoder,
						err:     ErrRecomputeRequiresDeterministicProvider,
					}
				}
			}
		}
	}

	meta := collectionMeta{
		BitWidth:      cfg.bitWidth,
		Seed:          cfg.seed,
		RawStore:      cfg.rawStore,
		SparseEnabled: cfg.sparseEnabled,
		AutoBM25:      cfg.autoBM25,
		IndexType:     indexTypeString(cfg.indexType),
		RerankDepth:   cfg.rerankDepth,
	}
	// Map cold-tier mode to manifest string.
	switch cfg.coldTier {
	case coldRecompute:
		meta.ColdTier = "recompute"
		meta.RawStore = false // recompute never uses the raw store
	case coldNone:
		meta.ColdTier = "none"
	default: // coldRaw
		meta.ColdTier = "raw"
	}
	// Persist HNSW params whenever the index is HNSW OR WithHNSWParams was
	// explicitly supplied. A flat collection created WithHNSWParams must retain
	// them so a later RebuildIndex(IndexHNSW) honors the supplied params instead
	// of silently falling back to defaults.
	if cfg.indexType == IndexHNSW || cfg.hnswSet {
		hnsw := cfg.hnsw
		meta.HNSW = &hnsw
	}
	coll, err := db.newCollection(name, meta)
	if err != nil {
		return &Collection{db: db, name: name, encoder: db.encoder, err: err}
	}
	coll.scorer = cfg.scorer // runtime-only injection (§10); not persisted in meta
	coll.autoGPUScorer = cfg.autoGPUScorer
	if cfg.matryoshkaEnabled {
		coll.matryoshka = newMatryoshkaIndex(cfg.matryoshkaSpec, coll.seed, cfg.matryoshkaShortMul)
	}
	meta.Seed = coll.seed
	db.collections[name] = coll
	db.manifest.Collections[name] = meta
	if err := db.saveManifestLocked(); err != nil {
		coll.err = err
	}
	return coll
}

// DropCollection removes a named collection and all its data from disk.
func (db *DB) DropCollection(name string) error {
	if db == nil {
		return errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return errors.New("corkscrewdb: database is closed")
	}
	if db.remote != nil {
		return db.remote.DropCollection(name)
	}
	// Invariant: never acquire db.mu while holding c.mu (persistCollectionMeta /
	// saveManifest take db.mu, and they are called from under c.mu by the write
	// path). coll.close() -> persistSnapshot does its own c.mu dance, so we MUST
	// release db.mu before calling close()/os.RemoveAll, exactly like Close().
	// Holding db.mu across close() reintroduces the db.mu->c.mu vs c.mu->db.mu
	// AB-BA deadlock with a concurrent first-write.
	db.mu.Lock()
	coll, ok := db.collections[name]
	if !ok {
		db.mu.Unlock()
		return nil
	}
	delete(db.collections, name)
	delete(db.manifest.Collections, name)
	saveErr := db.saveManifestLocked()
	db.mu.Unlock()

	if err := coll.close(); err != nil {
		return err
	}
	if saveErr != nil {
		return saveErr
	}
	return os.RemoveAll(db.collectionDir(name))
}

// Close flushes snapshots and closes all active WAL writers.
func (db *DB) Close() error {
	if db == nil {
		return nil
	}
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil
	}
	collections := make([]*Collection, 0, len(db.collections))
	for _, coll := range db.collections {
		collections = append(collections, coll)
	}
	remote := db.remote
	db.mu.RUnlock()

	var errs []error
	if remote != nil {
		if err := remote.Close(); err != nil {
			errs = append(errs, err)
		}
		db.mu.Lock()
		db.closed = true
		db.mu.Unlock()
		return errors.Join(errs...)
	}
	for _, coll := range collections {
		if err := coll.close(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := db.closePeerClients(); err != nil {
		errs = append(errs, err)
	}
	if err := db.encoder.Close(); err != nil {
		errs = append(errs, err)
	}
	db.mu.Lock()
	db.closed = true
	db.mu.Unlock()
	return errors.Join(errs...)
}

func (db *DB) saveManifest() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.saveManifestLocked()
}

// RemoteInfo fetches RPCInfoResponse over the wire when db is a remote
// client (returned by Connect). On an embedded DB it returns the
// manifest-level Embedding and peer metadata synthesized from local
// state. Callers use this to verify the server reports the expected
// embedding provider ID at startup so a misconfigured DB fails fast.
func (db *DB) RemoteInfo() (RPCInfoResponse, error) {
	if db == nil {
		return RPCInfoResponse{}, errors.New("corkscrewdb: nil database")
	}
	if db.remote != nil {
		return db.remote.Info()
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return RPCInfoResponse{
		PackageVersion: db.manifest.ModuleVersion,
		Embedding:      db.manifest.Embedding,
		Peers:          append([]string(nil), db.peers...),
		Collections:    db.rpcCollectionInfoLocked(),
		Shards:         cloneShardAssignments(db.manifest.Shards),
	}, nil
}

func (db *DB) rpcCollectionInfo() []RPCCollectionInfo {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.rpcCollectionInfoLocked()
}

// rpcCollectionInfoLocked returns the collection info slice without acquiring
// the db lock; callers must hold db.mu.RLock or db.mu.Lock.
func (db *DB) rpcCollectionInfoLocked() []RPCCollectionInfo {
	if len(db.manifest.Collections) == 0 {
		return nil
	}
	names := make([]string, 0, len(db.manifest.Collections))
	for name := range db.manifest.Collections {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]RPCCollectionInfo, len(names))
	for i, name := range names {
		out[i] = RPCCollectionInfo{
			Name:     name,
			BitWidth: db.manifest.Collections[name].BitWidth,
		}
	}
	return out
}

func (db *DB) isClosed() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.closed
}

func ensureDBDir(path string) error {
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("corkscrewdb: path %q exists and is not a directory", path)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(filepath.Join(path, "collections"), 0o755); err != nil {
		return err
	}
	return nil
}

func loadOrCreateManifest(path string, defaultBits int) (manifest, error) {
	manifestPath := filepath.Join(path, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return manifest{}, err
		}
		now := time.Now().UTC()
		m := manifest{
			FormatVersion:   2,
			FormatFloor:     "v0.3.0",
			ModuleVersion:   PackageVersion,
			ActorID:         generateActorID(),
			DefaultBitWidth: defaultBits,
			Collections:     make(map[string]collectionMeta),
			CreatedAt:       now,
			UpdatedAt:       now,
		}
		if err := writeManifest(manifestPath, m); err != nil {
			return manifest{}, err
		}
		return m, nil
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return manifest{}, err
	}
	if m.FormatVersion < 2 {
		return manifest{}, fmt.Errorf("%w: manifest format version %d", ErrFormatTooOld, m.FormatVersion)
	}
	if m.Collections == nil {
		m.Collections = make(map[string]collectionMeta)
	}
	if m.DefaultBitWidth == 0 {
		m.DefaultBitWidth = defaultBits
	}
	return m, nil
}

func writeManifest(path string, data manifest) error {
	data.ModuleVersion = PackageVersion
	data.UpdatedAt = time.Now().UTC()
	buf, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	payload := append(buf, '\n')

	// Durable atomic write (mirrors snapshot/snapshot.go): write to a temp file,
	// fsync it, close, rename over the target, then fsync the parent directory so
	// the rename itself is durable. This is the §5.8 crash-safety property the 2PC
	// coordinator's durable-decide step leans on.
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	cleanupTmp = false
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		return err
	}
	return dir.Close()
}

func (db *DB) saveManifestLocked() error {
	return writeManifest(filepath.Join(db.path, "manifest.json"), db.manifest)
}

func (db *DB) persistCollectionMeta(name string, c *Collection) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	meta := db.manifest.Collections[name]
	meta.BitWidth = c.bitWidth
	meta.Dim = c.dim
	meta.Seed = c.seed
	meta.RawStore = c.rawStoreEnabled
	meta.SparseEnabled = c.sparseEnabled
	meta.AutoBM25 = c.autoBM25
	meta.IndexType = indexTypeString(c.indexType)
	meta.RerankDepth = c.rerankDepth
	// Persist cold-tier mode.
	switch c.coldTier {
	case coldRecompute:
		meta.ColdTier = "recompute"
		meta.RawStore = false
	case coldNone:
		meta.ColdTier = "none"
	default: // coldRaw
		meta.ColdTier = "raw"
	}
	// Persist HNSW params for an HNSW collection, OR for a flat collection that
	// carries non-default params (created WithHNSWParams). Erasing them here would
	// make a later RebuildIndex(IndexHNSW) silently fall back to defaults (Bug 6).
	if c.indexType == IndexHNSW || c.hnsw != defaultHNSWParams() {
		hnsw := c.hnsw
		meta.HNSW = &hnsw
	} else {
		meta.HNSW = nil
	}
	db.manifest.Collections[name] = meta
	return db.saveManifestLocked()
}

// cacheAdoptHook / cacheRebuildHook are test-only instrumentation: exactly one
// fires per HNSW reopen — adopt when a fresh cache is used, rebuild when the graph
// is reconstructed from history codes.
var (
	cacheAdoptHook   func()
	cacheRebuildHook func()
)

// synthWALEntry rebuilds a walpkg.Entry from a snapshot version so the
// replication streamer can be seeded from snapshot live history during Open.
// It reads the version's codes (NOT a float embedding), mirroring what a live
// Put would have appended to the WAL. Tombstones become EntryTombstone.
func synthWALEntry(collection, id string, dim int, v snap.Version) walpkg.Entry {
	kind := walpkg.EntryPut
	if v.Tombstone {
		kind = walpkg.EntryTombstone
	}
	return walpkg.Entry{
		Kind:         kind,
		CollectionID: collection,
		VectorID:     id,
		Quantized:    toWALQuantized(fromSnapshotQuantized(v.Quantized)),
		Dim:          dim,
		RawHash:      append([]byte(nil), v.RawHash...),
		Sparse:       toWALSparse(fromSnapshotSparse(v.Sparse)),
		Children:     toWALChildren(fromSnapshotChildren(v.Children)),
		Text:         v.Text,
		Metadata:     cloneMetadata(v.Metadata),
		LamportClock: v.LamportClock,
		ActorID:      v.ActorID,
		WallClock:    v.WallClock,
	}
}

func (db *DB) loadCollection(name string, meta collectionMeta) (*Collection, error) {
	coll, err := db.newCollection(name, meta)
	if err != nil {
		return nil, err
	}
	// Defer the HNSW graph build so a fresh cache can be adopted without paying the
	// per-node insert cost (D6). Flat collections are unaffected.
	if coll.indexType == IndexHNSW {
		coll.deferHNSWBuild = true
	}

	snapshotPath, err := snap.FindLatestFile(db.collectionDir(name))
	if err != nil {
		return nil, err
	}
	var snapshotMax uint64
	if snapshotPath != "" {
		data, err := snap.LoadFile(snapshotPath)
		if err != nil {
			// Snapshot is corrupt — fall back to full WAL replay.
			snapshotPath = ""
		}
		if snapshotPath != "" {
			if data.BitWidth != 0 {
				coll.bitWidth = data.BitWidth
			}
			if data.Seed != 0 {
				coll.seed = data.Seed
			}
			if data.Dim != 0 {
				coll.dim = data.Dim
			}
			var seedEntries []walpkg.Entry
			for _, record := range data.Records {
				for _, version := range record.Versions {
					if err := coll.loadVersion(record.ID, Version{
						Quantized:    fromSnapshotQuantized(version.Quantized),
						RawHash:      append([]byte(nil), version.RawHash...),
						Sparse:       fromSnapshotSparse(version.Sparse),
						Children:     fromSnapshotChildren(version.Children),
						dim:          data.Dim,
						Text:         version.Text,
						Metadata:     cloneMetadata(version.Metadata),
						LamportClock: version.LamportClock,
						ActorID:      version.ActorID,
						WallClock:    version.WallClock,
						Tombstone:    version.Tombstone,
					}); err != nil {
						return nil, err
					}
					// Seed the replication streamer from snapshot live history
					// (clock <= snapshotMax). PruneAndReset deletes pre-snapshot
					// WAL segments, so the WAL tail alone cannot reconstruct this
					// history; the snapshot seed is required (§4.2).
					if db.streamer != nil {
						seedEntries = append(seedEntries, synthWALEntry(name, record.ID, data.Dim, version))
					}
				}
			}
			// Streamer.Record assumes append order is clock order (pullLocked
			// binary-searches ascending), but snapshot history is emitted in
			// (id, clock) order. Sort the seed batch by LamportClock before
			// recording.
			sort.SliceStable(seedEntries, func(i, j int) bool {
				return seedEntries[i].LamportClock < seedEntries[j].LamportClock
			})
			for _, e := range seedEntries {
				db.streamer.Record(name, e)
			}
			snapshotMax = data.MaxLamport
		}
	}

	walBeyondSnapshot := false
	var walTailIDs []string
	segments, err := walpkg.ListSegments(db.collectionWALDir(name))
	if err != nil {
		return nil, err
	}
	for _, segment := range segments {
		reader, err := walpkg.NewReader(segment)
		if err != nil {
			return nil, err
		}
		for reader.Next() {
			entry := reader.Entry()
			if entry.LamportClock <= snapshotMax {
				continue
			}
			walBeyondSnapshot = true
			walTailIDs = append(walTailIDs, entry.VectorID)
			if err := coll.loadVersion(entry.VectorID, Version{
				Quantized:    fromWALQuantized(entry.Quantized),
				RawHash:      append([]byte(nil), entry.RawHash...),
				Sparse:       fromWALSparse(entry.Sparse),
				Children:     fromWALChildren(entry.Children),
				dim:          entry.Dim,
				Text:         entry.Text,
				Metadata:     cloneMetadata(entry.Metadata),
				LamportClock: entry.LamportClock,
				ActorID:      entry.ActorID,
				WallClock:    entry.WallClock,
				Tombstone:    entry.Kind == walpkg.EntryTombstone,
			}); err != nil {
				_ = reader.Close()
				return nil, err
			}
			// Seed the streamer from the WAL tail (clock > snapshotMax). Entries
			// are already clock-ordered (appends use a monotonic clock), and the
			// strict > snapshotMax bound means no duplicate with the snapshot
			// seed above. When there is no snapshot, snapshotMax == 0 so every
			// replayed entry seeds the streamer.
			if db.streamer != nil {
				db.streamer.Record(name, entry)
			}
		}
		if err := reader.Err(); err != nil {
			_ = reader.Close()
			return nil, err
		}
		if err := reader.Close(); err != nil {
			return nil, err
		}
	}
	// HNSW cache adoption / incremental WAL catch-up / build (D6).
	if coll.indexType == IndexHNSW {
		coll.deferHNSWBuild = false
		if err := db.finishHNSWLoad(coll, snapshotMax, walBeyondSnapshot, walTailIDs); err != nil {
			return nil, err
		}
	}

	coll.mu.Lock()
	coll.dirty = false
	coll.mu.Unlock()
	if coll.dim != meta.Dim || coll.bitWidth != meta.BitWidth || coll.seed != meta.Seed {
		if err := db.persistCollectionMeta(name, coll); err != nil {
			return nil, err
		}
	}
	return coll, nil
}

// finishHNSWLoad adopts a fresh graph.hnsw cache for an HNSW collection,
// catches it up incrementally from WAL tail deltas when entries arrived after
// the last snapshot, or falls back to a clean rebuild from the flat live codes.
// The snapshot+WAL stay authoritative, so a stale/corrupt cache only costs a
// rebuild, never a wrong result.
func (db *DB) finishHNSWLoad(coll *Collection, snapshotMax uint64, walBeyondSnapshot bool, walTailIDs []string) error {
	coll.mu.Lock()
	defer coll.mu.Unlock()

	flat, ok := coll.index.(*index)
	if !ok {
		// Nothing live (empty collection) or already a graph: build only if flat.
		if coll.index == nil {
			return nil
		}
		if _, isHW := coll.index.(*hnswIndex); isHW {
			return nil
		}
	}

	if flat != nil && !walBeyondSnapshot {
		if hw := db.tryAdoptFreshHNSW(coll, flat, snapshotMax); hw != nil {
			coll.index = hw
			if cacheAdoptHook != nil {
				cacheAdoptHook()
			}
			return nil
		}
	}

	// Incremental HNSW WAL catch-up: adopt the base graph.hnsw at snapshotMax
	// and apply only the WAL delta mutations instead of rebuilding the entire graph.
	if flat != nil && walBeyondSnapshot && snapshotMax > 0 && len(walTailIDs) > 0 {
		if hw := db.tryAdoptIncrementalHNSWLocked(coll, flat, snapshotMax, walTailIDs); hw != nil {
			coll.index = hw
			if cacheAdoptHook != nil {
				cacheAdoptHook()
			}
			return nil
		}
	}

	// Rebuild the graph from the flat live codes (cache stale/absent/corrupt).
	if cacheRebuildHook != nil {
		cacheRebuildHook()
	}
	coll.rebuildHNSWFromFlatLocked(flat)
	return nil
}

// tryAdoptFreshHNSW returns the adopted cached graph when the .tqi sibling is fresh
// (lamport == snapshotMax) and node counts match; otherwise nil. The flat passed in
// (built during deferred load) provides the live codes the loaded graph wraps.
func (db *DB) tryAdoptFreshHNSW(coll *Collection, flat *index, snapshotMax uint64) *hnswIndex {
	hnswPath := db.collectionHNSWPath(coll.name)
	if _, err := os.Stat(hnswPath); err != nil {
		return nil // no graph cache
	}
	cachedFlat, idxLamport, err := db.tryLoadCollectionIndex(coll.name)
	if err != nil || cachedFlat == nil {
		return nil // no/corrupt .tqi -> graph cache is not fresh (option (i))
	}
	if idxLamport != snapshotMax {
		return nil // .tqi stale relative to the snapshot
	}
	if cachedFlat.Len() != flat.Len() {
		return nil // node-count mismatch
	}
	// Load the graph over the cached flat (which carries the persisted live codes,
	// ordered to match the saved layers). A CRC/version/count failure -> rebuild.
	hw, err := loadHNSWFile(hnswPath, cachedFlat, coll.hnswParamsOrDefault())
	if err != nil {
		return nil
	}
	return hw
}

// tryAdoptIncrementalHNSWLocked loads the base HNSW graph persisted at
// snapshotMax and applies only the WAL tail delta IDs (adds, updates, deletes).
// Caller holds coll.mu. Returns nil on any cache miss or mismatch so the caller
// falls back cleanly to a full rebuild.
func (db *DB) tryAdoptIncrementalHNSWLocked(coll *Collection, flat *index, snapshotMax uint64, walTailIDs []string) *hnswIndex {
	hnswPath := db.collectionHNSWPath(coll.name)
	if _, err := os.Stat(hnswPath); err != nil {
		return nil
	}
	cachedFlat, idxLamport, err := db.tryLoadCollectionIndex(coll.name)
	if err != nil || cachedFlat == nil || idxLamport != snapshotMax {
		return nil
	}
	hw, err := loadHNSWFile(hnswPath, cachedFlat, coll.hnswParamsOrDefault())
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(walTailIDs))
	for _, id := range walTailIDs {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		versions := coll.history[id]
		if len(versions) == 0 {
			hw.Remove(id)
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			hw.Remove(id)
			continue
		}
		if latest.Quantized == nil || len(latest.Children) > 0 {
			return nil
		}
		hw.AddQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
	}
	if hw.Len() != flat.Len() {
		return nil
	}
	return hw
}

// rebuildHNSWFromFlatLocked builds the HNSW graph from the flat index's live codes
// and installs it as the collection's index. Caller holds coll.mu.
func (c *Collection) rebuildHNSWFromFlatLocked(flat *index) {
	params := c.hnswParamsOrDefault()
	hw := newHNSWIndexWithQuantizer(c.quantizerLocked(c.dim), params)
	if flat != nil {
		for _, e := range flat.snapshotEntries() {
			if e.child {
				continue
			}
			hw.AddQuantized(e.id, e.qv, e.text, e.metadata, e.version)
		}
	}
	c.index = hw
}

func (c *Collection) hnswParamsOrDefault() HNSWParams {
	params := c.hnsw
	if params.M == 0 && params.EfConstruction == 0 && params.EfSearch == 0 {
		return defaultHNSWParams()
	}
	return params
}

func (db *DB) newCollection(name string, meta collectionMeta) (*Collection, error) {
	if meta.BitWidth == 0 {
		meta.BitWidth = db.manifest.DefaultBitWidth
	}
	if meta.Seed == 0 {
		meta.Seed = generateSeed()
	}
	if err := os.MkdirAll(db.collectionDir(name), 0o755); err != nil {
		return nil, err
	}
	manager, err := walpkg.NewManagerWithConfig(walpkg.ManagerConfig{
		Dir:             db.collectionWALDir(name),
		MaxSegmentBytes: db.walSegmentSize,
		SyncMode:        db.walSyncMode,
	})
	if err != nil {
		return nil, err
	}
	indexType := IndexFlat
	if meta.IndexType == "hnsw" {
		indexType = IndexHNSW
	}
	hnsw := defaultHNSWParams()
	if meta.HNSW != nil {
		hnsw = *meta.HNSW
	}
	// Derive coldTier from the manifest field (back-compat: absent = derive from RawStore).
	var tier coldTierMode
	switch meta.ColdTier {
	case "recompute":
		tier = coldRecompute
	case "none":
		tier = coldNone
	case "raw":
		tier = coldRaw
	default:
		// v0.3.x manifest has no ColdTier field. Derive from RawStore.
		if meta.RawStore {
			tier = coldRaw
		} else {
			tier = coldNone
		}
	}

	var bm25 *bm25Index
	if meta.AutoBM25 {
		bm25 = newBM25Index()
	}
	coll := &Collection{
		db:              db,
		name:            name,
		bitWidth:        meta.BitWidth,
		seed:            meta.Seed,
		encoder:         db.encoder,
		rawStoreEnabled: meta.RawStore,
		sparseEnabled:   meta.SparseEnabled,
		autoBM25:        meta.AutoBM25,
		bm25:            bm25,
		indexType:       indexType,
		hnsw:            hnsw,
		history:         make(map[string][]Version),
		sparseSet:       make(map[string]*SparseVector),
		clock:           newHLC(db.manifest.ActorID),
		wal:             manager,
		dim:             meta.Dim,
		viewCache:       newViewLRU(viewCacheSize),
		coldTier:        tier,
		rerankDepth:     meta.RerankDepth,
	}
	// Open the raw store only for coldRaw mode. Skip for coldNone and coldRecompute.
	if tier == coldRaw {
		store, err := rawstore.Open(db.rawStoreDir(name))
		if err != nil {
			_ = manager.Close()
			return nil, err
		}
		coll.rawStore = store
	}
	return coll, nil
}

func (db *DB) pruneWAL(name string) error {
	db.mu.RLock()
	coll := db.collections[name]
	db.mu.RUnlock()
	if coll == nil || coll.wal == nil {
		return nil
	}
	return coll.wal.PruneAndReset()
}

func (db *DB) pruneSnapshots(name, keep string) error {
	matches, err := filepath.Glob(filepath.Join(db.collectionDir(name), "snapshot-*.csdb"))
	if err != nil {
		return err
	}
	for _, match := range matches {
		if match == keep {
			continue
		}
		if err := os.Remove(match); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (db *DB) collectionDir(name string) string {
	return filepath.Join(db.path, "collections", name)
}

func (db *DB) collectionIndexDir(name string) string {
	return filepath.Join(db.collectionDir(name), "index")
}

func (db *DB) collectionIndexPath(name string) string {
	return filepath.Join(db.collectionIndexDir(name), "quantized.tqi")
}

func (db *DB) collectionHNSWPath(name string) string {
	return filepath.Join(db.collectionIndexDir(name), "graph.hnsw")
}

func (db *DB) collectionWALDir(name string) string {
	return filepath.Join(db.collectionDir(name), "wal")
}

func (db *DB) rawStoreDir(name string) string {
	return filepath.Join(db.collectionDir(name), "raw")
}

func validCollectionName(name string) bool {
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == ".." {
		return false
	}
	return !strings.Contains(name, string(os.PathSeparator))
}

func applyRuntimeConfig(m *manifest, provider EmbeddingProvider, peers []string, shards []ShardAssignment) error {
	if m.Collections == nil {
		m.Collections = make(map[string]collectionMeta)
	}
	desired := describeEmbeddingProvider(provider)
	// Decompose the comparison into explicit {ID, Dim} fields so that the new
	// BackendFingerprint field (empty in v0.3.x manifests) cannot break reopen of
	// existing collections.
	switch {
	case m.Embedding.ID == "":
		m.Embedding = desired
	case m.Embedding.ID != desired.ID || m.Embedding.Dim != desired.Dim:
		return fmt.Errorf("corkscrewdb: embedding config mismatch: manifest=%s/%d runtime=%s/%d", m.Embedding.ID, m.Embedding.Dim, desired.ID, desired.Dim)
	default:
		// §9.4 backend-fingerprint fast-fail: enforce only when at least one
		// collection is in recompute mode AND both fingerprints are non-empty.
		// An empty persisted fingerprint (v0.3.x manifest) is "no stored
		// fingerprint to check" — never mismatch. A raw/none-only manifest
		// ignores fingerprint diffs entirely.
		if m.Embedding.BackendFingerprint != "" && desired.BackendFingerprint != "" &&
			m.Embedding.BackendFingerprint != desired.BackendFingerprint {
			for _, meta := range m.Collections {
				if meta.ColdTier == "recompute" {
					return fmt.Errorf("%w: persisted=%q active=%q",
						ErrRecomputeBackendMismatch,
						m.Embedding.BackendFingerprint,
						desired.BackendFingerprint)
				}
			}
		}
		// Backfill the fingerprint when the stored one is empty but the
		// runtime provides one (e.g. upgrading from v0.3.x or a provider
		// that gained BackendFingerprint() support after manifest creation).
		if m.Embedding.BackendFingerprint == "" && desired.BackendFingerprint != "" {
			m.Embedding.BackendFingerprint = desired.BackendFingerprint
		}
	}
	if len(m.Shards) > 0 || len(shards) > 0 {
		activeShards := m.Shards
		if len(shards) > 0 {
			activeShards = shards
		}
		normalized, err := normalizeShardAssignments(activeShards)
		if err != nil {
			return err
		}
		m.Shards = normalized
	}
	activePeers := m.Peers
	if len(peers) > 0 {
		activePeers = peers
	}
	activePeers = sanitizePeers(append(append([]string(nil), activePeers...), peersFromShardAssignments(m.Shards)...))
	if len(activePeers) > 0 {
		m.Peers = activePeers
	}
	return nil
}

func describeEmbeddingProvider(provider EmbeddingProvider) embeddingConfig {
	if provider == nil {
		return embeddingConfig{ID: "none", Dim: 0}
	}
	cfg := embeddingConfig{Dim: provider.Dim()}
	if named, ok := provider.(providerIdentifier); ok {
		cfg.ID = named.ProviderID()
	} else {
		cfg.ID = reflect.TypeOf(provider).String()
	}
	if fp, ok := provider.(backendFingerprintProvider); ok {
		cfg.BackendFingerprint = fp.BackendFingerprint()
	}
	return cfg
}

func sanitizePeers(peers []string) []string {
	if len(peers) == 0 {
		return nil
	}
	out := make([]string, 0, len(peers))
	seen := make(map[string]struct{}, len(peers))
	for _, peer := range peers {
		peer = strings.TrimSpace(peer)
		if peer == "" {
			continue
		}
		if _, ok := seen[peer]; ok {
			continue
		}
		seen[peer] = struct{}{}
		out = append(out, peer)
	}
	return out
}

// reserve-only: wired in the Performance phase
func (db *DB) tryLoadCollectionIndex(name string) (*index, uint64, error) {
	path := db.collectionIndexPath(name)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	return loadIndexFile(path)
}
