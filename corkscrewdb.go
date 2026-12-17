package corkscrewdb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"m31labs.dev/corkscrewdb/rawstore"
	"m31labs.dev/corkscrewdb/replica"
	snap "m31labs.dev/corkscrewdb/snapshot"
	walpkg "m31labs.dev/corkscrewdb/wal"
	"m31labs.dev/turboquant"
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
	provider        EmbeddingProvider
	providerSet     bool
	defaultBits     int
	walSegmentSize  int64
	walSyncMode     WALSyncMode
	peers           []string
	shards          []ShardAssignment
	token           string
	disableFileLock bool
	reranker        Reranker
	replMaxEntries  int
	checkpointEvery time.Duration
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

// WithDisableFileLock disables the exclusive directory LOCK file on Open.
// Intended only for crash-simulation tests or read-only forensic inspection.
func WithDisableFileLock() Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.disableFileLock = true
	})
}

// WithDefaultBitWidth sets the default quantization bit width used for new
// collections when WithBitWidth is not explicitly specified (minimum 2).
func WithDefaultBitWidth(bits int) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.defaultBits = bits
	})
}

// WithReplicationMaxEntries bounds how many replication entries the streamer
// retains per collection (n <= 0 means unlimited, the default). Followers whose
// pull predates the retained window receive replica.ErrPullTooOld and must
// fall back to a snapshot catch-up.
func WithReplicationMaxEntries(n int) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		if n < 0 {
			n = 0
		}
		cfg.replMaxEntries = n
	})
}

// WithCheckpointInterval enables background auto-checkpointing: every
// interval the DB persists a snapshot for each collection and resets its WAL.
// d <= 0 disables the background loop (the default).
func WithCheckpointInterval(d time.Duration) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		if d < 0 {
			d = 0
		}
		cfg.checkpointEvery = d
	})
}

// WithReranker configures a default second-stage Reranker (for example
// *EosCrossEncoderReranker) on the DB instance for hybrid and server-side queries.
func WithReranker(r Reranker) Option {
	return dbOptionFunc(func(cfg *dbConfig) {
		cfg.reranker = r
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
	lock           *fileLock
	entityLocks    *EntityLockManager
	reranker       Reranker

	mu          sync.RWMutex
	manifest    manifest
	collections map[string]*Collection
	dropping    map[string]chan struct{} // entries being closed and removed, guarded by mu
	peerClients map[string]remoteClient
	streamer    *replica.Streamer
	closed      bool
	readOnly    bool

	// route is the immutable routing snapshot (local id, peers, shard layout,
	// remote targets, rebalance freeze) served lock-free to the hot federation
	// paths. It is rebuilt and atomically swapped under mu whenever serveAddr,
	// peers, manifest.Shards, or the rebalance state mutates; see federation.go.
	route atomic.Pointer[routingSnapshot]

	// peerDial deduplicates concurrent cold peer dials per address
	// (singleflight). Guarded by peerDialMu, not db.mu, so the dial itself
	// never runs under db.mu.
	peerDialMu sync.Mutex
	peerDial   map[string]*peerDialCall

	// rebalance holds the in-memory 2PC rebalance state (epoch / phase /
	// coordinator / pending layout), guarded by db.mu and mirrored to the
	// manifest on FROZEN/PREPARED transitions for crash recovery.
	rebalanceOrchestrateMu sync.Mutex
	rebalance              rebalanceState

	// rebalanceHooks is a test-only injectable set of function seams used to
	// deterministically interleave the 2PC phases (freeze barrier, gainer pull,
	// durable decide) without time.Sleep. Nil in production.
	rebalanceHooks *rebalanceHooks

	// checkpointStop/checkpointDone manage the optional background
	// auto-checkpoint goroutine started by WithCheckpointInterval.
	checkpointStop chan struct{}
	checkpointDone chan struct{}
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

type matryoshkaMeta struct {
	Auto            bool  `json:"auto,omitempty"`
	BandDims        []int `json:"band_dims,omitempty"`
	BandBits        []int `json:"band_bits,omitempty"`
	UniformBits     int   `json:"uniform_bits,omitempty"`
	Rounds          int   `json:"rounds,omitempty"`
	ShortlistFactor int   `json:"shortlist_factor,omitempty"`
}

type collectionMeta struct {
	BitWidth      int             `json:"bit_width"`
	Seed          int64           `json:"seed"`
	Dim           int             `json:"dim"`
	RawStore      bool            `json:"raw_store"`
	SparseEnabled bool            `json:"sparse_enabled"`
	AutoBM25      bool            `json:"auto_bm25,omitempty"`
	IndexType     string          `json:"index_type"` // "flat" | "hnsw"
	HNSW          *HNSWParams     `json:"hnsw,omitempty"`
	ColdTier      string          `json:"cold_tier,omitempty"`    // "raw" | "none" | "recompute"; absent = v0.3.x compat
	RerankDepth   int             `json:"rerank_depth,omitempty"` // 0 = no rerank (default)
	Matryoshka    *matryoshkaMeta `json:"matryoshka,omitempty"`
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
	if cfg.defaultBits < 2 {
		return nil, errors.New("corkscrewdb: default bit width must be >= 2")
	}
	if !cfg.providerSet {
		cfg.provider = newDefaultProvider()
	}
	cleanPath := filepath.Clean(path)
	if err := ensureDBDir(cleanPath); err != nil {
		return nil, err
	}
	var dirLock *fileLock
	if !cfg.disableFileLock {
		var err error
		dirLock, err = acquireFileLock(cleanPath)
		if err != nil {
			return nil, err
		}
	}
	var openDB *DB
	closeOnErr := true
	releaseLockOnErr := true
	defer func() {
		if closeOnErr {
			if openDB != nil {
				for _, c := range openDB.collections {
					_ = c.close()
				}
				_ = openDB.closePeerClients()
			}
			if !cfg.providerSet && cfg.provider != nil {
				_ = cfg.provider.Close()
			}
		}
		if releaseLockOnErr && dirLock != nil {
			_ = dirLock.Close()
		}
	}()
	manifestData, created, err := loadOrCreateManifestState(cleanPath, cfg.defaultBits)
	if err != nil {
		return nil, err
	}
	beforeRuntime := manifestData
	if err := applyRuntimeConfig(&manifestData, cfg.provider, cfg.peers, cfg.shards); err != nil {
		return nil, err
	}
	manifestChanged := !reflect.DeepEqual(beforeRuntime, manifestData)

	db := &DB{
		path:           cleanPath,
		provider:       cfg.provider,
		encoder:        newEncoder(cfg.provider),
		providerSet:    cfg.providerSet,
		walSegmentSize: cfg.walSegmentSize,
		walSyncMode:    cfg.walSyncMode,
		peers:          append([]string(nil), manifestData.Peers...),
		token:          cfg.token,
		lock:           dirLock,
		entityLocks:    NewEntityLockManager(),
		reranker:       cfg.reranker,
		manifest:       manifestData,
		collections:    make(map[string]*Collection),
		peerClients:    make(map[string]remoteClient),
		streamer:       replica.NewStreamer(),
	}
	db.rebalance = rebalanceStateFromManifest(manifestData)
	if cfg.replMaxEntries > 0 {
		db.streamer.SetMaxEntriesPerCollection(cfg.replMaxEntries)
	}
	openDB = db
	// DB not yet published: build the initial routing snapshot from the final
	// manifest/peers/rebalance state before any concurrent reader can exist.
	db.route.Store(db.buildRoutingSnapshotLocked())
	// Persist the manifest once when it was just created or applyRuntimeConfig
	// actually changed it. The previous unconditional save re-fsynced a
	// no-op manifest on every Open (and twice on first creation).
	if created || manifestChanged {
		if err := db.saveManifest(); err != nil {
			return nil, err
		}
	}

	if err := db.loadAllCollections(manifestData.Collections); err != nil {
		return nil, err
	}
	db.startCheckpointLoop(cfg.checkpointEvery)

	// Recover a non-IDLE pending rebalance left behind by a crash (§5.3). Remote
	// (Connect) clients never drive a local rebalance, so skip them.
	if db.remote == nil {
		if err := db.recoverPendingRebalance(); err != nil {
			return nil, err
		}
	}
	closeOnErr = false
	releaseLockOnErr = false
	return db, nil
}

// OpenReadOnly opens an existing CorkScrewDB at path in read-only mode.
// It never creates or writes the database directory or manifest, acquires a
// shared (rather than exclusive) file lock, and loads collections without a
// WAL writer. Mutations on the returned DB or its collections fail with
// ErrReadOnly.
func OpenReadOnly(path string, opts ...Option) (*DB, error) {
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
	if cfg.defaultBits < 2 {
		return nil, errors.New("corkscrewdb: default bit width must be >= 2")
	}
	if !cfg.providerSet {
		cfg.provider = newDefaultProvider()
	}
	cleanPath := filepath.Clean(path)
	// Load (never create) the manifest first so a missing database fails with
	// os.ErrNotExist without creating a LOCK file or any other file.
	manifestData, err := loadManifestOnly(cleanPath)
	if err != nil {
		if !cfg.providerSet && cfg.provider != nil {
			_ = cfg.provider.Close()
		}
		return nil, err
	}
	var dirLock *fileLock
	if !cfg.disableFileLock {
		var err error
		dirLock, err = acquireReadFileLock(cleanPath)
		if err != nil {
			if !cfg.providerSet && cfg.provider != nil {
				_ = cfg.provider.Close()
			}
			return nil, err
		}
	}
	var openDB *DB
	closeOnErr := true
	releaseLockOnErr := true
	defer func() {
		if closeOnErr {
			if openDB != nil {
				for _, c := range openDB.collections {
					_ = c.close()
				}
				_ = openDB.closePeerClients()
			}
			if !cfg.providerSet && cfg.provider != nil {
				_ = cfg.provider.Close()
			}
		}
		if releaseLockOnErr && dirLock != nil {
			_ = dirLock.Close()
		}
	}()
	// Work on a copy of the loaded manifest; applyRuntimeConfig mutates only
	// this in-memory copy and nothing is written to disk.
	manifestCopy := manifestData
	if err := applyRuntimeConfig(&manifestCopy, cfg.provider, cfg.peers, cfg.shards); err != nil {
		return nil, err
	}
	db := &DB{
		path:           cleanPath,
		provider:       cfg.provider,
		encoder:        newEncoder(cfg.provider),
		providerSet:    cfg.providerSet,
		walSegmentSize: cfg.walSegmentSize,
		walSyncMode:    cfg.walSyncMode,
		peers:          append([]string(nil), manifestCopy.Peers...),
		token:          cfg.token,
		lock:           dirLock,
		entityLocks:    NewEntityLockManager(),
		reranker:       cfg.reranker,
		manifest:       manifestCopy,
		collections:    make(map[string]*Collection),
		peerClients:    make(map[string]remoteClient),
		// streamer deliberately nil: a read-only DB never records replication
		// entries, and loadCollection skips streamer seeding when it is nil.
		readOnly: true,
	}
	db.rebalance = rebalanceStateFromManifest(manifestCopy)
	openDB = db
	db.route.Store(db.buildRoutingSnapshotLocked())
	// Deliberately no saveManifest(), ensureDBDir(), or recoverPendingRebalance().
	if err := db.loadAllCollections(manifestCopy.Collections); err != nil {
		return nil, err
	}
	closeOnErr = false
	releaseLockOnErr = false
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

retryLookup:
	// Fast path: with no options there is nothing to validate or re-apply, so
	// an existing collection can be served under a read lock. db.mu is
	// released before existing.mu is taken, preserving the global
	// c.mu -> db.mu lock order (never db.mu -> c.mu). A miss falls through to
	// the full create path below, which re-checks under the write lock.
	if len(opts) == 0 {
		db.mu.RLock()
		if db.closed {
			db.mu.RUnlock()
			return &Collection{err: errors.New("corkscrewdb: database is closed"), db: db, encoder: db.encoder}
		}
		if ch, ok := db.dropping[name]; ok {
			db.mu.RUnlock()
			<-ch
			goto retryLookup
		}
		existing, ok := db.collections[name]
		db.mu.RUnlock()
		if ok {
			existing.mu.Lock()
			closed := existing.closed
			existing.mu.Unlock()
			if closed {
				return &Collection{db: db, name: name, encoder: db.encoder, err: fmt.Errorf("corkscrewdb: collection %q is closed", name)}
			}
			return existing
		}
	}

	var optCfg collectionConfig
	for _, opt := range opts {
		if opt != nil {
			opt.applyCollection(&optCfg)
		}
	}
	if optCfg.matryoshkaEnabled {
		if err := validateMatryoshkaSpec(optCfg.matryoshkaSpec); err != nil {
			return &Collection{db: db, name: name, encoder: db.encoder, err: err}
		}
	}

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return &Collection{err: errors.New("corkscrewdb: database is closed"), db: db, encoder: db.encoder}
	}

	if ch, ok := db.dropping[name]; ok {
		db.mu.Unlock()
		<-ch
		goto retryLookup
	}

	if existing, ok := db.collections[name]; ok {
		// Release db.mu before acquiring existing.mu to enforce the global
		// lock hierarchy (c.mu -> db.mu via snapshot + persistCollectionMeta,
		// never db.mu -> c.mu).
		db.mu.Unlock()

		existing.mu.Lock()
		if existing.closed {
			existing.mu.Unlock()
			return &Collection{db: db, name: name, encoder: db.encoder, err: fmt.Errorf("corkscrewdb: collection %q is closed", name)}
		}
		makeErr := func(err error) *Collection {
			return &Collection{
				db:       db,
				name:     name,
				bitWidth: existing.bitWidth,
				seed:     existing.seed,
				encoder:  db.encoder,
				err:      err,
			}
		}
		if optCfg.seed < 0 {
			existing.mu.Unlock()
			return makeErr(errors.New("corkscrewdb: quantizer seed must be >= 0"))
		}
		if optCfg.bitWidth != 0 && optCfg.bitWidth != existing.bitWidth {
			bw := existing.bitWidth
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists with bit width %d", name, bw))
		}
		if optCfg.seed != 0 && optCfg.seed != existing.seed {
			sd := existing.seed
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists with quantizer seed %d", name, sd))
		}
		if optCfg.rawStoreSet && optCfg.rawStore != existing.rawStoreEnabled {
			rs := existing.rawStoreEnabled
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists with raw store %v", name, rs))
		}
		if optCfg.recomputeSet && existing.coldTier != coldRecompute {
			ct := coldTierString(existing.coldTier)
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists with cold tier %q", name, ct))
		}
		// WithSparse on an existing non-sparse collection is a silent no-op that
		// later surfaces as a confusing SearchMulti rejection; report a clear
		// mismatch instead, mirroring the seed/bitWidth/rawStore checks above.
		if optCfg.sparseEnabled && !existing.sparseEnabled {
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists without the sparse channel (WithSparse)", name))
		}
		// WithIndexType that disagrees with the persisted index type is likewise a
		// silent drop today; surface it. (Switching index type is RebuildIndex's
		// job, not a re-open option.)
		if optCfg.indexTypeSet && optCfg.indexType != existing.indexType {
			it := indexTypeString(existing.indexType)
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: collection %q already exists with index type %q", name, it))
		}
		if optCfg.matryoshkaEnabled && existing.dim > 0 && optCfg.matryoshkaSpec.Dim() != existing.dim {
			dim := existing.dim
			existing.mu.Unlock()
			return makeErr(fmt.Errorf("corkscrewdb: Matryoshka spec dim %d does not match existing collection dim %d", optCfg.matryoshkaSpec.Dim(), dim))
		}

		// Re-apply runtime-only scorer options under existing.mu.
		if optCfg.scorer != nil {
			existing.scorer = optCfg.scorer
		}
		if optCfg.autoGPUScorer {
			existing.autoGPUScorer = true
		}

		metaDirty := false
		if optCfg.matryoshkaEnabled {
			if existing.matryoshka != nil && matryoshkaSpecsEqual(existing.matryoshka.spec, optCfg.matryoshkaSpec) {
				existing.matryoshka.setShortlistFactor(optCfg.matryoshkaShortMul)
				if existing.autoMatryoshka || existing.matryoshkaShort != optCfg.matryoshkaShortMul {
					metaDirty = true
				}
				existing.autoMatryoshka = false
				existing.matryoshkaShort = optCfg.matryoshkaShortMul
			} else {
				mat := newMatryoshkaIndex(optCfg.matryoshkaSpec, existing.seed, optCfg.matryoshkaShortMul)
				if existing.dim > 0 && len(existing.history) > 0 {
					mat.markDirty()
				}
				existing.matryoshka = mat
				existing.autoMatryoshka = false
				existing.matryoshkaShort = optCfg.matryoshkaShortMul
				metaDirty = true
			}
		} else if optCfg.autoMatryoshka && !existing.autoMatryoshka && existing.matryoshka == nil {
			existing.autoMatryoshka = true
			existing.matryoshkaShort = optCfg.matryoshkaShortMul
			if existing.dim > 0 {
				if spec, ok := DefaultMatryoshkaSpec(existing.dim); ok {
					mat := newMatryoshkaIndex(spec, existing.seed, optCfg.matryoshkaShortMul)
					if len(existing.history) > 0 {
						mat.markDirty()
					}
					existing.matryoshka = mat
				}
			}
			metaDirty = true
		}
		// Enable auto-BM25 on an existing collection lazily by backfilling its
		// inverted index from live history and persisting the manifest flag.
		if optCfg.autoBM25 && !existing.autoBM25 {
			existing.enableAutoBM25Locked()
			metaDirty = true
		}
		var snapMeta collectionMeta
		if metaDirty {
			snapMeta = existing.snapshotMetaLocked()
		}
		existing.mu.Unlock()

		if metaDirty && !db.readOnly {
			if err := db.persistCollectionMeta(name, snapMeta); err != nil {
				return makeErr(err)
			}
		}
		return existing
	}
	defer db.mu.Unlock()

	if db.readOnly {
		return &Collection{db: db, name: name, encoder: db.encoder, readOnly: true, err: ErrReadOnly}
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
	if cfg.matryoshkaEnabled {
		meta.Matryoshka = matryoshkaMetaFromConfig(false, cfg.matryoshkaSpec, cfg.matryoshkaShortMul)
	} else if cfg.autoMatryoshka {
		meta.Matryoshka = matryoshkaMetaFromConfig(true, turboquant.MatryoshkaSpec{}, cfg.matryoshkaShortMul)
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
		coll.matryoshkaShort = cfg.matryoshkaShortMul
	} else if cfg.autoMatryoshka {
		coll.autoMatryoshka = true
		coll.matryoshkaShort = cfg.matryoshkaShortMul
	}
	meta.Seed = coll.seed
	meta.Matryoshka = matryoshkaMetaFromCollection(coll)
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
	if db.readOnly {
		return ErrReadOnly
	}
	if db.remote != nil {
		if err := db.remote.DropCollection(name); err != nil {
			return err
		}
		db.mu.Lock()
		delete(db.collections, name)
		db.mu.Unlock()
		return nil
	}
	// Invariant: never acquire db.mu while holding c.mu (persistCollectionMeta /
	// saveManifest take db.mu, and they are called from under c.mu by the write
	// path). coll.close() -> persistSnapshot does its own c.mu dance, so we MUST
	// release db.mu before calling close()/os.RemoveAll, exactly like Close().
	// Holding db.mu across close() reintroduces the db.mu->c.mu vs c.mu->db.mu
	// AB-BA deadlock with a concurrent first-write.
	for {
		db.mu.Lock()
		if ch, ok := db.dropping[name]; ok {
			db.mu.Unlock()
			<-ch
			continue
		}
		coll, ok := db.collections[name]
		if !ok {
			db.mu.Unlock()
			return nil
		}
		if db.dropping == nil {
			db.dropping = make(map[string]chan struct{})
		}
		done := make(chan struct{})
		db.dropping[name] = done
		delete(db.collections, name)
		delete(db.manifest.Collections, name)
		saveErr := db.saveManifestLocked()
		db.mu.Unlock()

		var closeErr, removeErr error
		func() {
			defer func() {
				db.mu.Lock()
				delete(db.dropping, name)
				close(done)
				db.mu.Unlock()
			}()
			closeErr = coll.close()
			removeErr = os.RemoveAll(db.collectionDir(name))
		}()
		return errors.Join(saveErr, closeErr, removeErr)
	}
}

// Close flushes snapshots and closes all active WAL writers.
func (db *DB) Close() error {
	if db == nil {
		return nil
	}
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	collections := make([]*Collection, 0, len(db.collections))
	for _, coll := range db.collections {
		collections = append(collections, coll)
	}
	remote := db.remote
	dirLock := db.lock
	db.lock = nil
	stopCheckpoint := db.checkpointStop
	doneCheckpoint := db.checkpointDone
	db.checkpointStop = nil
	db.mu.Unlock()
	if stopCheckpoint != nil {
		close(stopCheckpoint)
		<-doneCheckpoint
	}

	var errs []error
	if remote != nil {
		if err := remote.Close(); err != nil {
			errs = append(errs, err)
		}
		return errors.Join(errs...)
	}
	errs = append(errs, closeCollectionsParallel(collections)...)
	if err := db.closePeerClients(); err != nil {
		errs = append(errs, err)
	}
	if err := db.encoder.Close(); err != nil {
		errs = append(errs, err)
	}
	if dirLock != nil {
		if err := dirLock.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// closeCollectionsParallel closes collections concurrently, bounded by
// GOMAXPROCS, and returns their errors in slice order. Collections own
// independent WAL/raw-store state, so closing them in parallel is safe.
func closeCollectionsParallel(collections []*Collection) []error {
	if len(collections) == 0 {
		return nil
	}
	errs := make([]error, len(collections))
	if len(collections) == 1 {
		errs[0] = collections[0].close()
	} else {
		workers := runtime.GOMAXPROCS(0)
		if workers > len(collections) {
			workers = len(collections)
		}
		if workers < 1 {
			workers = 1
		}
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		for i, coll := range collections {
			wg.Add(1)
			sem <- struct{}{}
			go func(i int, coll *Collection) {
				defer wg.Done()
				defer func() { <-sem }()
				errs[i] = coll.close()
			}(i, coll)
		}
		wg.Wait()
	}
	out := errs[:0]
	for _, err := range errs {
		if err != nil {
			out = append(out, err)
		}
	}
	return out
}

// loadAllCollections loads every persisted collection concurrently, bounded
// by GOMAXPROCS, and registers the results in db.collections. Names are
// processed in sorted order so the returned error is deterministic. On
// failure the successfully loaded collections stay registered so the
// caller's error-path cleanup closes them.
func (db *DB) loadAllCollections(metas map[string]collectionMeta) error {
	if len(metas) == 0 {
		return nil
	}
	names := make([]string, 0, len(metas))
	for name := range metas {
		names = append(names, name)
	}
	slices.Sort(names)

	type loadResult struct {
		coll *Collection
		err  error
	}
	results := make([]loadResult, len(names))
	workers := runtime.GOMAXPROCS(0)
	if workers > len(names) {
		workers = len(names)
	}
	if workers < 1 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, name string) {
			defer wg.Done()
			defer func() { <-sem }()
			coll, err := db.loadCollection(name, metas[name])
			results[i] = loadResult{coll: coll, err: err}
		}(i, name)
	}
	wg.Wait()

	for i, name := range names {
		if results[i].coll != nil {
			db.collections[name] = results[i].coll
		}
	}
	for i := range names {
		if results[i].err != nil {
			return results[i].err
		}
	}
	return nil
}

// Reranker returns the default second-stage Reranker configured via WithReranker, if any.
func (db *DB) Reranker() Reranker {
	if db == nil {
		return nil
	}
	return db.reranker
}

// DefaultBitWidth returns the database's manifest default quantization bit width.
func (db *DB) DefaultBitWidth() int {
	if db == nil {
		return defaultBitWidth
	}
	db.mu.RLock()
	bw := db.manifest.DefaultBitWidth
	db.mu.RUnlock()
	if bw < 2 {
		return defaultBitWidth
	}
	return bw
}

// EntityLocks returns the local AST entity lock manager for embedded DBs.
func (db *DB) EntityLocks() *EntityLockManager {
	if db == nil {
		return nil
	}
	return db.entityLocks
}

// AcquireEntityLock claims an exclusive AST entity (or file) lease on either a
// local DB or a remote gRPC client.
func (db *DB) AcquireEntityLock(req EntityLockRequest) (EntityLease, error) {
	if db == nil {
		return EntityLease{}, errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return EntityLease{}, errors.New("corkscrewdb: database is closed")
	}
	if db.remote != nil {
		return db.remote.AcquireEntityLock(req)
	}
	return db.entityLocks.Acquire(req)
}

// RenewEntityLock extends an active AST entity lease on a local or remote DB.
func (db *DB) RenewEntityLock(leaseID, owner string, ttl time.Duration) (EntityLease, error) {
	if db == nil {
		return EntityLease{}, errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return EntityLease{}, errors.New("corkscrewdb: database is closed")
	}
	if db.remote != nil {
		return db.remote.RenewEntityLock(leaseID, owner, ttl)
	}
	return db.entityLocks.Renew(leaseID, owner, ttl)
}

// ReleaseEntityLock frees an active AST entity lease on a local or remote DB.
func (db *DB) ReleaseEntityLock(leaseID, owner string) error {
	if db == nil {
		return errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return errors.New("corkscrewdb: database is closed")
	}
	if db.remote != nil {
		return db.remote.ReleaseEntityLock(leaseID, owner)
	}
	return db.entityLocks.Release(leaseID, owner)
}

// ListEntityLocks lists active AST entity leases (filtered to filePath when non-empty).
func (db *DB) ListEntityLocks(filePath string) ([]EntityLease, error) {
	if db == nil {
		return nil, errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return nil, errors.New("corkscrewdb: database is closed")
	}
	if db.remote != nil {
		return db.remote.ListEntityLocks(filePath)
	}
	return db.entityLocks.List(filePath), nil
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
	m, created, err := loadOrCreateManifestState(path, defaultBits)
	if err != nil {
		return manifest{}, err
	}
	if created {
		if err := writeManifest(filepath.Join(path, "manifest.json"), m); err != nil {
			return manifest{}, err
		}
	}
	return m, nil
}

// loadOrCreateManifestState loads the manifest at path, or fabricates a fresh
// one (created=true) WITHOUT writing it. Open applies runtime config to the
// fabricated manifest and persists it exactly once, instead of writing the
// bare skeleton here and then fsyncing again after the config is applied.
func loadOrCreateManifestState(path string, defaultBits int) (manifest, bool, error) {
	manifestPath := filepath.Join(path, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return manifest{}, false, err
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
		return m, true, nil
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return manifest{}, false, err
	}
	if m.FormatVersion < 2 {
		return manifest{}, false, fmt.Errorf("%w: manifest format version %d", ErrFormatTooOld, m.FormatVersion)
	}
	if m.Collections == nil {
		m.Collections = make(map[string]collectionMeta)
	}
	if m.DefaultBitWidth == 0 {
		m.DefaultBitWidth = defaultBits
	}
	return m, false, nil
}

// loadManifestOnly loads an existing manifest.json without ever creating or
// writing it. A missing manifest fails with an error wrapping os.ErrNotExist.
func loadManifestOnly(path string) (manifest, error) {
	manifestPath := filepath.Join(path, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return manifest{}, err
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
		m.DefaultBitWidth = defaultBitWidth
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
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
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
	if err := os.Chmod(tmp, 0o644); err != nil {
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
	if err := dir.Sync(); err != nil && !isDirSyncUnsupported(err) {
		_ = dir.Close()
		return err
	}
	return dir.Close()
}

// isDirSyncUnsupported reports whether a directory fsync failure only means the
// filesystem does not support fsync on directories (EINVAL / ENOTSUP), in which
// case the rename is as durable as the platform allows and the error is ignored.
func isDirSyncUnsupported(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP)
}

func (db *DB) saveManifestLocked() error {
	if db.readOnly {
		return ErrReadOnly
	}
	return writeManifest(filepath.Join(db.path, "manifest.json"), db.manifest)
}

func (db *DB) persistCollectionMeta(name string, meta collectionMeta) error {
	if db.readOnly {
		return nil
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if _, ok := db.collections[name]; !ok {
		// Collection was dropped concurrently; do not resurrect it in manifest.json.
		return nil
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
		Quantized:    snapshotToWALQuantized(v.Quantized),
		Dim:          dim,
		RawHash:      v.RawHash,
		Sparse:       snapshotToWALSparse(v.Sparse),
		Children:     snapshotToWALChildren(v.Children),
		Text:         v.Text,
		Metadata:     v.Metadata,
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
	// streamerBatch accumulates the snapshot seed plus the WAL tail; it is
	// recorded with one RecordBatch call per collection after replay instead
	// of a lock + sorted insert per entry.
	var streamerBatch []replica.Entry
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
			coll.preSizeForSnapshot(len(data.Records))
			// Snapshot history is loaded under one lock acquisition with a single
			// hoisted clock witness instead of per-record Witness calls.
			if err := coll.loadSnapshotRecords(data, db.streamer != nil, name, &streamerBatch); err != nil {
				return nil, err
			}
			// Streamer.Record assumes append order is clock order (pullLocked
			// binary-searches ascending), but snapshot history is emitted in
			// (id, clock) order. Sort the seed batch by LamportClock; the WAL
			// tail appended below carries strictly greater clocks, so the
			// combined batch stays non-decreasing.
			sort.SliceStable(streamerBatch, func(i, j int) bool {
				return streamerBatch[i].LamportClock < streamerBatch[j].LamportClock
			})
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
		// A 0-byte segment carries no entries (e.g. a freshly rotated segment
		// that never received a commit). Skip it without opening a reader.
		if info, statErr := os.Stat(segment); statErr == nil && info.Size() == 0 {
			continue
		}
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
				streamerBatch = append(streamerBatch, replica.Entry{Entry: entry})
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
	// Seed the replication streamer once per collection from the combined
	// snapshot + WAL-tail batch (sorted, strictly-greater tail clocks).
	if db.streamer != nil && len(streamerBatch) > 0 {
		db.streamer.RecordBatch(name, streamerBatch)
	}
	// HNSW cache adoption / incremental WAL catch-up / build (D6).
	if coll.indexType == IndexHNSW {
		coll.deferHNSWBuild = false
		if err := db.finishHNSWLoad(coll, snapshotMax, walBeyondSnapshot, walTailIDs); err != nil {
			return nil, err
		}
	}
	if coll.matryoshka != nil {
		matPath := db.collectionMatryoshkaPath(name)
		if codes, matLamport, loadErr := loadMatryoshkaFileWithQuantizer(matPath, coll.matryoshka.spec, coll.seed, coll.matryoshka.quantizer, snapshotMax); loadErr == nil && matLamport == snapshotMax {
			coll.matryoshka.loadCachedCodes(codes)
			if walBeyondSnapshot {
				for _, tid := range walTailIDs {
					coll.matryoshka.invalidateCodes(tid)
				}
			}
		}
	}

	coll.mu.Lock()
	coll.dirty = false
	needPersist := coll.dim != meta.Dim || coll.bitWidth != meta.BitWidth || coll.seed != meta.Seed
	var snapMeta collectionMeta
	if needPersist {
		snapMeta = coll.snapshotMetaLocked()
	}
	coll.mu.Unlock()
	if needPersist && !db.readOnly {
		if err := db.persistCollectionMeta(name, snapMeta); err != nil {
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
	cachedFlat, idxLamport, err := db.tryLoadCollectionIndex(coll.name, coll.quantizer, snapshotMax)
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
	cachedFlat, idxLamport, err := db.tryLoadCollectionIndex(coll.name, coll.quantizer, snapshotMax)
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
	if !db.readOnly {
		if err := os.MkdirAll(db.collectionDir(name), 0o755); err != nil {
			return nil, err
		}
	}
	var manager *walpkg.Manager
	if !db.readOnly {
		var err error
		manager, err = walpkg.NewManagerWithConfig(walpkg.ManagerConfig{
			Dir:             db.collectionWALDir(name),
			MaxSegmentBytes: db.walSegmentSize,
			SyncMode:        db.walSyncMode,
		})
		if err != nil {
			return nil, err
		}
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
		readOnly:        db.readOnly,
	}
	if meta.Matryoshka != nil {
		coll.autoMatryoshka = meta.Matryoshka.Auto
		coll.matryoshkaShort = meta.Matryoshka.ShortlistFactor
		if len(meta.Matryoshka.BandDims) > 0 && (!meta.Matryoshka.Auto || coll.dim > 0) {
			spec := turboquant.MatryoshkaSpec{
				BandDims:    append([]int(nil), meta.Matryoshka.BandDims...),
				BandBits:    append([]int(nil), meta.Matryoshka.BandBits...),
				UniformBits: meta.Matryoshka.UniformBits,
				Rounds:      meta.Matryoshka.Rounds,
			}
			coll.matryoshka = newMatryoshkaIndex(spec, coll.seed, meta.Matryoshka.ShortlistFactor)
		} else if meta.Matryoshka.Auto && coll.dim > 0 {
			if spec, ok := DefaultMatryoshkaSpec(coll.dim); ok {
				coll.matryoshka = newMatryoshkaIndex(spec, coll.seed, meta.Matryoshka.ShortlistFactor)
			}
		}
	}
	// Open the raw store only for coldRaw mode. Skip for coldNone and coldRecompute.
	if tier == coldRaw {
		var store *rawstore.Store
		var err error
		if db.readOnly {
			store, err = rawstore.OpenReadOnly(db.rawStoreDir(name))
		} else {
			store, err = rawstore.Open(db.rawStoreDir(name))
		}
		if err != nil {
			if manager != nil {
				_ = manager.Close()
			}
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

func (db *DB) collectionMatryoshkaPath(name string) string {
	return filepath.Join(db.collectionIndexDir(name), "matryoshka.mqi")
}

func coldTierString(t coldTierMode) string {
	switch t {
	case coldRecompute:
		return "recompute"
	case coldNone:
		return "none"
	default:
		return "raw"
	}
}

func validateMatryoshkaSpec(spec turboquant.MatryoshkaSpec) error {
	if len(spec.BandDims) == 0 {
		return errors.New("corkscrewdb: MatryoshkaSpec requires at least one band")
	}
	for i, d := range spec.BandDims {
		if d < 2 {
			return fmt.Errorf("corkscrewdb: MatryoshkaSpec band %d dim must be >= 2, got %d", i, d)
		}
	}
	if spec.Rounds < 0 {
		return fmt.Errorf("corkscrewdb: MatryoshkaSpec rounds must be >= 0, got %d", spec.Rounds)
	}
	if _, err := spec.ResolvedBits(); err != nil {
		return fmt.Errorf("corkscrewdb: invalid MatryoshkaSpec: %w", err)
	}
	return nil
}

func matryoshkaSpecsEqual(a, b turboquant.MatryoshkaSpec) bool {
	if !slices.Equal(a.BandDims, b.BandDims) || a.Rounds != b.Rounds {
		return false
	}
	bitsA, errA := a.ResolvedBits()
	bitsB, errB := b.ResolvedBits()
	if errA == nil && errB == nil {
		return slices.Equal(bitsA, bitsB)
	}
	return a.UniformBits == b.UniformBits && slices.Equal(a.BandBits, b.BandBits)
}

func matryoshkaMetaFromConfig(auto bool, spec turboquant.MatryoshkaSpec, shortlistFactor int) *matryoshkaMeta {
	return &matryoshkaMeta{
		Auto:            auto,
		BandDims:        append([]int(nil), spec.BandDims...),
		BandBits:        append([]int(nil), spec.BandBits...),
		UniformBits:     spec.UniformBits,
		Rounds:          spec.Rounds,
		ShortlistFactor: shortlistFactor,
	}
}

func matryoshkaMetaFromCollection(c *Collection) *matryoshkaMeta {
	if c == nil || (!c.autoMatryoshka && c.matryoshka == nil) {
		return nil
	}
	if c.matryoshka != nil {
		return matryoshkaMetaFromConfig(c.autoMatryoshka, c.matryoshka.spec, c.matryoshka.getShortlistFactor())
	}
	return &matryoshkaMeta{
		Auto:            c.autoMatryoshka,
		ShortlistFactor: c.matryoshkaShort,
	}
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
// tryLoadCollectionIndex loads the cached flat index, reusing the\n// collection's already-built quantizer (skipping a duplicate O(dim^2) build)\n// and bailing early when the cache lamport is older than snapshotMax. The\n// caller (finishHNSWLoad) holds coll.mu, so reading coll.quantizer is safe.
func (db *DB) tryLoadCollectionIndex(name string, q *turboquant.IPQuantizer, snapshotMax uint64) (*index, uint64, error) {
	path := db.collectionIndexPath(name)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	idx, maxLamport, _, _, err := loadIndexFileV3WithQuantizer(path, q, snapshotMax)
	return idx, maxLamport, err
}

// preSizeForSnapshot pre-sizes the collection's history and index maps from
// the snapshot record count so the bulk load does not rehash repeatedly.
// Called once before loadSnapshotRecords, while the collection is unpublished.
func (c *Collection) preSizeForSnapshot(records int) {
	if records <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.history) == 0 {
		c.history = make(map[string][]Version, records)
	}
	if c.sparseSet != nil && len(c.sparseSet) == 0 {
		c.sparseSet = make(map[string]*SparseVector, records)
	}
}

// loadSnapshotRecords replays every snapshot version into the collection under a
// single witness of the snapshot's maximum clock, and (when seed is set) appends
// the streamer seed entries to batch. Per-version Lamport witnessing is a no-op
// after the hoisted witness because every version clock is <= MaxLamport.
func (c *Collection) loadSnapshotRecords(data snap.Data, seed bool, name string, batch *[]replica.Entry) error {
	c.clock.WitnessBatchMax(data.MaxLamport)
	for _, record := range data.Records {
		for _, version := range record.Versions {
			if err := c.loadVersion(record.ID, Version{
				Quantized:    fromSnapshotQuantized(version.Quantized),
				RawHash:      version.RawHash,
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
				return err
			}
			// Seed the replication streamer from snapshot live history
			// (clock <= snapshotMax). PruneAndReset deletes pre-snapshot WAL
			// segments, so the WAL tail alone cannot reconstruct this history;
			// the snapshot seed is required (§4.2).
			if seed {
				*batch = append(*batch, replica.Entry{Entry: synthWALEntry(name, record.ID, data.Dim, version)})
			}
		}
	}
	return nil
}

// snapshotToWALQuantized converts a snapshot quantized payload straight to the
// WAL representation in one copy (no intermediate turboquant value).
func snapshotToWALQuantized(qv *snap.QuantizedVector) *walpkg.QuantizedVector {
	if qv == nil {
		return nil
	}
	return &walpkg.QuantizedVector{MSE: qv.MSE, Signs: qv.Signs, ResNorm: qv.ResNorm, Norm: qv.Norm}
}

// snapshotToWALSparse converts a snapshot sparse block to the WAL form without
// an intermediate SparseVector.
func snapshotToWALSparse(sb *snap.SparseBlock) *walpkg.SparseBlock {
	if sb == nil {
		return nil
	}
	return &walpkg.SparseBlock{Indices: sb.Indices, Values: sb.Values}
}

// snapshotToWALChildren converts snapshot children to WAL children in one pass.
func snapshotToWALChildren(children []snap.ChildVector) []walpkg.ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]walpkg.ChildVector, len(children))
	for i, child := range children {
		out[i] = walpkg.ChildVector{
			ID:        child.ID,
			Quantized: snapshotToWALQuantized(child.Quantized),
			Dim:       child.Dim,
			Text:      child.Text,
			Metadata:  child.Metadata,
		}
	}
	return out
}

// EmbeddingConfig describes the embedding provider a database was opened with.
type EmbeddingConfig struct {
	ID                 string
	Dim                int
	BackendFingerprint string
}

// EmbeddingConfig returns the embedding provider identity recorded for this DB.
func (db *DB) EmbeddingConfig() EmbeddingConfig {
	if db == nil {
		return EmbeddingConfig{}
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	e := db.manifest.Embedding
	return EmbeddingConfig{ID: e.ID, Dim: e.Dim, BackendFingerprint: e.BackendFingerprint}
}

// DBStats aggregates counters across the DB's collections, their WALs, raw
// stores and the replication streamer.
type DBStats struct {
	Collections   int
	Entries       int // total versions held across all collections
	WALAppends    uint64
	WALBatches    uint64
	WALFsyncs     uint64
	WALBytes      uint64
	RawPuts       uint64
	RawDedups     uint64
	RawFsyncs     uint64
	RawLocalHits  uint64
	RawRemoteHits uint64
	// StreamerMaxEntries is the configured per-collection replication retention
	// (WithReplicationMaxEntries; 0 = unlimited).
	StreamerMaxEntries int
}

// Stats returns aggregated counters for the database. It is safe to call
// concurrently and on a closed DB (counters then reflect the final state).
func (db *DB) Stats() DBStats {
	var out DBStats
	if db == nil {
		return out
	}
	db.mu.RLock()
	colls := make([]*Collection, 0, len(db.collections))
	for _, c := range db.collections {
		colls = append(colls, c)
	}
	streamer := db.streamer
	db.mu.RUnlock()

	out.Collections = len(colls)
	for _, c := range colls {
		c.mu.RLock()
		for _, versions := range c.history {
			out.Entries += len(versions)
		}
		wal := c.wal
		rs := c.rawStore
		c.mu.RUnlock()
		if wal != nil {
			st := wal.Stats()
			out.WALAppends += st.Appends
			out.WALBatches += st.Batches
			out.WALFsyncs += st.Fsyncs
			out.WALBytes += st.BytesWritten
		}
		if rs != nil {
			st := rs.Stats()
			out.RawPuts += st.Puts
			out.RawDedups += st.Dedups
			out.RawFsyncs += st.Fsyncs
			out.RawLocalHits += st.LocalHits
			out.RawRemoteHits += st.RemoteFetches
		}
	}
	if streamer != nil {
		out.StreamerMaxEntries = streamer.MaxEntriesPerCollection()
	}
	return out
}

// Checkpoint durably persists a snapshot for every open collection and resets
// each collection's WAL. It is a no-op error on read-only or closed DBs.
func (db *DB) Checkpoint() error {
	if db == nil {
		return errors.New("corkscrewdb: nil database")
	}
	if db.isClosed() {
		return errors.New("corkscrewdb: database is closed")
	}
	if db.readOnly {
		return ErrReadOnly
	}
	if db.remote != nil {
		return errors.New("corkscrewdb: checkpoint is not supported on remote clients")
	}
	db.mu.RLock()
	colls := make([]*Collection, 0, len(db.collections))
	for _, c := range db.collections {
		colls = append(colls, c)
	}
	db.mu.RUnlock()
	var errs []error
	for _, c := range colls {
		if err := c.Checkpoint(); err != nil {
			errs = append(errs, fmt.Errorf("checkpoint %q: %w", c.name, err))
		}
	}
	return errors.Join(errs...)
}

// startCheckpointLoop launches the background auto-checkpoint goroutine when
// interval > 0. It must be called once, before the DB is returned to callers.
func (db *DB) startCheckpointLoop(interval time.Duration) {
	if interval <= 0 || db.readOnly || db.remote != nil {
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	db.mu.Lock()
	db.checkpointStop = stop
	db.checkpointDone = done
	db.mu.Unlock()
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				_ = db.Checkpoint()
			}
		}
	}()
}
