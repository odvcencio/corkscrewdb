package corkscrewdb

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"m31labs.dev/corkscrewdb/replica"
	walpkg "m31labs.dev/corkscrewdb/wal"
	"m31labs.dev/turboquant"
)

// replicaPullResponse aliases replica.PullResponse so the pull handlers do not
// have to qualify it everywhere.
type replicaPullResponse = replica.PullResponse

var ErrUnauthorized = errors.New("corkscrewdb: unauthorized")

type RPCInfoRequest struct {
	Token string
}

type RPCInfoResponse struct {
	PackageVersion string
	Embedding      embeddingConfig
	Peers          []string
	Collections    []RPCCollectionInfo
	Shards         []ShardAssignment
}

type RPCCollectionInfo struct {
	Name     string
	BitWidth int
}

type RPCEmpty struct{}

type RPCEnsureCollectionRequest struct {
	Token                 string
	Name                  string
	BitWidth              int
	Seed                  int64
	AutoBM25              bool
	SparseEnabled         bool
	IndexType             string
	WithoutRawStore       bool
	RecomputeRawFromText  bool
	RerankDepth           int
	AutoMatryoshka        bool
	MatryoshkaShortlist   int
	MatryoshkaBandDims    []int
	MatryoshkaBandBits    []int
	MatryoshkaUniformBits int
	MatryoshkaRounds      int
	HNSWM                 int
	HNSWEfConstruction    int
	HNSWEfSearch          int
}

type RPCPutBatchRequest struct {
	Token      string
	Internal   bool
	Collection string
	Entries    []BatchEntry
}

type RPCFusionConfig struct {
	Kind         string
	RRFK         int
	DenseWeight  float32
	SparseWeight float32
	BM25Weight   float32
}

type RPCSearchMultiRequest struct {
	Token             string
	Internal          bool
	Collection        string
	Text              string
	Dense             []float32
	Sparse            *SparseVector
	Filters           []RPCFilter
	Fusion            *RPCFusionConfig
	K                 int
	UseAt             bool
	AtLamport         uint64
	UseServerReranker bool
	RerankCandidates  int
}

type RPCSearchBM25Request struct {
	Token      string
	Internal   bool
	Collection string
	Query      string
	K          int
	Filters    []RPCFilter
	UseAt      bool
	AtLamport  uint64
}

type RPCSearchPrefixRequest struct {
	Token      string
	Internal   bool
	Collection string
	Query      string
	PrefixDim  int
	K          int
	Filters    []RPCFilter
	UseAt      bool
	AtLamport  uint64
}

type RPCSearchPrefixVectorRequest struct {
	Token       string
	Internal    bool
	Collection  string
	QueryPrefix []float32
	K           int
	Filters     []RPCFilter
	UseAt       bool
	AtLamport   uint64
}

type RPCAcquireEntityLockRequest struct {
	Token     string
	FilePath  string
	Entity    string
	Source    []byte
	StartByte uint32
	EndByte   uint32
	Owner     string
	TTL       time.Duration
}

type RPCRenewEntityLockRequest struct {
	Token   string
	LeaseID string
	Owner   string
	TTL     time.Duration
}

type RPCReleaseEntityLockRequest struct {
	Token   string
	LeaseID string
	Owner   string
}

type RPCListEntityLocksRequest struct {
	Token    string
	FilePath string
}

type RPCEntityLockResponse struct {
	Lease           EntityLease
	Conflict        bool
	Holder          EntityLease
	RequestedFile   string
	RequestedEntity string
}

type RPCListEntityLocksResponse struct {
	Leases []EntityLease
}

type RPCPutRequest struct {
	Token      string
	Internal   bool
	Collection string
	ID         string
	Entry      Entry
}

type RPCPutVectorRequest struct {
	Token      string
	Internal   bool
	Collection string
	ID         string
	Vector     []float32
	Text       string
	Metadata   map[string]string
}

type RPCDeleteRequest struct {
	Token      string
	Internal   bool
	Collection string
	ID         string
}

type RPCFilter struct {
	Op     uint8
	Key    string
	Value  string
	Values []string
	MaxVal string
	HasMin bool
	HasMax bool
}

type RPCSearchRequest struct {
	Token      string
	Internal   bool
	Collection string
	Query      string
	K          int
	Filters    []RPCFilter
	UseAt      bool
	AtLamport  uint64
}

type RPCSearchVectorRequest struct {
	Token      string
	Internal   bool
	Collection string
	Query      []float32
	K          int
	Filters    []RPCFilter
	UseAt      bool
	AtLamport  uint64
}

type RPCSearchResponse struct {
	Results []SearchResult
}

type RPCHistoryRequest struct {
	Token      string
	Internal   bool
	Collection string
	ID         string
	UseAt      bool
	AtLamport  uint64
}

type RPCHistoryResponse struct {
	Versions []Version
}

// Connect opens a remote CorkScrewDB client over gRPC.
func Connect(addr string, opts ...Option) (*DB, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, errors.New("corkscrewdb: address is required")
	}
	cfg := dbConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt.applyDB(&cfg)
		}
	}
	if cfg.providerSet {
		return nil, errors.New("corkscrewdb: Connect does not accept WithProvider")
	}

	client, err := newGRPCClient(addr, cfg.token)
	if err != nil {
		return nil, err
	}
	info, err := client.Info()
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	return &DB{
		path:        addr,
		remote:      client,
		token:       cfg.token,
		reranker:    cfg.reranker,
		peers:       append([]string(nil), info.Peers...),
		manifest:    manifest{ModuleVersion: info.PackageVersion, Embedding: info.Embedding, Shards: cloneShardAssignments(info.Shards)},
		collections: make(map[string]*Collection),
	}, nil
}

// Serve exposes the DB over gRPC.
func (db *DB) Serve(listener net.Listener) error {
	if db == nil {
		return errors.New("corkscrewdb: nil database")
	}
	if db.remote != nil {
		return errors.New("corkscrewdb: remote clients cannot serve")
	}
	db.registerServeAddr(listener.Addr().String())
	return serveGRPC(db, listener)
}

// ServeContext exposes the DB over gRPC and drains in-flight RPCs with a
// bounded graceful stop when ctx is canceled.
func (db *DB) ServeContext(ctx context.Context, listener net.Listener) error {
	if db == nil {
		return errors.New("corkscrewdb: nil database")
	}
	if db.remote != nil {
		return errors.New("corkscrewdb: remote clients cannot serve")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	db.registerServeAddr(listener.Addr().String())
	return serveGRPCContext(ctx, db, listener)
}

// ListenAndServe binds a TCP listener and serves requests until the listener closes.
func (db *DB) ListenAndServe(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return db.Serve(listener)
}

func ensureReqFromCollectionConfig(name string, cfg collectionConfig) RPCEnsureCollectionRequest {
	req := RPCEnsureCollectionRequest{
		Name:                 name,
		BitWidth:             cfg.bitWidth,
		Seed:                 cfg.seed,
		AutoBM25:             cfg.autoBM25,
		SparseEnabled:        cfg.sparseEnabled,
		WithoutRawStore:      cfg.rawStoreSet && !cfg.rawStore,
		RecomputeRawFromText: cfg.recomputeSet,
		RerankDepth:          cfg.rerankDepth,
		AutoMatryoshka:       cfg.autoMatryoshka,
		MatryoshkaShortlist:  cfg.matryoshkaShortMul,
	}
	if cfg.indexTypeSet {
		req.IndexType = indexTypeString(cfg.indexType)
	}
	if cfg.hnswSet {
		req.HNSWM = cfg.hnsw.M
		req.HNSWEfConstruction = cfg.hnsw.EfConstruction
		req.HNSWEfSearch = cfg.hnsw.EfSearch
	}
	if cfg.matryoshkaEnabled {
		req.MatryoshkaBandDims = append([]int(nil), cfg.matryoshkaSpec.BandDims...)
		req.MatryoshkaBandBits = append([]int(nil), cfg.matryoshkaSpec.BandBits...)
		req.MatryoshkaUniformBits = cfg.matryoshkaSpec.UniformBits
		req.MatryoshkaRounds = cfg.matryoshkaSpec.Rounds
	}
	return req
}

func (db *DB) remoteCollection(name string, opts ...CollectionOption) *Collection {
	var cfg collectionConfig
	for _, opt := range opts {
		if opt != nil {
			opt.applyCollection(&cfg)
		}
	}

	// needEnsure reports whether the cached collection's ensured config
	// differs from cfg in a way the server must be (re-)told about.
	// Callers must hold db.mu (read or write); the predicate reads
	// existing.* and existing.remoteEnsured.* which the slow path below
	// mutates under db.mu.Lock.
	needEnsure := func(existing *Collection) bool {
		ensured := existing.remoteEnsured
		return ensured == nil ||
			(cfg.bitWidth != 0 && existing.bitWidth == 0) ||
			(cfg.seed != 0 && cfg.seed != ensured.seed) ||
			(cfg.rawStoreSet && (!ensured.rawStoreSet || cfg.rawStore != ensured.rawStore)) ||
			(cfg.coldTierSet && (!ensured.coldTierSet || cfg.coldTier != ensured.coldTier)) ||
			(cfg.sparseEnabled && !existing.sparseEnabled) ||
			(cfg.autoBM25 && !existing.autoBM25) ||
			(cfg.indexTypeSet && (!ensured.indexTypeSet || cfg.indexType != ensured.indexType)) ||
			(cfg.rerankDepth > 1 && cfg.rerankDepth != ensured.rerankDepth) ||
			(cfg.autoMatryoshka && !existing.autoMatryoshka && !ensured.matryoshkaEnabled) ||
			(cfg.matryoshkaEnabled && (!ensured.matryoshkaEnabled || !matryoshkaSpecsEqual(cfg.matryoshkaSpec, ensured.matryoshkaSpec)))
	}
	bitWidthMismatch := func(existing *Collection) bool {
		return cfg.bitWidth != 0 && existing.bitWidth != 0 && cfg.bitWidth != existing.bitWidth
	}

	// Fast path: a cached collection that is already ensured with a
	// compatible config needs no RPC at all. db.mu.RLock lets concurrent
	// readers share this check instead of serializing on the exclusive lock.
	db.mu.RLock()
	if existing, ok := db.collections[name]; ok {
		if bitWidthMismatch(existing) {
			db.mu.RUnlock()
			return &Collection{db: db, name: name, remote: db.remote, err: fmt.Errorf("corkscrewdb: collection %q already exists with bit width %d", name, existing.bitWidth)}
		}
		if !needEnsure(existing) {
			db.mu.RUnlock()
			return existing
		}
	}
	db.mu.RUnlock()

	// Slow path: EnsureCollection is a blocking RPC, so it runs with no
	// db.mu held. Holding the lock across it would stall every other
	// collection lookup (and RemoteInfo/DropCollection) for the RPC's
	// duration and risk lock-order stalls against the server side.
	// Ensure is idempotent, so racing goroutines for the same collection
	// may both RPC; the install/merge below re-checks under db.mu.Lock.
	if err := db.remote.EnsureCollection(ensureReqFromCollectionConfig(name, cfg)); err != nil {
		return &Collection{db: db, name: name, remote: db.remote, err: err}
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if existing, ok := db.collections[name]; ok {
		if bitWidthMismatch(existing) {
			return &Collection{db: db, name: name, remote: db.remote, err: fmt.Errorf("corkscrewdb: collection %q already exists with bit width %d", name, existing.bitWidth)}
		}
		if existing.remoteEnsured == nil {
			copyCfg := cfg
			existing.remoteEnsured = &copyCfg
		} else {
			if cfg.bitWidth != 0 && existing.bitWidth == 0 {
				existing.bitWidth = cfg.bitWidth
				existing.remoteEnsured.bitWidth = cfg.bitWidth
			}
			if cfg.seed != 0 {
				existing.remoteEnsured.seed = cfg.seed
			}
			if cfg.rawStoreSet {
				existing.remoteEnsured.rawStoreSet = true
				existing.remoteEnsured.rawStore = cfg.rawStore
			}
			if cfg.coldTierSet {
				existing.remoteEnsured.coldTierSet = true
				existing.remoteEnsured.coldTier = cfg.coldTier
			}
			if cfg.sparseEnabled {
				existing.sparseEnabled = true
				existing.remoteEnsured.sparseEnabled = true
			}
			if cfg.autoBM25 {
				existing.autoBM25 = true
				existing.remoteEnsured.autoBM25 = true
			}
			if cfg.indexTypeSet {
				existing.indexType = cfg.indexType
				existing.remoteEnsured.indexTypeSet = true
				existing.remoteEnsured.indexType = cfg.indexType
			}
			if cfg.rerankDepth > 1 {
				existing.remoteEnsured.rerankDepth = cfg.rerankDepth
			}
			if cfg.autoMatryoshka {
				existing.autoMatryoshka = true
				existing.remoteEnsured.autoMatryoshka = true
			}
			if cfg.matryoshkaEnabled {
				existing.remoteEnsured.matryoshkaEnabled = true
				existing.remoteEnsured.matryoshkaSpec = cfg.matryoshkaSpec
			}
		}
		return existing
	}

	ensuredCopy := cfg
	coll := &Collection{
		db:             db,
		name:           name,
		bitWidth:       cfg.bitWidth,
		seed:           cfg.seed,
		sparseEnabled:  cfg.sparseEnabled,
		autoBM25:       cfg.autoBM25,
		autoMatryoshka: cfg.autoMatryoshka,
		indexType:      cfg.indexType,
		remote:         db.remote,
		remoteEnsured:  &ensuredCopy,
	}
	db.collections[name] = coll
	return coll
}

type transportServer struct {
	db *DB
}

func (s *transportServer) Info(req RPCInfoRequest, resp *RPCInfoResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	info, err := s.db.RemoteInfo()
	if err != nil {
		return err
	}
	info.PackageVersion = PackageVersion
	*resp = info
	return nil
}

func (s *transportServer) DropCollection(req RPCEnsureCollectionRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	return s.db.DropCollection(req.Name)
}

func (s *transportServer) EnsureCollection(req RPCEnsureCollectionRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	opts := make([]CollectionOption, 0, 8)
	if req.BitWidth != 0 {
		opts = append(opts, WithBitWidth(req.BitWidth))
	}
	if req.Seed != 0 {
		// Pin the producer's quantizer seed so a replication-bootstrapped
		// collection agrees on codes (§2.3).
		opts = append(opts, WithQuantizerSeed(req.Seed))
	}
	if req.AutoBM25 {
		opts = append(opts, WithAutoBM25())
	}
	if req.SparseEnabled {
		opts = append(opts, WithSparse())
	}
	if req.IndexType == "hnsw" {
		opts = append(opts, WithIndexType(IndexHNSW))
	} else if req.IndexType == "flat" {
		opts = append(opts, WithIndexType(IndexFlat))
	}
	if req.HNSWM > 0 || req.HNSWEfConstruction > 0 || req.HNSWEfSearch > 0 {
		opts = append(opts, WithHNSWParams(HNSWParams{
			M:              req.HNSWM,
			EfConstruction: req.HNSWEfConstruction,
			EfSearch:       req.HNSWEfSearch,
		}))
	}
	if req.WithoutRawStore {
		opts = append(opts, WithoutRawStore())
	}
	if req.RecomputeRawFromText {
		opts = append(opts, WithRecomputeRawFromText())
	}
	if req.RerankDepth > 0 {
		opts = append(opts, WithRerank(req.RerankDepth))
	}
	if len(req.MatryoshkaBandDims) > 0 {
		opts = append(opts, WithMatryoshkaPrefixFunnel(turboquant.MatryoshkaSpec{
			BandDims:    append([]int(nil), req.MatryoshkaBandDims...),
			BandBits:    append([]int(nil), req.MatryoshkaBandBits...),
			UniformBits: req.MatryoshkaUniformBits,
			Rounds:      req.MatryoshkaRounds,
		}, req.MatryoshkaShortlist))
	} else if req.AutoMatryoshka {
		opts = append(opts, WithAutoMatryoshka(req.MatryoshkaShortlist))
	}
	coll := s.db.Collection(req.Name, opts...)
	return coll.err
}

func (s *transportServer) PutBatch(req RPCPutBatchRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	if !req.Internal {
		for _, e := range req.Entries {
			if err := s.requireLocalOwner(req.Collection, e.ID); err != nil {
				return err
			}
		}
	}
	return s.db.Collection(req.Collection).putBatch(req.Entries, !req.Internal)
}

func (s *transportServer) Put(req RPCPutRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	if req.Internal {
		// Trust the client's routing: apply locally with no owner re-check and no
		// re-fan-out (the federating client already resolved the owner). This
		// breaks the fan-out loop (§6.1, risk 6).
		return s.db.Collection(req.Collection).put(req.ID, req.Entry, false)
	}
	if err := s.requireLocalOwner(req.Collection, req.ID); err != nil {
		return err
	}
	return s.db.Collection(req.Collection).put(req.ID, req.Entry, false)
}

func (s *transportServer) PutVector(req RPCPutVectorRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	cfg := putVectorConfig{text: req.Text, metadata: req.Metadata}
	if req.Internal {
		return s.db.Collection(req.Collection).putVectorRequest(req.ID, req.Vector, cfg, false)
	}
	if err := s.requireLocalOwner(req.Collection, req.ID); err != nil {
		return err
	}
	return s.db.Collection(req.Collection).putVectorRequest(req.ID, req.Vector, cfg, false)
}

// requireLocalOwner rejects a non-internal direct-client write to a key the
// local node does not own (the server does NOT fan out; only a federating
// client fans out, §6.1). When the node is not federating (single node /
// no shards) every key is locally owned.
func (s *transportServer) requireLocalOwner(collection, id string) error {
	if !s.db.shouldFederate() {
		return nil
	}
	if s.db.isLocalOwner(collection, id) {
		return nil
	}
	return ErrWrongOwner
}

func (s *transportServer) Search(req RPCSearchRequest, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	if req.UseAt {
		results, err := coll.At(req.AtLamport).Search(req.Query, req.K, fromRPCFilters(req.Filters)...)
		resp.Results = results
		return err
	}
	results, err := coll.search(req.Query, req.K, fromRPCFilters(req.Filters), !req.Internal)
	resp.Results = results
	return err
}

func (s *transportServer) SearchVector(req RPCSearchVectorRequest, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	if req.UseAt {
		results, err := coll.At(req.AtLamport).SearchVector(req.Query, req.K, fromRPCFilters(req.Filters)...)
		resp.Results = results
		return err
	}
	results, err := coll.searchVector(req.Query, req.K, fromRPCFilters(req.Filters), !req.Internal)
	resp.Results = results
	return err
}

func (s *transportServer) SearchMulti(req RPCSearchMultiRequest, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	mq := MultiQuery{
		Text:             req.Text,
		Dense:            cloneVector(req.Dense),
		Sparse:           cloneSparseVector(req.Sparse),
		Filters:          fromRPCFilters(req.Filters),
		Fusion:           fromRPCFusionConfig(req.Fusion),
		RerankCandidates: req.RerankCandidates,
	}
	if req.UseServerReranker {
		mq.Reranker = s.db.Reranker()
	}
	if req.UseAt {
		results, err := coll.At(req.AtLamport).SearchMulti(mq, req.K)
		resp.Results = results
		return err
	}
	results, err := coll.SearchMulti(mq, req.K)
	resp.Results = results
	return err
}

func (s *transportServer) SearchPrefix(req RPCSearchPrefixRequest, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	filters := fromRPCFilters(req.Filters)
	if req.UseAt {
		results, err := coll.At(req.AtLamport).SearchPrefix(req.Query, req.PrefixDim, req.K, filters...)
		resp.Results = results
		return err
	}
	results, err := coll.SearchPrefix(req.Query, req.PrefixDim, req.K, filters...)
	resp.Results = results
	return err
}

func (s *transportServer) SearchPrefixVector(req RPCSearchPrefixVectorRequest, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	filters := fromRPCFilters(req.Filters)
	if req.UseAt {
		results, err := coll.At(req.AtLamport).SearchPrefixVector(req.QueryPrefix, req.K, filters...)
		resp.Results = results
		return err
	}
	results, err := coll.SearchPrefixVector(req.QueryPrefix, req.K, filters...)
	resp.Results = results
	return err
}

func (s *transportServer) SearchBM25(req RPCSearchBM25Request, resp *RPCSearchResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	filters := fromRPCFilters(req.Filters)
	if req.UseAt {
		results, err := coll.At(req.AtLamport).SearchBM25(req.Query, req.K, filters...)
		resp.Results = results
		return err
	}
	results, err := coll.SearchBM25(req.Query, req.K, filters...)
	resp.Results = results
	return err
}

func (s *transportServer) AcquireEntityLock(req RPCAcquireEntityLockRequest, resp *RPCEntityLockResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	lease, err := s.db.AcquireEntityLock(EntityLockRequest{
		FilePath:  req.FilePath,
		Entity:    req.Entity,
		Source:    req.Source,
		StartByte: req.StartByte,
		EndByte:   req.EndByte,
		Owner:     req.Owner,
		TTL:       req.TTL,
	})
	var conflict *EntityLockConflictError
	if errors.As(err, &conflict) {
		*resp = RPCEntityLockResponse{
			Conflict:        true,
			Holder:          conflict.Holder,
			RequestedFile:   conflict.RequestedFile,
			RequestedEntity: conflict.RequestedEntity,
		}
		return nil
	}
	if err != nil {
		return err
	}
	*resp = RPCEntityLockResponse{Lease: lease}
	return nil
}

func (s *transportServer) RenewEntityLock(req RPCRenewEntityLockRequest, resp *RPCEntityLockResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	lease, err := s.db.RenewEntityLock(req.LeaseID, req.Owner, req.TTL)
	var conflict *EntityLockConflictError
	if errors.As(err, &conflict) {
		*resp = RPCEntityLockResponse{
			Conflict:        true,
			Holder:          conflict.Holder,
			RequestedFile:   conflict.RequestedFile,
			RequestedEntity: conflict.RequestedEntity,
		}
		return nil
	}
	if err != nil {
		return err
	}
	*resp = RPCEntityLockResponse{Lease: lease}
	return nil
}

func (s *transportServer) ReleaseEntityLock(req RPCReleaseEntityLockRequest, resp *RPCEntityLockResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	err := s.db.ReleaseEntityLock(req.LeaseID, req.Owner)
	var conflict *EntityLockConflictError
	if errors.As(err, &conflict) {
		*resp = RPCEntityLockResponse{
			Conflict:        true,
			Holder:          conflict.Holder,
			RequestedFile:   conflict.RequestedFile,
			RequestedEntity: conflict.RequestedEntity,
		}
		return nil
	}
	return err
}

func (s *transportServer) ListEntityLocks(req RPCListEntityLocksRequest, resp *RPCListEntityLocksResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	leases, err := s.db.ListEntityLocks(req.FilePath)
	if err != nil {
		return err
	}
	*resp = RPCListEntityLocksResponse{Leases: leases}
	return nil
}

func toRPCFusionConfig(policy FusionPolicy) *RPCFusionConfig {
	if policy == nil {
		return nil
	}
	switch p := policy.(type) {
	case RRFFusion:
		return &RPCFusionConfig{Kind: "rrf", RRFK: p.K}
	case *RRFFusion:
		if p == nil {
			return nil
		}
		return &RPCFusionConfig{Kind: "rrf", RRFK: p.K}
	case WeightedFusion:
		return &RPCFusionConfig{
			Kind:         "weighted",
			DenseWeight:  p.Dense,
			SparseWeight: p.Sparse,
			BM25Weight:   p.BM25,
		}
	case *WeightedFusion:
		if p == nil {
			return nil
		}
		return &RPCFusionConfig{
			Kind:         "weighted",
			DenseWeight:  p.Dense,
			SparseWeight: p.Sparse,
			BM25Weight:   p.BM25,
		}
	default:
		return nil
	}
}

func fromRPCFusionConfig(cfg *RPCFusionConfig) FusionPolicy {
	if cfg == nil {
		return nil
	}
	switch cfg.Kind {
	case "weighted":
		return WeightedFusion{
			Dense:  cfg.DenseWeight,
			Sparse: cfg.SparseWeight,
			BM25:   cfg.BM25Weight,
		}
	case "rrf", "":
		return RRFFusion{K: cfg.RRFK}
	default:
		return RRFFusion{K: cfg.RRFK}
	}
}

func (s *transportServer) History(req RPCHistoryRequest, resp *RPCHistoryResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	if req.UseAt {
		// Preserve the sticky-error contract of At().History (a view over
		// a failed collection reports coll.err) without building the
		// full point-in-time CollectionView: historyAt binary-searches
		// the version slice under coll.mu.RLock and caps the result to
		// its length, so the returned slice aliases immutable history
		// and is only read by the proto conversion below.
		if err := coll.Err(); err != nil {
			return err
		}
		versions, err := coll.historyAt(req.ID, req.AtLamport)
		resp.Versions = versions
		return err
	}
	versions, err := coll.historyFor(req.ID, !req.Internal)
	resp.Versions = versions
	return err
}

func (s *transportServer) Delete(req RPCDeleteRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	if req.Internal {
		return s.db.Collection(req.Collection).delete(req.ID, false)
	}
	if err := s.requireLocalOwner(req.Collection, req.ID); err != nil {
		return err
	}
	return s.db.Collection(req.Collection).delete(req.ID, false)
}

func (s *transportServer) authorize(token string) error {
	if s.db.token == "" {
		return nil
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(s.db.token)) != 1 {
		return ErrUnauthorized
	}
	return nil
}

func toRPCFilters(filters []FilterOption) []RPCFilter {
	if len(filters) == 0 {
		return nil
	}
	out := make([]RPCFilter, len(filters))
	for i, filter := range filters {
		out[i] = RPCFilter{
			Op:     uint8(filter.op),
			Key:    filter.key,
			Value:  filter.value,
			Values: append([]string(nil), filter.values...),
			MaxVal: filter.maxVal,
			HasMin: filter.hasMin,
			HasMax: filter.hasMax,
		}
		// Numeric range bounds have no dedicated RPCFilter fields, so
		// they ride the existing Value (min) / MaxVal (max) string
		// fields with HasMin/HasMax set. FilterExists /
		// FilterNotExists / FilterNotIn need no extra fields: their
		// op (and Values, for NotIn) already round-trip above, and
		// the proto layer (toProtoRPCFilters/fromProtoRPCFilters)
		// copies Op+Values+Value+MaxValue verbatim.
		switch filter.op {
		case filterRangeFloat:
			out[i].Value = strconv.FormatFloat(filter.fMin, 'g', -1, 64)
			out[i].MaxVal = strconv.FormatFloat(filter.fMax, 'g', -1, 64)
			out[i].HasMin = true
			out[i].HasMax = true
		case filterRangeInt:
			out[i].Value = strconv.FormatInt(filter.iMin, 10)
			out[i].MaxVal = strconv.FormatInt(filter.iMax, 10)
			out[i].HasMin = true
			out[i].HasMax = true
		}
	}
	return out
}

func fromRPCFilters(filters []RPCFilter) []FilterOption {
	if len(filters) == 0 {
		return nil
	}
	out := make([]FilterOption, len(filters))
	for i, filter := range filters {
		switch filterOp(filter.Op) {
		case filterNeq:
			out[i] = FilterNotEqual(filter.Key, filter.Value)
		case filterIn:
			out[i] = FilterIn(filter.Key, filter.Values...)
		case filterNotIn:
			out[i] = FilterNotIn(filter.Key, filter.Values...)
		case filterExists:
			out[i] = FilterExists(filter.Key)
		case filterNotExists:
			out[i] = FilterNotExists(filter.Key)
		case filterPrefix:
			out[i] = FilterPrefix(filter.Key, filter.Value)
		case filterRange:
			minBound := filter.Value
			if !filter.HasMin {
				minBound = ""
			}
			maxBound := filter.MaxVal
			if !filter.HasMax {
				maxBound = ""
			}
			out[i] = FilterRange(filter.Key, minBound, maxBound)
		case filterRangeFloat:
			// Bounds ride Value/MaxVal (see toRPCFilters); a missing
			// bound is open-ended.
			fMin := math.Inf(-1)
			if filter.HasMin {
				if v, err := strconv.ParseFloat(filter.Value, 64); err == nil {
					fMin = v
				}
			}
			fMax := math.Inf(1)
			if filter.HasMax {
				if v, err := strconv.ParseFloat(filter.MaxVal, 64); err == nil {
					fMax = v
				}
			}
			out[i] = FilterRangeFloat(filter.Key, fMin, fMax)
		case filterRangeInt:
			iMin := int64(math.MinInt64)
			if filter.HasMin {
				if v, err := strconv.ParseInt(filter.Value, 10, 64); err == nil {
					iMin = v
				}
			}
			iMax := int64(math.MaxInt64)
			if filter.HasMax {
				if v, err := strconv.ParseInt(filter.MaxVal, 10, 64); err == nil {
					iMax = v
				}
			}
			out[i] = FilterRangeInt(filter.Key, iMin, iMax)
		default:
			out[i] = Filter(filter.Key, filter.Value)
		}
	}
	return out
}

// RPC methods for replication pull.

type RPCPullEntriesRequest struct {
	Token      string
	Collection string
	SinceClock uint64
	MaxEntries int
}

type RPCPullEntriesResponse struct {
	Entries     []RPCReplicaEntry
	LatestClock uint64
	HasMore     bool
}

type RPCReplicaEntry struct {
	Kind         uint8
	CollectionID string
	VectorID     string
	Quantized    *walpkg.QuantizedVector
	Dim          int
	RawHash      []byte
	Sparse       *walpkg.SparseBlock
	Children     []walpkg.ChildVector
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
}

type RPCPullSnapshotRequest struct {
	Token      string
	Collection string
}

type RPCPullSnapshotResponse struct {
	Collection    string
	BitWidth      int
	Seed          int64
	Dim           int
	MaxLamport    uint64
	Records       []RPCSnapshotRecord
	RawStore      bool
	SparseEnabled bool
}

type RPCSnapshotRecord struct {
	ID       string
	Versions []RPCSnapshotVersion
}

type RPCSnapshotVersion struct {
	Quantized    *walpkg.QuantizedVector
	Dim          int
	RawHash      []byte
	Sparse       *walpkg.SparseBlock
	Children     []walpkg.ChildVector
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
	Tombstone    bool
}

type RPCRebalanceRequest struct {
	Token  string
	Shards []ShardAssignment
	Epoch  uint64
	// Coordinator is the coordinator's serve address. PrepareRebalance carries it
	// so a pure gainer (gains keys, loses none, so it never received Freeze)
	// persists the real coordinator on PREPARED and crash recovery can dial it
	// directly. Empty for Commit/Prune.
	Coordinator string
}

// rebalanceDecision is the durable outcome a coordinator reports for a
// rebalance epoch when a recovered participant queries it via ResolveRebalance.
type rebalanceDecision int

const (
	decisionUnknown rebalanceDecision = iota
	decisionCommit
	decisionAbort
)

type RPCGetRawRequest struct {
	Token      string
	Collection string
	Hash       []byte
}

type RPCGetRawResponse struct {
	Raw []byte
}

type RPCFreezeRebalanceRequest struct {
	Token       string
	Shards      []ShardAssignment
	Epoch       uint64
	Coordinator string
}

type RPCAbortRebalanceRequest struct {
	Token string
	Epoch uint64
}

type RPCResolveRebalanceRequest struct {
	Token string
	Epoch uint64
}

type RPCResolveRebalanceResponse struct {
	Decision       rebalanceDecision
	CommittedEpoch uint64
}

func (s *transportServer) PullEntries(req RPCPullEntriesRequest, resp *RPCPullEntriesResponse) error {
	pulled, err := s.pullEntries(req)
	if err != nil {
		return err
	}
	*resp = pulled
	return nil
}

func (s *transportServer) pullEntries(req RPCPullEntriesRequest) (RPCPullEntriesResponse, error) {
	if err := s.authorize(req.Token); err != nil {
		return RPCPullEntriesResponse{}, err
	}
	if s.db.streamer == nil {
		return RPCPullEntriesResponse{}, errStreamerUnavailable
	}
	pr := s.db.streamer.Pull(req.Collection, req.SinceClock, req.MaxEntries)
	if pr.Err != nil {
		return RPCPullEntriesResponse{}, pr.Err
	}
	if pr.TooOld {
		return RPCPullEntriesResponse{}, replica.ErrPullTooOld
	}
	return toRPCPullEntriesResponse(pr), nil
}

func (s *transportServer) pullEntriesBlocking(ctx context.Context, req RPCPullEntriesRequest, wait time.Duration) (RPCPullEntriesResponse, error) {
	if err := s.authorize(req.Token); err != nil {
		return RPCPullEntriesResponse{}, err
	}
	if s.db.streamer == nil {
		return RPCPullEntriesResponse{}, errStreamerUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pr := s.db.streamer.PullBlockingContext(ctx, req.Collection, req.SinceClock, req.MaxEntries, wait)
	if pr.Err != nil {
		return RPCPullEntriesResponse{}, pr.Err
	}
	if pr.TooOld {
		return RPCPullEntriesResponse{}, replica.ErrPullTooOld
	}
	return toRPCPullEntriesResponse(pr), nil
}

func (s *transportServer) PullSnapshot(req RPCPullSnapshotRequest, resp *RPCPullSnapshotResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	coll := s.db.Collection(req.Collection)
	if coll.err != nil {
		return coll.err
	}
	*resp = coll.snapshotForPull()
	return nil
}

// errStreamerUnavailable is returned when a pull is requested but the server has
// no replication streamer (e.g. a Connect client acting as server).
var errStreamerUnavailable = errors.New("corkscrewdb: replication streamer unavailable")

// toRPCPullEntriesResponse maps a streamer PullResponse into the wire response,
// carrying each entry's WAL v5 codes verbatim (no re-quantization).
func toRPCPullEntriesResponse(pr replicaPullResponse) RPCPullEntriesResponse {
	entries := make([]RPCReplicaEntry, len(pr.Entries))
	for i, e := range pr.Entries {
		entries[i] = RPCReplicaEntry{
			Kind:         e.Kind,
			CollectionID: e.CollectionID,
			VectorID:     e.VectorID,
			Quantized:    cloneWALQuantized(e.Quantized),
			Dim:          e.Dim,
			RawHash:      append([]byte(nil), e.RawHash...),
			Sparse:       cloneWALSparse(e.Sparse),
			Children:     cloneWALChildren(e.Children),
			Text:         e.Text,
			Metadata:     cloneMetadata(e.Metadata),
			LamportClock: e.LamportClock,
			ActorID:      e.ActorID,
			WallClock:    e.WallClock,
		}
	}
	return RPCPullEntriesResponse{
		Entries:     entries,
		LatestClock: pr.LatestClock,
		HasMore:     pr.HasMore,
	}
}

// PrepareRebalance is the gainer's PULL sub-phase: the participant pulls every
// moving key it gains under L1 from the old owners. The epoch (when set) fences
// out a stale coordinator. The coordinator address recorded at Freeze is kept.
func (s *transportServer) PrepareRebalance(req RPCRebalanceRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	if req.Epoch == 0 {
		// Legacy unfenced prepare (single-node RebalanceShards over the wire).
		return s.db.prepareRebalanceShards(req.Shards)
	}
	// Prefer the coordinator address carried in the request: a pure gainer that
	// never froze has no recorded coordinator, so the request is the only source
	// of the address it must persist on PREPARED. Fall back to any already-
	// recorded coordinator (a freeze+pull participant) for backward compatibility.
	coord := strings.TrimSpace(req.Coordinator)
	if coord == "" {
		coord = s.db.rebalanceSnapshot().coordinator
	}
	return s.db.pullRebalanceShards(req.Epoch, coord, req.Shards)
}

// CommitRebalance applies L1 locally, bumping the durable RebalanceEpoch floor
// and unfreezing. Epoch-fenced: a stale epoch is rejected with ErrStaleEpoch.
func (s *transportServer) CommitRebalance(req RPCRebalanceRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	normalized, err := normalizeShardAssignments(req.Shards)
	if err != nil {
		return err
	}
	return s.db.applyShardLayout(normalized, req.Epoch)
}

func (s *transportServer) PruneRebalance(req RPCRebalanceRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	normalized, err := normalizeShardAssignments(req.Shards)
	if err != nil {
		return err
	}
	return s.db.pruneUnownedData(normalized)
}

// GetRaw serves a raw blob by hash from the collection's raw store. The two
// distinct failure modes (not-found, integrity) are surfaced via the rawstore
// sentinels so grpcStatusError maps them to codes.NotFound / codes.DataLoss and
// the follower can apply the right retry policy.
func (s *transportServer) GetRaw(req RPCGetRawRequest, resp *RPCGetRawResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	raw, err := s.db.Collection(req.Collection).getRaw(req.Hash)
	if err != nil {
		return err
	}
	resp.Raw = raw
	return nil
}

// FreezeRebalance is the 2PC freeze sub-phase: the loser installs a range
// freeze for epoch over L1, persisting the coordinator address durably so a
// recovering participant can reach it, and ACKs. Epoch-fenced.
func (s *transportServer) FreezeRebalance(req RPCFreezeRebalanceRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	return s.db.freezeRebalanceShards(req.Epoch, req.Coordinator, req.Shards)
}

// AbortRebalance reverts an in-flight (FROZEN/PREPARED) rebalance to L0,
// unfreezing the moving keys. A committed participant is never rolled back.
func (s *transportServer) AbortRebalance(req RPCAbortRebalanceRequest, _ *RPCEmpty) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	return s.db.abortRebalanceLocal(req.Epoch)
}

// ResolveRebalance returns the coordinator's durable decision for an epoch so a
// recovered PREPARED participant can finish (commit-forward or abort). Wired in
// Task 15.
func (s *transportServer) ResolveRebalance(req RPCResolveRebalanceRequest, resp *RPCResolveRebalanceResponse) error {
	if err := s.authorize(req.Token); err != nil {
		return err
	}
	decision, committed := s.db.resolveRebalanceDecision(req.Epoch)
	*resp = RPCResolveRebalanceResponse{Decision: decision, CommittedEpoch: committed}
	return nil
}
