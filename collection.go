package corkscrewdb

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"m31labs.dev/corkscrewdb/rawstore"
	"m31labs.dev/corkscrewdb/replica"
	snap "m31labs.dev/corkscrewdb/snapshot"
	walpkg "m31labs.dev/corkscrewdb/wal"
	"m31labs.dev/turboquant"
)

var writeSnapshotFile = snap.WriteFile

// Collection stores versioned vector entries within one namespace.
type Collection struct {
	db       *DB
	name     string
	bitWidth int
	seed     int64
	encoder  *encoder
	remote   remoteClient

	rawStore        *rawstore.Store
	rawStoreEnabled bool
	sparseEnabled   bool
	autoBM25        bool
	bm25            *bm25Index
	indexType       IndexType
	hnsw            HNSWParams
	coldTier        coldTierMode // raw/none/recompute (Cluster A, Task 2)
	rerankDepth     int          // overfetch depth for exact rerank (Task 4 wires the read path)

	scorer          Scorer // optional injected scorer (runtime-only, not persisted in meta)
	autoGPUScorer   bool
	autoGPU         *autoGPUScorer
	autoGPUMu       sync.Mutex
	autoMatryoshka  bool
	matryoshkaShort int
	matryoshka      *matryoshkaIndex // optional MatryoshkaIPQuantizer prefix funnel (B0 -> B1..Bm)
	remoteEnsured   *collectionConfig

	// Cached *turboquant.IPQuantizer for (quantizerDim, quantizerBit, quantizerSd);
	// guarded by mu so Put, PutBatch, PutMultiVector, and rerankExact avoid
	// rebuilding O(d^2) projection matrices on every call.
	quantizer    *turboquant.IPQuantizer
	quantizerDim int
	quantizerBit int
	quantizerSd  int64

	// deferHNSWBuild, when set during reopen, makes applyVersionLocked build a flat
	// index even for an HNSW collection so the costly graph build can be skipped
	// (cache adoption) or run once after the cache-freshness check (D6).
	deferHNSWBuild bool

	sparseIdx *sparseInvertedIndex // persistent incremental sparse index (multi.go)
	viewCache *viewLRU             // memoizes recent At()/AtTime() view indices (D7)

	mu        sync.RWMutex
	preloadMu sync.Mutex // serializes preloadMatryoshkaRaw (guards mat.recordRaw warm-up)
	index     indexer
	history   map[string][]Version
	sparseSet map[string]*SparseVector
	clock     *HLC
	wal       *walpkg.Manager
	dirty     bool
	closed    bool
	readOnly  bool // set when the DB was opened read-only; mutation entry points reject with ErrReadOnly
	err       error
	dim       int
}

// CollectionView is a point-in-time read-only collection snapshot.
type CollectionView struct {
	name            string
	encoder         *encoder
	index           indexer
	history         map[string][]Version
	sparseSet       map[string]*SparseVector
	sparseIdx       *sparseInvertedIndex // lazily built inverted index over sparseSet (multi.go)
	sparseOnce      sync.Once
	sparseEnabled   bool
	autoBM25        bool
	bm25            *bm25Index
	matryoshka      *matryoshkaIndex
	quantizer       *turboquant.IPQuantizer
	err             error
	dim             int
	bitWidth        int   // quantizer bit-width; copied from Collection in At() (Task 7)
	seed            int64 // quantizer seed; copied from Collection in At() (Task 7)
	remote          remoteClient
	useAt           bool
	atClock         uint64
	coldTier        coldTierMode
	rerankDepth     int
	rawStore        *rawstore.Store
	rawStoreEnabled bool
	reranker        Reranker
}

// quantizerLocked returns the cached *turboquant.IPQuantizer for (dim, c.bitWidth, c.seed),
// creating and caching it on first use or after ReQuantize parameter changes.
// Caller must hold c.mu.Lock().
func (c *Collection) quantizerLocked(dim int) *turboquant.IPQuantizer {
	if dim <= 0 {
		return nil
	}
	if c.quantizer != nil && c.quantizerDim == dim && c.quantizerBit == c.bitWidth && c.quantizerSd == c.seed {
		return c.quantizer
	}
	q := turboquant.NewIPWithSeed(dim, c.bitWidth, c.seed)
	c.quantizer = q
	c.quantizerDim = dim
	c.quantizerBit = c.bitWidth
	c.quantizerSd = c.seed
	return q
}

// getOrCreateQuantizer returns a cached *turboquant.IPQuantizer and the (bitWidth, seed)
// it was constructed with. Safe to call without holding c.mu.
func (c *Collection) getOrCreateQuantizer(dim int) (*turboquant.IPQuantizer, int, int64) {
	c.mu.RLock()
	if c.quantizer != nil && c.quantizerDim == dim && c.quantizerBit == c.bitWidth && c.quantizerSd == c.seed {
		q, bw, sd := c.quantizer, c.bitWidth, c.seed
		c.mu.RUnlock()
		return q, bw, sd
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	return c.quantizerLocked(dim), c.bitWidth, c.seed
}

// AutoBM25Enabled reports whether the collection has the native code-aware
// BM25F inverted index enabled.
func (c *Collection) AutoBM25Enabled() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.autoBM25
}

func (c *Collection) enableAutoBM25() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enableAutoBM25Locked()
}

func (c *Collection) enableAutoBM25Locked() {
	if c.autoBM25 && c.bm25 != nil {
		return
	}
	bm := newBM25Index()
	for id, versions := range c.history {
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			continue
		}
		bm.Upsert(id, latest.Text, latest.Metadata)
	}
	c.bm25 = bm
	c.autoBM25 = true
}

func (c *Collection) snapshotMetaLocked() collectionMeta {
	meta := collectionMeta{
		BitWidth:      c.bitWidth,
		Dim:           c.dim,
		Seed:          c.seed,
		RawStore:      c.rawStoreEnabled,
		SparseEnabled: c.sparseEnabled,
		AutoBM25:      c.autoBM25,
		IndexType:     indexTypeString(c.indexType),
		RerankDepth:   c.rerankDepth,
	}
	switch c.coldTier {
	case coldRecompute:
		meta.ColdTier = "recompute"
		meta.RawStore = false
	case coldNone:
		meta.ColdTier = "none"
	default:
		meta.ColdTier = "raw"
	}
	if c.indexType == IndexHNSW || c.hnsw != defaultHNSWParams() {
		hnsw := c.hnsw
		meta.HNSW = &hnsw
	}
	meta.Matryoshka = matryoshkaMetaFromCollection(c)
	return meta
}

// Err returns any sticky configuration or initialization error on c.
func (c *Collection) Err() error {
	if c == nil {
		return errors.New("corkscrewdb: nil collection")
	}
	return c.err
}

// PutBatch inserts or updates multiple entries in one amortized operation:
// encodes all text-only entries in a single EncodeBatch call, quantizes all
// vectors in parallel using the collection's cached IPQuantizer, commits all
// WAL records in a single batched write/fsync, and applies them atomically to
// the in-memory indices.
func (c *Collection) PutBatch(entries []BatchEntry) error {
	if c.readOnly {
		return ErrReadOnly
	}
	return c.putBatch(entries, true)
}

func (c *Collection) putBatch(entries []BatchEntry, federated bool) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	if c.remote != nil {
		return c.remote.PutBatch(c.name, entries, false)
	}
	// Federated collections route per-entry by shard owner when invoked by a caller
	// (never on internal peer RPCs, avoiding forwarding loops).
	if federated && c.db.shouldFederate() {
		// Group entries by resolved owner: the local owner's share is written as
		// one local batch, every remote owner's share as one PutBatch RPC, and
		// all of them run concurrently.
		groups := make(map[string][]BatchEntry)
		order := make([]string, 0)
		for _, e := range entries {
			owner := c.db.ownerFor(c.name, e.ID)
			if c.db.isLocalOwner(c.name, e.ID) {
				owner = ""
			}
			if _, ok := groups[owner]; !ok {
				order = append(order, owner)
			}
			groups[owner] = append(groups[owner], e)
		}
		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		setErr := func(err error) {
			if err == nil {
				return
			}
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
		for _, owner := range order {
			batch := groups[owner]
			wg.Add(1)
			if owner == "" {
				go func(b []BatchEntry) {
					defer wg.Done()
					setErr(c.putBatch(b, false))
				}(batch)
				continue
			}
			go func(addr string, b []BatchEntry) {
				defer wg.Done()
				client, err := c.db.peerClient(addr)
				if err != nil {
					setErr(err)
					return
				}
				setErr(client.PutBatch(c.name, b, true))
			}(owner, batch)
		}
		wg.Wait()
		return firstErr
	}

	// Upfront validation and text batch collection (zero partial writes on error).
	vecs := make([][]float32, len(entries))
	textsToEncode := make([]string, 0, len(entries))
	encodePositions := make([]int, 0, len(entries))
	for i, e := range entries {
		if c.db != nil && c.db.isFrozenKey(c.name, e.ID) {
			return ErrRebalanceInProgress
		}
		if strings.TrimSpace(e.ID) == "" {
			return errors.New("corkscrewdb: id is required")
		}
		if e.Sparse != nil {
			if !c.sparseEnabled {
				return errors.New("corkscrewdb: sparse vector supplied but collection was not created WithSparse")
			}
			if err := validateSparseVector(e.Sparse); err != nil {
				return err
			}
		}
		if c.coldTier == coldRecompute && strings.TrimSpace(e.Text) == "" {
			return ErrRecomputeRequiresText
		}
		if len(e.Vector) == 0 {
			if e.Text == "" {
				return errors.New("corkscrewdb: entry requires text or vector")
			}
			textsToEncode = append(textsToEncode, e.Text)
			encodePositions = append(encodePositions, i)
		} else {
			vecs[i] = cloneVector(e.Vector)
		}
	}

	// Encode all text-only entries in ONE batched provider call.
	if len(textsToEncode) > 0 {
		encoded, err := c.encoder.EncodeDocuments(textsToEncode)
		if err != nil {
			return err
		}
		if len(encoded) != len(textsToEncode) {
			return fmt.Errorf("corkscrewdb: EncodeBatch returned %d vectors for %d texts", len(encoded), len(textsToEncode))
		}
		for idx, pos := range encodePositions {
			vecs[pos] = encoded[idx]
		}
	}

	// Validate vector dimensions consistently across the batch.
	dim := 0
	for _, v := range vecs {
		if len(v) == 0 {
			return errors.New("corkscrewdb: empty embedding")
		}
		if dim == 0 {
			dim = len(v)
		} else if len(v) != dim {
			return fmt.Errorf("corkscrewdb: vector dimension %d does not match batch dimension %d", len(v), dim)
		}
	}
	c.mu.RLock()
	collDim := c.dim
	c.mu.RUnlock()
	if collDim != 0 && dim != collDim {
		return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", dim, collDim)
	}

	// Parallel quantize using the cached *turboquant.IPQuantizer.
	q, qBit, qSeed := c.getOrCreateQuantizer(dim)
	qvs := make([]turboquant.IPQuantized, len(entries))
	workers := runtime.GOMAXPROCS(0)
	if len(entries) >= 8 && workers > 1 {
		if workers > len(entries) {
			workers = len(entries)
		}
		chunk := (len(entries) + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			start := w * chunk
			if start >= len(entries) {
				break
			}
			end := start + chunk
			if end > len(entries) {
				end = len(entries)
			}
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for i := lo; i < hi; i++ {
					qvs[i] = q.Quantize(vecs[i])
				}
			}(start, end)
		}
		wg.Wait()
	} else {
		for i := range entries {
			qvs[i] = q.Quantize(vecs[i])
		}
	}

	// Store raw blobs in one coalesced batch + single fsync before the WAL commit.
	var rawHashes [][]byte
	if c.rawStoreEnabled {
		rawBlobs := make([][]byte, len(entries))
		for i := range entries {
			rawBlobs[i] = rawFloat32Bytes(vecs[i])
		}
		var err error
		rawHashes, err = c.rawStore.PutBatch(rawBlobs)
		if err != nil {
			return err
		}
	}

	// Matryoshka codes depend only on the vectors and the (spec, seed) pair, so
	// they are computed outside c.mu (in parallel) and applied in the locked phase.
	c.mu.RLock()
	mat := c.matryoshka
	c.mu.RUnlock()
	var matCodes []turboquant.MatryoshkaIPQuantized
	var matQ *turboquant.MatryoshkaIPQuantizer
	if mat != nil {
		matQ = mat.quantizer
		matCodes = make([]turboquant.MatryoshkaIPQuantized, len(entries))
		parallelFor(len(entries), func(i int) {
			if len(vecs[i]) == mat.spec.Dim() {
				matCodes[i] = matQ.Quantize(vecs[i])
			}
		})
	}

	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()

	if c.dim != 0 && dim != c.dim {
		return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", dim, c.dim)
	}
	// If ReQuantize mutated (bitWidth, seed) while we were quantizing, re-quantize
	// under lock with the current cached quantizer so codes always match collection params.
	if c.bitWidth != qBit || c.seed != qSeed {
		q = c.quantizerLocked(dim)
		for i := range entries {
			qvs[i] = q.Quantize(vecs[i])
		}
		matCodes = nil // matryoshka quantizer may have changed; fall back to recordRaw
	}

	now := time.Now().UTC()
	versions := make([]Version, len(entries))
	walEntries := make([]walpkg.Entry, len(entries))
	for i, e := range entries {
		qvCopy := qvs[i]
		v := Version{
			Quantized:    &qvCopy,
			Sparse:       cloneSparseVector(e.Sparse),
			Text:         e.Text,
			Metadata:     cloneMetadata(e.Metadata),
			LamportClock: c.clock.Now(),
			ActorID:      c.clock.ActorID(),
			WallClock:    now,
			dim:          dim,
		}
		if rawHashes != nil {
			v.RawHash = rawHashes[i]
		}
		if err := c.validateVersionLocked(v); err != nil {
			return err
		}
		versions[i] = v
		walEntries[i] = walpkg.Entry{
			Kind:         walpkg.EntryPut,
			CollectionID: c.name,
			VectorID:     e.ID,
			Quantized:    toWALQuantized(v.Quantized),
			Dim:          v.dim,
			RawHash:      v.RawHash,
			Sparse:       toWALSparse(v.Sparse),
			Text:         v.Text,
			Metadata:     cloneMetadata(v.Metadata),
			LamportClock: v.LamportClock,
			ActorID:      v.ActorID,
			WallClock:    v.WallClock,
		}
	}

	// Single batched WAL write + single fsync.
	if err := c.wal.AppendBatch(walEntries); err != nil {
		return err
	}
	if c.db.streamer != nil {
		c.db.streamer.RecordBatch(c.name, toReplicaEntries(walEntries))
	}

	createdDim := false
	for i, e := range entries {
		cd, err := c.applyVersionLocked(e.ID, versions[i], true)
		if err != nil {
			return err
		}
		if cd {
			createdDim = true
		}
		if c.matryoshka != nil {
			if matCodes != nil && c.matryoshka == mat && len(vecs[i]) == mat.spec.Dim() {
				c.matryoshka.recordCode(e.ID, matCodes[i])
			} else {
				c.matryoshka.recordRaw(e.ID, vecs[i])
			}
		}
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

// PutCodeFile extracts AST definition entities from filePath/src using
// gotreesitter (functions, methods, structs, classes, etc.) and indexes each
// entity via PutBatch with rich symbol/location metadata for semantic + BM25F
// code search. When no AST entities are found (for example plain text or
// unsupported extensions), the whole file is indexed as a single entry.
func (c *Collection) PutCodeFile(filePath string, src []byte, baseMeta map[string]string) ([]CodeEntity, error) {
	if c.readOnly {
		return nil, ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return nil, err
	}
	cleanPath := normalizeEntityFilePath(filePath)
	if cleanPath == "" {
		return nil, errors.New("corkscrewdb: file path is required")
	}
	entities, err := ExtractCodeEntities(cleanPath, src)
	if err != nil {
		return nil, err
	}
	keepIDs := make(map[string]struct{}, len(entities)+1)
	if len(entities) == 0 {
		text := strings.TrimSpace(string(src))
		if text == "" {
			if err := c.deleteStaleCodeFileEntities(cleanPath, keepIDs); err != nil {
				return nil, err
			}
			return nil, nil
		}
		meta := cloneMetadata(baseMeta)
		if meta == nil {
			meta = make(map[string]string, 2)
		}
		meta["file_path"] = cleanPath
		meta["kind"] = "file"
		keepIDs[cleanPath] = struct{}{}
		if err := c.PutBatch([]BatchEntry{{
			ID:       cleanPath,
			Text:     text,
			Metadata: meta,
		}}); err != nil {
			return nil, err
		}
		if err := c.deleteStaleCodeFileEntities(cleanPath, keepIDs); err != nil {
			return nil, err
		}
		return nil, nil
	}

	entries := make([]BatchEntry, 0, len(entities))
	indexed := make([]CodeEntity, 0, len(entities))
	for _, ent := range entities {
		if strings.TrimSpace(ent.Source) == "" {
			continue
		}
		meta := cloneMetadata(baseMeta)
		if meta == nil {
			meta = make(map[string]string, 7)
		}
		meta["file_path"] = cleanPath
		meta["symbol"] = ent.QualifiedName
		meta["entity_key"] = ent.Key
		meta["kind"] = ent.Kind
		if ent.Language != "" {
			meta["language"] = ent.Language
		}
		meta["start_line"] = strconv.FormatUint(uint64(ent.StartLine), 10)
		meta["end_line"] = strconv.FormatUint(uint64(ent.EndLine), 10)
		id := cleanPath + "#" + ent.Key
		keepIDs[id] = struct{}{}
		entries = append(entries, BatchEntry{
			ID:       id,
			Text:     ent.Source,
			Metadata: meta,
		})
		indexed = append(indexed, ent)
	}
	if len(entries) == 0 {
		if err := c.deleteStaleCodeFileEntities(cleanPath, keepIDs); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if err := c.PutBatch(entries); err != nil {
		return nil, err
	}
	if err := c.deleteStaleCodeFileEntities(cleanPath, keepIDs); err != nil {
		return nil, err
	}
	return indexed, nil
}

func (c *Collection) deleteStaleCodeFileEntities(cleanPath string, keepIDs map[string]struct{}) error {
	var staleIDs []string
	if c.remote != nil {
		info, err := c.db.RemoteInfo()
		if err == nil && info.Embedding.Dim > 0 {
			res, err := c.SearchVector(make([]float32, info.Embedding.Dim), 4096, Filter("file_path", cleanPath))
			if err == nil {
				for _, r := range res {
					if _, keep := keepIDs[r.ID]; !keep {
						staleIDs = append(staleIDs, r.ID)
					}
				}
			}
		}
	} else {
		// Use the flat metadata index (file_path equality bitset) instead of
		// scanning every history key; fall back to the scan when no index exists.
		c.mu.RLock()
		flat := c.flatIndexForCacheLocked()
		if flat != nil && flat.metaIdx != nil {
			matched, _ := flat.metaIdx.Match([]FilterOption{Filter("file_path", cleanPath)})
			flat.mu.RLock()
			for slot := range flat.entries {
				e := &flat.entries[slot]
				if e.dead || e.child || e.id == "" {
					continue
				}
				if matched != nil && !matched.Contains(slot) {
					continue
				}
				if _, keep := keepIDs[e.id]; keep {
					continue
				}
				if versions := c.history[e.id]; len(versions) > 0 && !versions[len(versions)-1].Tombstone {
					staleIDs = append(staleIDs, e.id)
				}
			}
			flat.mu.RUnlock()
		} else {
			for id, versions := range c.history {
				if _, keep := keepIDs[id]; keep || len(versions) == 0 {
					continue
				}
				latest := versions[len(versions)-1]
				if latest.Tombstone || latest.Metadata == nil {
					continue
				}
				if latest.Metadata["file_path"] == cleanPath {
					staleIDs = append(staleIDs, id)
				}
			}
		}
		c.mu.RUnlock()
	}
	if len(staleIDs) == 0 {
		return nil
	}
	return c.deleteBatch(staleIDs)
}

// deleteBatch tombstones ids in one WAL commit (single batched append + fsync)
// instead of one commit per id. Remote and federated routing is handled by the
// caller (deleteStaleCodeFileEntities only reaches here for local collections).
func (c *Collection) deleteBatch(ids []string) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	walEntries := make([]walpkg.Entry, 0, len(ids))
	versions := make([]Version, 0, len(ids))
	for _, id := range ids {
		if c.db != nil && c.db.isFrozenKey(c.name, id) {
			return ErrRebalanceInProgress
		}
		if strings.TrimSpace(id) == "" {
			return errors.New("corkscrewdb: id is required")
		}
		var latest Version
		if vs := c.history[id]; len(vs) > 0 {
			latest = cloneVersion(vs[len(vs)-1])
		}
		version := Version{
			Text:         latest.Text,
			Metadata:     cloneMetadata(latest.Metadata),
			LamportClock: c.clock.Now(),
			ActorID:      c.clock.ActorID(),
			WallClock:    time.Now().UTC(),
			Tombstone:    true,
		}
		versions = append(versions, version)
		walEntries = append(walEntries, walpkg.Entry{
			Kind:         walpkg.EntryTombstone,
			CollectionID: c.name,
			VectorID:     id,
			Text:         version.Text,
			Metadata:     cloneMetadata(version.Metadata),
			LamportClock: version.LamportClock,
			ActorID:      version.ActorID,
			WallClock:    version.WallClock,
		})
	}
	if err := c.wal.AppendBatch(walEntries); err != nil {
		return err
	}
	if c.db.streamer != nil {
		c.db.streamer.RecordBatch(c.name, toReplicaEntries(walEntries))
	}
	for i, id := range ids {
		if _, err := c.applyVersionLocked(id, versions[i], true); err != nil {
			return err
		}
	}
	return nil
}

// toReplicaEntries wraps WAL entries for the replication streamer.
func toReplicaEntries(entries []walpkg.Entry) []replica.Entry {
	out := make([]replica.Entry, len(entries))
	for i, e := range entries {
		out[i] = replica.Entry{Entry: e}
	}
	return out
}

// historyAt returns the versions of id whose LamportClock is <= maxLamport,
// located by binary search on the (lamport-ordered) history slice under
// c.mu.RLock. The returned slice aliases the history backing array capped at
// its length, so it is cheap to produce and must be treated as read-only.
func (c *Collection) historyAt(id string, maxLamport uint64) ([]Version, error) {
	if c == nil {
		return nil, errors.New("corkscrewdb: nil collection")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	versions := c.history[id]
	hi := sort.Search(len(versions), func(i int) bool {
		return versions[i].LamportClock > maxLamport
	})
	return versions[:hi:hi], nil
}

func (c *Collection) Put(id string, entry Entry) error {
	if c.readOnly {
		return ErrReadOnly
	}
	return c.put(id, entry, true)
}

func (c *Collection) put(id string, entry Entry, federated bool) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if c.remote != nil {
		return c.remote.Put(c.name, id, entry, false)
	}
	if federated && c.db.shouldFederate() && !c.db.isLocalOwner(c.name, id) {
		client, err := c.db.peerClient(c.db.ownerFor(c.name, id))
		if err != nil {
			return err
		}
		return client.Put(c.name, id, entry, true)
	}
	if c.db != nil && c.db.isFrozenKey(c.name, id) {
		return ErrRebalanceInProgress
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("corkscrewdb: id is required")
	}

	text := entry.Text
	vector := cloneVector(entry.Vector)
	metadata := cloneMetadata(entry.Metadata)
	if len(vector) == 0 {
		if text == "" {
			return errors.New("corkscrewdb: entry requires text or vector")
		}
		encoded, err := encodeWriteText(c, text)
		if err != nil {
			return err
		}
		vector = encoded
	}
	return c.putVector(id, vector, text, metadata, entry.Sparse, federated)
}

// encodeWriteText encodes text for storage, branching on the collection's
// cold-tier mode (§5.6a / Resolution 1):
//   - coldRecompute uses EncodeBatch([text])[0] — the SAME graph entry point
//     the future rerank path uses, so the drift-check MATCHes by construction.
//   - all other modes (coldRaw, coldNone) keep the existing single Encode call
//     VERBATIM — this is a hard requirement; non-recompute codes must not change.
func encodeWriteText(c *Collection, text string) ([]float32, error) {
	if c.coldTier == coldRecompute {
		encoded, err := c.encoder.EncodeDocuments([]string{text})
		if err != nil {
			return nil, err
		}
		// Guard against a misbehaving provider returning (nil, nil).
		if len(encoded) == 0 {
			return nil, errors.New("corkscrewdb: EncodeBatch returned no vectors")
		}
		return encoded[0], nil
	}
	return c.encoder.EncodeDocument(text)
}

// candidatesToSearchResults converts a reranked []candidate into []SearchResult.
// The candidate's quantizedScore field carries the final (possibly exact) score
// after rerankExact.
func candidatesToSearchResults(cands []candidate) []SearchResult {
	return candidatesToSearchResultsOpts(cands, true)
}

// candidatesToSearchResultsOpts is candidatesToSearchResults with a cloneMeta
// switch; when false the candidate metadata maps are passed through unchanged.
func candidatesToSearchResultsOpts(cands []candidate, cloneMeta bool) []SearchResult {
	results := make([]SearchResult, 0, len(cands))
	for _, cand := range cands {
		results = append(results, SearchResult{
			ID:       cand.id,
			Score:    cand.quantizedScore,
			Text:     cand.text,
			Metadata: maybeCloneMetadata(cand.metadata, cloneMeta),
			Version:  cand.version,
		})
	}
	sortSearchResults(results)
	return results
}

func (c *Collection) PutVector(id string, vector []float32, opts ...PutVectorOption) error {
	if c.readOnly {
		return ErrReadOnly
	}
	cfg := collectPutVectorOptions(opts)
	return c.putVectorRequest(id, vector, cfg, true)
}

// PutMultiVector stores many compact child vectors under one logical parent ID.
// V1 supports only local flat quantized_only collections.
func (c *Collection) PutMultiVector(parentID string, entry MultiVectorEntry) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if c.remote != nil {
		return errors.New("corkscrewdb: PutMultiVector is unsupported over remote collections in v1")
	}
	if c.db.shouldFederate() {
		return errors.New("corkscrewdb: PutMultiVector is unsupported for federated collections in v1")
	}
	if c.coldTier == coldRecompute {
		return ErrRecomputeMultiVectorUnsupported
	}
	if strings.TrimSpace(parentID) == "" {
		return errors.New("corkscrewdb: parent id is required")
	}
	if len(entry.Children) == 0 {
		return errors.New("corkscrewdb: PutMultiVector requires at least one child")
	}

	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()
	version := Version{
		Text:         entry.Text,
		Metadata:     cloneMetadata(entry.Metadata),
		LamportClock: c.clock.Now(),
		ActorID:      c.clock.ActorID(),
		WallClock:    time.Now().UTC(),
		Children:     make([]ChildVector, 0, len(entry.Children)),
	}
	seen := make(map[string]struct{}, len(entry.Children))
	for _, child := range entry.Children {
		childID := strings.TrimSpace(child.ID)
		if childID == "" {
			return errors.New("corkscrewdb: child id is required")
		}
		if _, ok := seen[childID]; ok {
			return fmt.Errorf("corkscrewdb: duplicate child id %q", child.ID)
		}
		seen[childID] = struct{}{}
		if err := c.validateRawVectorLocked(child.Vector); err != nil {
			return err
		}
		if version.dim == 0 {
			version.dim = len(child.Vector)
		} else if len(child.Vector) != version.dim {
			return fmt.Errorf("corkscrewdb: child vector dimension %d does not match parent dimension %d", len(child.Vector), version.dim)
		}
		qv := c.quantizerLocked(len(child.Vector)).Quantize(child.Vector)
		version.Children = append(version.Children, ChildVector{
			ID:        childID,
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
			Quantized: &qv,
			dim:       len(child.Vector),
		})
	}
	if err := c.validateVersionLocked(version); err != nil {
		return err
	}
	walEntry := walpkg.Entry{
		Kind:         walpkg.EntryPut,
		CollectionID: c.name,
		VectorID:     parentID,
		Dim:          version.dim,
		Children:     toWALChildren(version.Children),
		Text:         version.Text,
		Metadata:     cloneMetadata(version.Metadata),
		LamportClock: version.LamportClock,
		ActorID:      version.ActorID,
		WallClock:    version.WallClock,
	}
	if err := c.wal.Append(walEntry); err != nil {
		return err
	}
	if c.db.streamer != nil {
		c.db.streamer.Record(c.name, walEntry)
	}
	createdDim, err := c.applyVersionLocked(parentID, version, true)
	if err != nil {
		return err
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

func (c *Collection) putVectorRequest(id string, vector []float32, cfg putVectorConfig, federated bool) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if c.remote != nil {
		return c.remote.PutVector(c.name, id, vector, cfg.text, cfg.metadata, false)
	}
	if federated && c.db.shouldFederate() && !c.db.isLocalOwner(c.name, id) {
		client, err := c.db.peerClient(c.db.ownerFor(c.name, id))
		if err != nil {
			return err
		}
		return client.PutVector(c.name, id, vector, cfg.text, cfg.metadata, true)
	}
	if c.db != nil && c.db.isFrozenKey(c.name, id) {
		return ErrRebalanceInProgress
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("corkscrewdb: id is required")
	}
	if len(vector) == 0 {
		return errors.New("corkscrewdb: vector is required")
	}
	return c.putVector(id, cloneVector(vector), cfg.text, cfg.metadata, nil, federated)
}

func (c *Collection) Search(query string, k int, filters ...FilterOption) ([]SearchResult, error) {
	return c.search(query, k, filters, true)
}

func (c *Collection) search(query string, k int, filters []FilterOption, federated bool) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.Search(c.name, query, k, filters, false, 0, false)
	}
	if federated && c.db.shouldFederate() {
		vector, err := c.encoder.EncodeQuery(query)
		if err != nil {
			return nil, err
		}
		return c.searchVector(vector, k, filters, true)
	}
	vector, err := c.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	return c.searchVector(vector, k, filters, false)
}

func (c *Collection) SearchVector(query []float32, k int, filters ...FilterOption) ([]SearchResult, error) {
	return c.searchVector(query, k, filters, true)
}

// SearchPrefix encodes query via the collection's EmbeddingProvider, slices
// and L2-normalizes the first prefixDim dimensions, and searches via the
// Matryoshka prefix funnel.
func (c *Collection) SearchPrefix(query string, prefixDim int, k int, filters ...FilterOption) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.SearchPrefix(c.name, query, prefixDim, k, filters, false, 0, false)
	}
	if c.db.shouldFederate() {
		return nil, errors.New("corkscrewdb: SearchPrefix is unsupported on federated collections")
	}
	if prefixDim <= 0 {
		return nil, fmt.Errorf("corkscrewdb: prefix dimension must be > 0, got %d", prefixDim)
	}
	vec, err := c.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	if prefixDim > len(vec) {
		return nil, fmt.Errorf("corkscrewdb: prefix dimension %d exceeds query embedding dimension %d", prefixDim, len(vec))
	}
	prefix := sliceAndNormalizePrefix(vec, prefixDim)
	return c.SearchPrefixVector(prefix, k, filters...)
}

func sliceAndNormalizePrefix(vec []float32, prefixDim int) []float32 {
	out := make([]float32, prefixDim)
	copy(out, vec[:prefixDim])
	var sumSq float64
	for _, v := range out {
		sumSq += float64(v) * float64(v)
	}
	if sumSq > 0 {
		inv := float32(1.0 / math.Sqrt(sumSq))
		for i := range out {
			out[i] *= inv
		}
	}
	return out
}

// SearchPrefixVector searches a collection configured WithMatryoshkaPrefixFunnel
// using a Matryoshka prefix query vector (e.g., 64d or 128d query against a
// 384d corpus) via turboquant's band-major B0 -> B1..Bm funnel.
func (c *Collection) SearchPrefixVector(queryPrefix []float32, k int, filters ...FilterOption) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.SearchPrefixVector(c.name, queryPrefix, k, filters, false, 0, false)
	}
	if c.db.shouldFederate() {
		return nil, errors.New("corkscrewdb: SearchPrefixVector is unsupported on federated collections")
	}
	if k <= 0 {
		return nil, nil
	}
	c.mu.RLock()
	flat := c.flatIndexForCacheLocked()
	mat := c.matryoshka
	rawEnabled := c.rawStoreEnabled
	c.mu.RUnlock()
	if mat == nil {
		return nil, errors.New("corkscrewdb: SearchPrefixVector requires WithMatryoshkaPrefixFunnel or WithAutoMatryoshka")
	}
	if flat == nil {
		return nil, nil
	}
	if rawEnabled {
		c.preloadMatryoshkaRaw(flat, mat)
	}
	return searchPrefixVectorOnFlat(mat, flat, queryPrefix, k, filters)
}

func searchPrefixVectorOnFlat(mat *matryoshkaIndex, flat *index, queryPrefix []float32, k int, filters []FilterOption) ([]SearchResult, error) {
	flat.mu.RLock()
	defer flat.mu.RUnlock()
	if len(flat.entries) == 0 {
		return nil, nil
	}
	var filterBits *roaringBitset
	if len(filters) > 0 && flat.metaIdx != nil {
		filterBits, _ = flat.metaIdx.Match(filters)
		if filterBits.Count() == 0 {
			return nil, nil
		}
	}
	hits, err := mat.search(flat, queryPrefix, k, filterBits)
	if err != nil {
		return nil, err
	}
	results := make([]SearchResult, 0, len(hits))
	for _, h := range hits {
		entry := &flat.entries[h.Index]
		results = append(results, SearchResult{
			ID:       entry.id,
			Score:    h.Score,
			Text:     entry.text,
			Metadata: cloneMetadata(entry.metadata),
			Version:  entry.version,
		})
	}
	sortSearchResults(results)
	return results, nil
}

// preloadMatryoshkaRaw populates missing Matryoshka codes from the raw vector
// store on first search after reopen so restarted collections preserve exact
// single-stage Matryoshka quantization without double-quantization loss.
// Must be called WITHOUT flat.mu held.
func (c *Collection) preloadMatryoshkaRaw(flat *index, mat *matryoshkaIndex) {
	if c == nil || flat == nil || mat == nil || (mat.hasCorpus() && !mat.isDirty()) {
		return
	}
	// Serialize concurrent preloads so only one search pays the raw-store scan;
	// the others re-check and find the codes already populated.
	c.preloadMu.Lock()
	defer c.preloadMu.Unlock()
	if mat.hasCorpus() && !mat.isDirty() {
		return
	}
	flat.mu.RLock()
	missing := mat.missingCodeIDsLocked(flat)
	flat.mu.RUnlock()
	if len(missing) == 0 {
		return
	}
	hashes := make(map[string][]byte, len(missing))
	c.mu.RLock()
	if c.rawStoreEnabled && c.rawStore != nil {
		for _, id := range missing {
			versions := c.history[id]
			if len(versions) == 0 {
				continue
			}
			latest := versions[len(versions)-1]
			if !latest.Tombstone && len(latest.RawHash) > 0 {
				hashes[id] = append([]byte(nil), latest.RawHash...)
			}
		}
	}
	c.mu.RUnlock()
	for id, h := range hashes {
		raw, err := c.getRaw(h)
		if err != nil {
			continue
		}
		vec, err := decodeRawFloat32(raw)
		if err != nil {
			continue
		}
		mat.recordRaw(id, vec)
	}
}

func (c *Collection) SearchParents(query string, k int, opts ...ParentSearchOption) ([]ParentSearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return nil, errors.New("corkscrewdb: SearchParents is unsupported over remote collections in v1")
	}
	if c.db.shouldFederate() {
		return nil, errors.New("corkscrewdb: SearchParents is unsupported for federated collections in v1")
	}
	vector, err := c.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	return c.SearchParentsVector(vector, k, opts...)
}

func (c *Collection) SearchParentsVector(query []float32, k int, opts ...ParentSearchOption) ([]ParentSearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return nil, errors.New("corkscrewdb: SearchParentsVector is unsupported over remote collections in v1")
	}
	if c.db.shouldFederate() {
		return nil, errors.New("corkscrewdb: SearchParentsVector is unsupported for federated collections in v1")
	}
	return c.searchParentsVectorLocal(query, k, collectParentSearchOptions(opts))
}

func (c *Collection) searchVector(query []float32, k int, filters []FilterOption, federated bool) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.SearchVector(c.name, query, k, filters, false, 0, false)
	}
	if federated && c.db.shouldFederate() {
		peers := c.db.remoteShardTargets()
		sets := make([][]SearchResult, 1+len(peers))
		errs := make([]error, 1+len(peers))
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			sets[0], errs[0] = c.searchVectorLocal(query, k, filters)
		}()
		for i, peer := range peers {
			wg.Add(1)
			go func(i int, peer string) {
				defer wg.Done()
				client, err := c.db.peerClient(peer)
				if err != nil {
					errs[i+1] = err
					return
				}
				sets[i+1], errs[i+1] = client.SearchVector(c.name, query, k, filters, false, 0, true)
			}(i, peer)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
		return mergeSearchResultSets(k, sets...), nil
	}
	return c.searchVectorLocal(query, k, filters)
}

func (c *Collection) searchVectorLocal(query []float32, k int, filters []FilterOption) ([]SearchResult, error) {
	return c.searchVectorLocalCore(query, k, filters, true)
}

// searchVectorLocalCore is searchVectorLocal with a cloneMeta switch: when false,
// candidate Metadata maps are shared with the index (read-only to the caller).
func (c *Collection) searchVectorLocalCore(query []float32, k int, filters []FilterOption, cloneMeta bool) ([]SearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	// Snapshot all mutable fields under c.mu.RLock to avoid data races with
	// ReQuantize (which mutates c.bitWidth/c.seed under c.mu.Lock). The snapshot
	// is used to build a liveRerankCtx passed to rerankExact (B1b fix).
	c.mu.RLock()
	idx := c.index
	dim := c.dim
	snapBitWidth := c.bitWidth
	snapSeed := c.seed
	snapColdTier := c.coldTier
	snapRerankDepth := c.rerankDepth
	snapRawStoreEnabled := c.rawStoreEnabled
	snapQuantizer := c.quantizer
	if snapQuantizer == nil || c.quantizerDim != dim || c.quantizerBit != snapBitWidth || c.quantizerSd != snapSeed {
		switch typed := idx.(type) {
		case *index:
			snapQuantizer = typed.quantizer
		case *hnswIndex:
			snapQuantizer = typed.flat.quantizer
		default:
			snapQuantizer = nil
		}
	}
	c.mu.RUnlock()
	if idx == nil {
		return nil, nil
	}
	if len(query) != dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(query), dim)
	}
	// Build the liveRerankCtx snapshot once; used by all rerank call sites below.
	liveCtx := &liveRerankCtx{
		c:           c,
		coldTier:    snapColdTier,
		dim:         dim,
		bitWidth:    snapBitWidth,
		seed:        snapSeed,
		rerankDepth: snapRerankDepth,
		quantizer:   snapQuantizer,
	}
	// HNSW owns its own traversal (§10); only the flat path routes through Scorer.
	flat, isFlat := idx.(*index)
	if !isFlat {
		// HNSW path: when coldRecompute or coldRaw (with raw store) and
		// rerankDepth > 1, overfetch via searchCandidates then exact rerank (Task 4).
		hnsw, isHNSW := idx.(*hnswIndex)
		rerankEnabled := snapRerankDepth > 1 && (snapColdTier == coldRecompute || (snapColdTier == coldRaw && snapRawStoreEnabled))
		if isHNSW && rerankEnabled {
			kEff := k * snapRerankDepth
			cands, qvec := hnsw.searchCandidates(query, kEff, filters)
			reranked := rerankExact(liveCtx, cands, qvec, k)
			return candidatesToSearchResultsOpts(reranked, cloneMeta), nil
		}
		return idx.Search(query, k, filters), nil
	}
	return c.flatSearchViaScorer(flat, query, k, filters, liveCtx, cloneMeta), nil
}

// flatSearchViaScorer routes the flat search path through the active Scorer seam
// (§10). It reproduces the certified inline path: the same InnerProductPrepared
// per row, with matchesFilters pushed down (evaluated before scoring) and child/
// tombstoned rows excluded.
//
// The DEFAULT in-process path (no injected scorer) scores directly over the live
// entries under RLock via a zero-copy liveEntryCorpus, so it allocates NOTHING
// proportional to the corpus per query — restoring the old inline flat scan's QPS
// while keeping the Scorer seam and byte-equivalence. Only an injected scorer
// (e.g. GPU) pays for a corpusSnapshot, and a device scorer packs it once via
// SetCorpus (lazy by cardinality), never per query.
func (c *Collection) flatSearchViaScorer(flat *index, query []float32, k int, filters []FilterOption, liveCtx *liveRerankCtx, cloneMeta bool) []SearchResult {
	if k <= 0 {
		return nil
	}
	// Resolve optional auto-GPU scorer when enabled and no explicit scorer was injected.
	if c.scorer == nil && c.autoGPUScorer && len(filters) == 0 {
		c.autoGPUMu.Lock()
		if c.autoGPU == nil {
			c.autoGPU = newAutoGPUScorer(flat.quantizer)
		}
		ag := c.autoGPU
		c.autoGPUMu.Unlock()
		if !ag.unavailableAtomic.Load() {
			return c.flatSearchWithScorer(flat, ag, query, k, filters, liveCtx, cloneMeta)
		}
	}
	// No injected scorer: zero-copy live-entry scan (the hot, default path).
	if c.scorer == nil {
		return c.flatSearchLive(flat, query, k, filters, liveCtx, cloneMeta)
	}
	return c.flatSearchInjected(flat, query, k, filters, liveCtx, cloneMeta)
}

func (c *Collection) flatSearchLive(flat *index, query []float32, k int, filters []FilterOption, liveCtx *liveRerankCtx, cloneMeta bool) []SearchResult {
	c.mu.RLock()
	mat := c.matryoshka
	rawEnabled := c.rawStoreEnabled
	c.mu.RUnlock()
	if mat != nil && rawEnabled {
		c.preloadMatryoshkaRaw(flat, mat)
	}
	rerankEnabled := liveCtx.rerankDepth > 1 && (liveCtx.coldTier == coldRecompute || (liveCtx.coldTier == coldRaw && rawEnabled))
	if rerankEnabled {
		kEff := k * liveCtx.rerankDepth
		flat.mu.RLock()
		if len(flat.entries) == 0 {
			flat.mu.RUnlock()
			return nil
		}
		ds := newDefaultScorer(flat.quantizer)
		var hits []ScoredHit
		if mat != nil {
			var filterBits *roaringBitset
			if len(filters) > 0 && flat.metaIdx != nil {
				filterBits, _ = flat.metaIdx.Match(filters)
				if filterBits.Count() == 0 {
					flat.mu.RUnlock()
					return nil
				}
			}
			if mh, err := mat.search(flat, query, kEff, filterBits); err == nil {
				hits = mh
			}
		}
		if hits == nil {
			// Non-Matryoshka fallback: only now is the query prepared.
			pqPtr := flat.prepareQueryPooled(query)
			defer flat.releasePreparedQuery(pqPtr)
			pq := *pqPtr
			if len(filters) > 0 && flat.metaIdx != nil {
				matched, totalLive := flat.metaIdx.Match(filters)
				if matched.Count() == 0 {
					flat.mu.RUnlock()
					return nil
				}
				if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, kEff, matched, totalLive); ok {
					hits = fsHits
				} else {
					hits = ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: flat.entries}, pq, kEff, matched, totalLive)
				}
			} else {
				if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, kEff, nil, 0); ok {
					hits = fsHits
				} else {
					hits = ds.scoreTopKLiveUnfiltered(flat.entries, pq, kEff)
				}
			}
		}
		cands := make([]candidate, 0, len(hits))
		for _, h := range hits {
			entry := &flat.entries[h.Index] // identity mapping
			cands = append(cands, candidate{
				id:             entry.id,
				storedCode:     entry.qv, // by-value copy; self-contained after lock release
				text:           entry.text,
				quantizedScore: h.Score,
				version:        entry.version,
				metadata:       maybeCloneMetadata(entry.metadata, cloneMeta),
			})
		}
		flat.mu.RUnlock() // release before rerankExact (no lock held during forward pass)
		reranked := rerankExact(liveCtx, cands, query, k)
		return candidatesToSearchResultsOpts(reranked, cloneMeta)
	}

	flat.mu.RLock()
	defer flat.mu.RUnlock()
	if len(flat.entries) == 0 {
		return nil
	}
	ds := newDefaultScorer(flat.quantizer)
	var hits []ScoredHit
	if mat != nil {
		var filterBits *roaringBitset
		if len(filters) > 0 && flat.metaIdx != nil {
			filterBits, _ = flat.metaIdx.Match(filters)
			if filterBits.Count() == 0 {
				return nil
			}
		}
		if mh, err := mat.search(flat, query, k, filterBits); err == nil {
			hits = mh
		}
	}
	if hits == nil {
		// Non-Matryoshka fallback: only now is the query prepared.
		pqPtr := flat.prepareQueryPooled(query)
		defer flat.releasePreparedQuery(pqPtr)
		pq := *pqPtr
		if len(filters) > 0 && flat.metaIdx != nil {
			matched, totalLive := flat.metaIdx.Match(filters)
			if matched.Count() == 0 {
				return nil
			}
			if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, k, matched, totalLive); ok {
				hits = fsHits
			} else {
				hits = ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: flat.entries}, pq, k, matched, totalLive)
			}
		} else {
			if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, k, nil, 0); ok {
				hits = fsHits
			} else {
				hits = ds.scoreTopKLiveUnfiltered(flat.entries, pq, k)
			}
		}
	}
	results := make([]SearchResult, 0, len(hits))
	for _, h := range hits {
		entry := &flat.entries[h.Index] // identity mapping: Index == entry slot
		results = append(results, SearchResult{
			ID:       entry.id,
			Score:    h.Score,
			Text:     entry.text,
			Metadata: maybeCloneMetadata(entry.metadata, cloneMeta),
			Version:  entry.version,
		})
	}
	sortSearchResults(results)
	return results
}

func (c *Collection) flatSearchInjected(flat *index, query []float32, k int, filters []FilterOption, liveCtx *liveRerankCtx, cloneMeta bool) []SearchResult {
	return c.flatSearchWithScorer(flat, c.scorer, query, k, filters, liveCtx, cloneMeta)
}

func (c *Collection) flatSearchWithScorer(flat *index, activeScorer Scorer, query []float32, k int, filters []FilterOption, liveCtx *liveRerankCtx, cloneMeta bool) []SearchResult {
	rerankEnabled2 := liveCtx.rerankDepth > 1 && (liveCtx.coldTier == coldRecompute || (liveCtx.coldTier == coldRaw && c.rawStoreEnabled))
	kFetch := k
	if rerankEnabled2 {
		kFetch = k * liveCtx.rerankDepth
	}

	if len(filters) > 0 {
		return c.flatSearchLive(flat, query, k, filters, liveCtx, cloneMeta)
	}

	flat.mu.RLock()
	gen := flat.mutationGen
	// rowToEntry always maps the scorer's rows back to entry slots; it is cheap
	// to derive and must match whatever corpus the scorer ends up holding.
	var corpus []turboquant.IPQuantized
	var rowToEntry []int
	if gs, ok := activeScorer.(generationCorpusSetter); ok {
		// Generation-aware seam: the snapshot builder only runs when the scorer
		// has not already adopted flat.mutationGen, so an unchanged corpus costs
		// nothing per query. flat.mu is held, so the builder reads a consistent
		// snapshot keyed to gen.
		build := func() ([]turboquant.IPQuantized, []int) {
			corpus, rowToEntry = flat.corpusSnapshotLocked()
			return corpus, rowToEntry
		}
		gs.SetCorpusIfChanged(gen, build)
		if corpus == nil {
			// Scorer cache hit: it already holds the corpus for gen, so only the
			// row->slot map is needed to translate hits. Reuse the index's cached
			// map under RLock when it is fresh; never mutate idx.rowToEntry here.
			if flat.rowMapValid && flat.rowMapGen == flat.mutationGen {
				rowToEntry = flat.rowToEntry
			} else {
				// Stale: refresh under the write lock, then downgrade back to RLock.
				// The generation is rechecked because a writer may have raced in.
				// Refresh under the write lock, then downgrade. If a writer changed
				// mutationGen while we re-acquire the read lock, the row map no
				// longer matches the scorer's corpus; release and let the caller
				// retry the whole search against a fresh generation.
				flat.mu.RUnlock()
				flat.mu.Lock()
				rowToEntry, _ = flat.corpusRowMapLocked()
				flat.mu.Unlock()
				flat.mu.RLock()
				if flat.mutationGen != gen {
					flat.mu.RUnlock()
					return c.flatSearchWithScorer(flat, activeScorer, query, k, filters, liveCtx, cloneMeta)
				}
			}
		}
	} else {
		corpus, rowToEntry = flat.corpusSnapshotLocked()
		if cs, ok := activeScorer.(corpusSetter); ok {
			cs.SetCorpus(corpus)
		}
	}
	if len(corpus) == 0 {
		flat.mu.RUnlock()
		return nil
	}

	pqPtr := flat.prepareQueryPooled(query)
	defer flat.releasePreparedQuery(pqPtr)
	pq := *pqPtr
	hits := activeScorer.ScoreTopK(pq, kFetch, nil)
	if len(hits) == 0 && kFetch > 0 && len(corpus) > 0 {
		flat.mu.RUnlock()
		return c.flatSearchLive(flat, query, k, filters, liveCtx, cloneMeta)
	}

	if rerankEnabled2 {
		cands := make([]candidate, 0, len(hits))
		for _, h := range hits {
			if h.Index < 0 || h.Index >= len(rowToEntry) {
				continue
			}
			slot := rowToEntry[h.Index]
			if slot < 0 || slot >= len(flat.entries) {
				continue
			}
			entry := flat.entries[slot]
			if entry.child || entry.dead {
				continue
			}
			cands = append(cands, candidate{
				id:             entry.id,
				storedCode:     entry.qv, // by-value copy; self-contained after lock release
				text:           entry.text,
				quantizedScore: h.Score,
				version:        entry.version,
				metadata:       maybeCloneMetadata(entry.metadata, cloneMeta),
			})
		}
		flat.mu.RUnlock() // release before rerankExact (no lock held during forward pass)
		reranked := rerankExact(liveCtx, cands, query, k)
		return candidatesToSearchResultsOpts(reranked, cloneMeta)
	}

	results := make([]SearchResult, 0, len(hits))
	for _, h := range hits {
		if h.Index < 0 || h.Index >= len(rowToEntry) {
			continue
		}
		slot := rowToEntry[h.Index]
		if slot < 0 || slot >= len(flat.entries) {
			continue
		}
		entry := flat.entries[slot]
		if entry.child || entry.dead {
			continue
		}
		results = append(results, SearchResult{
			ID:       entry.id,
			Score:    h.Score,
			Text:     entry.text,
			Metadata: maybeCloneMetadata(entry.metadata, cloneMeta),
			Version:  entry.version,
		})
	}
	flat.mu.RUnlock()
	sortSearchResults(results)
	return results
}

// corpusSetter is the optional seam by which a CPU-side injected scorer adopts the
// collection's live corpus each search. Device-resident scorers (GPU) do not
// implement it and keep their own static corpus snapshot.
type corpusSetter interface {
	SetCorpus(corpus []turboquant.IPQuantized)
}

// scorerForSearch returns the active scorer for the flat path, lazily building a
// defaultScorer over the supplied live corpus when none was injected. An injected
// scorer that implements corpusSetter is refreshed with the live corpus so its
// row indices align with corpusSnapshot.
//
// When hasFilters is true the injected scorer is BYPASSED in favor of the default
// scorer: a device/GPU scorer has no on-device accept predicate, and filtering
// after top-k could drop below k (§6.2). The default scorer pushes the filter down.
func (c *Collection) scorerForSearch(flat *index, corpus []turboquant.IPQuantized, hasFilters bool) Scorer {
	if c.scorer != nil && !hasFilters {
		if cs, ok := c.scorer.(corpusSetter); ok {
			cs.SetCorpus(corpus)
		}
		return c.scorer
	}
	ds := newDefaultScorer(flat.quantizer)
	ds.SetCorpus(corpus)
	return ds
}

func (c *Collection) searchParentsVectorLocal(query []float32, k int, cfg parentSearchConfig) ([]ParentSearchResult, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	c.mu.RLock()
	idx := c.index
	dim := c.dim
	c.mu.RUnlock()
	if idx == nil {
		return nil, nil
	}
	if len(query) != dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(query), dim)
	}
	flat, ok := idx.(*index)
	if !ok {
		return nil, errors.New("corkscrewdb: SearchParentsVector requires flat quantized_only index in v1")
	}
	return flat.SearchParents(query, k, cfg)
}

func (c *Collection) History(id string) ([]Version, error) {
	return c.historyFor(id, true)
}

func (c *Collection) historyFor(id string, federated bool) ([]Version, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	if c.remote != nil {
		return c.remote.History(c.name, id, false, 0, false)
	}
	if federated && c.db.shouldFederate() && !c.db.isLocalOwner(c.name, id) {
		client, err := c.db.peerClient(c.db.ownerFor(c.name, id))
		if err != nil {
			return nil, err
		}
		return client.History(c.name, id, false, 0, true)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneVersionsSlab(c.history[id]), nil
}

// maybeCloneMetadata clones m when clone is true; otherwise it shares m.
func maybeCloneMetadata(m map[string]string, clone bool) map[string]string {
	if !clone {
		return m
	}
	return cloneMetadata(m)
}

// cloneVersionsSlab returns deep copies of src using packed backing slabs.
// Every payload kind is allocated once per call and carved into sub-slices
// with full 3-index caps ([:n:n]) so a caller append/mutation cannot spill
// into a neighbour's region. Metadata maps are cloned only when non-empty.
func cloneVersionsSlab(src []Version) []Version {
	out := make([]Version, len(src))
	if len(src) == 0 {
		return out
	}

	// Pre-count every payload so each slab is allocated exactly once.
	var nQ, nChild, nBytes, nIdx, nVal int
	for i := range src {
		v := &src[i]
		if v.Quantized != nil {
			nQ++
			nBytes += len(v.Quantized.MSE) + len(v.Quantized.Signs)
		}
		nBytes += len(v.RawHash)
		if v.Sparse != nil {
			nIdx += len(v.Sparse.Indices)
			nVal += len(v.Sparse.Values)
		}
		nChild += len(v.Children)
		for j := range v.Children {
			if ch := v.Children[j].Quantized; ch != nil {
				nQ++
				nBytes += len(ch.MSE) + len(ch.Signs)
			}
		}
	}

	qSlab := make([]turboquant.IPQuantized, nQ)
	childSlab := make([]ChildVector, nChild)
	byteSlab := make([]byte, nBytes)
	idxSlab := make([]uint32, nIdx)
	valSlab := make([]float32, nVal)
	sparseSlab := make([]SparseVector, 0, countSparse(src))

	var qUsed, childUsed, byteUsed, idxUsed, valUsed int

	takeBytes := func(b []byte) []byte {
		if len(b) == 0 {
			return nil
		}
		n := len(b)
		dst := byteSlab[byteUsed : byteUsed+n : byteUsed+n]
		copy(dst, b)
		byteUsed += n
		return dst
	}
	cloneQ := func(q *turboquant.IPQuantized) *turboquant.IPQuantized {
		if q == nil {
			return nil
		}
		dst := &qSlab[qUsed]
		qUsed++
		dst.MSE = takeBytes(q.MSE)
		dst.Signs = takeBytes(q.Signs)
		dst.ResNorm = q.ResNorm
		dst.Norm = q.Norm
		return dst
	}

	for i := range src {
		v := &src[i]
		o := &out[i]
		o.Quantized = cloneQ(v.Quantized)
		o.RawHash = takeBytes(v.RawHash)
		if v.Sparse != nil {
			sparseSlab = append(sparseSlab, SparseVector{})
			sv := &sparseSlab[len(sparseSlab)-1]
			if n := len(v.Sparse.Indices); n > 0 {
				sv.Indices = idxSlab[idxUsed : idxUsed+n : idxUsed+n]
				copy(sv.Indices, v.Sparse.Indices)
				idxUsed += n
			}
			if n := len(v.Sparse.Values); n > 0 {
				sv.Values = valSlab[valUsed : valUsed+n : valUsed+n]
				copy(sv.Values, v.Sparse.Values)
				valUsed += n
			}
			o.Sparse = sv
		}
		o.Text = v.Text
		o.Metadata = nil
		if len(v.Metadata) > 0 {
			o.Metadata = cloneMetadata(v.Metadata)
		}
		o.LamportClock = v.LamportClock
		o.ActorID = v.ActorID
		o.WallClock = v.WallClock
		o.Tombstone = v.Tombstone
		o.dim = v.dim
		if n := len(v.Children); n > 0 {
			kids := childSlab[childUsed : childUsed+n : childUsed+n]
			childUsed += n
			for j := range v.Children {
				ch := &v.Children[j]
				kids[j] = ChildVector{
					ID:        ch.ID,
					Quantized: cloneQ(ch.Quantized),
					Text:      ch.Text,
					dim:       ch.dim,
				}
				if len(ch.Metadata) > 0 {
					kids[j].Metadata = cloneMetadata(ch.Metadata)
				}
			}
			o.Children = kids
		}
	}
	return out
}

func countSparse(src []Version) int {
	n := 0
	for i := range src {
		if src[i].Sparse != nil {
			n++
		}
	}
	return n
}

func (c *Collection) Delete(id string) error {
	if c.readOnly {
		return ErrReadOnly
	}
	return c.delete(id, true)
}

func (c *Collection) delete(id string, federated bool) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if c.remote != nil {
		return c.remote.Delete(c.name, id, false)
	}
	if federated && c.db.shouldFederate() && !c.db.isLocalOwner(c.name, id) {
		client, err := c.db.peerClient(c.db.ownerFor(c.name, id))
		if err != nil {
			return err
		}
		return client.Delete(c.name, id, true)
	}
	if c.db != nil && c.db.isFrozenKey(c.name, id) {
		return ErrRebalanceInProgress
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("corkscrewdb: id is required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var latest Version
	if versions := c.history[id]; len(versions) > 0 {
		latest = cloneVersion(versions[len(versions)-1])
	}
	version := Version{
		Text:         latest.Text,
		Metadata:     cloneMetadata(latest.Metadata),
		LamportClock: c.clock.Now(),
		ActorID:      c.clock.ActorID(),
		WallClock:    time.Now().UTC(),
		Tombstone:    true,
	}
	entry := walpkg.Entry{
		Kind:         walpkg.EntryTombstone,
		CollectionID: c.name,
		VectorID:     id,
		Text:         version.Text,
		Metadata:     cloneMetadata(version.Metadata),
		LamportClock: version.LamportClock,
		ActorID:      version.ActorID,
		WallClock:    version.WallClock,
	}
	if err := c.wal.Append(entry); err != nil {
		return err
	}
	if c.db.streamer != nil {
		c.db.streamer.Record(c.name, entry)
	}
	if _, err := c.applyVersionLocked(id, version, true); err != nil {
		return err
	}
	return nil
}

// AtTime returns a point-in-time view of the collection at the given wall-clock time.
func (c *Collection) AtTime(t time.Time) *CollectionView {
	hlc := packHLC(uint64(t.UnixMilli()), hlcLogicalMask) // capture all same-ms logical counters
	return c.At(hlc)
}

func (c *Collection) At(maxLamport uint64) *CollectionView {
	if c == nil {
		return &CollectionView{err: errors.New("corkscrewdb: nil collection")}
	}
	if c.err != nil {
		return &CollectionView{err: c.err}
	}
	if c.remote != nil {
		return &CollectionView{
			name:     c.name,
			remote:   c.remote,
			useAt:    true,
			atClock:  maxLamport,
			reranker: c.db.Reranker(),
		}
	}
	view := &CollectionView{
		name:          c.name,
		encoder:       c.encoder,
		history:       make(map[string][]Version),
		sparseSet:     make(map[string]*SparseVector),
		sparseEnabled: c.sparseEnabled,
		reranker:      c.db.Reranker(),
	}

	c.mu.RLock()
	if c.err != nil {
		view.err = c.err
		c.mu.RUnlock()
		return view
	}
	// Read mutable fields UNDER c.mu.RLock to avoid data race with ReQuantize,
	// which mutates c.bitWidth/c.seed/c.coldTier under c.mu.Lock (B1a fix).
	view.coldTier = c.coldTier
	view.rerankDepth = c.rerankDepth
	view.bitWidth = c.bitWidth
	view.seed = c.seed
	view.dim = c.dim
	view.autoBM25 = c.autoBM25
	view.rawStore = c.rawStore
	view.rawStoreEnabled = c.rawStoreEnabled
	if c.autoBM25 {
		view.bm25 = newBM25Index()
	}
	var cachedQ *turboquant.IPQuantizer
	if c.quantizer != nil && c.quantizerDim == c.dim && c.quantizerBit == c.bitWidth && c.quantizerSd == c.seed {
		cachedQ = c.quantizer
	} else if c.dim > 0 {
		switch idx := c.index.(type) {
		case *index:
			cachedQ = idx.quantizer
		case *hnswIndex:
			cachedQ = idx.flat.quantizer
		}
	}
	view.quantizer = cachedQ

	// Clamp the cutoff to the live clock: a view can never see past the head,
	// and a cutoff beyond it would otherwise pin a cache entry that never matches.
	if cur := c.clock.Current(); maxLamport > cur {
		maxLamport = cur
	}
	// Try the view-index cache. Historical view indices are immutable; the live
	// head is invalidated on write (D7). A hit reuses the shared *index together
	// with the immutable bm25/sparse/Matryoshka/history scaffolding, so the view
	// is assembled in O(1) without rescanning history.
	var flat *index
	cached := false
	if c.viewCache != nil {
		if ve, ok := c.viewCache.get(maxLamport); ok && ve.index != nil {
			flat = ve.index
			view.dim = ve.dim
			cached = true
			if ve.history != nil && ve.sparseSet != nil {
				view.history = ve.history
				view.sparseSet = ve.sparseSet
				if ve.bm25 != nil {
					view.bm25 = ve.bm25
				}
				if ve.matryoshka != nil {
					view.matryoshka = ve.matryoshka
				}
				view.index = flat
				c.mu.RUnlock()
				return view
			}
		}
	}
	if !cached && c.dim > 0 {
		if cachedQ != nil {
			flat = newIndexWithQuantizer(cachedQ)
		} else {
			flat = newIndex(c.dim, c.bitWidth, c.seed)
		}
	}

	headIDs := make(map[string]struct{}, len(c.history))
	var historicalHashes map[string][]byte

	for id, versions := range c.history {
		// versions is sorted ascending by (LamportClock, ActorID); binary-search the
		// last version with LamportClock <= maxLamport (the cutoff has the max logical
		// counter so same-ms later writes ARE included — preserves AtTime semantics).
		hi := sort.Search(len(versions), func(i int) bool {
			return versions[i].LamportClock > maxLamport
		})
		if hi == 0 {
			continue // no version visible at this clock
		}
		latest := versions[hi-1] // greatest (LamportClock,ActorID) <= maxLamport

		// Shallow: Version fields are immutable once stored (writers only append
		// new versions or replace the Quantized pointer under c.mu.Lock, which
		// the view's own slice header never observes). Cap the slice so an
		// append by any holder cannot clobber the live backing array.
		view.history[id] = versions[:hi:hi]
		if !latest.Tombstone {
			if hi == len(versions) {
				headIDs[id] = struct{}{}
			} else if len(latest.RawHash) > 0 && c.rawStoreEnabled && c.rawStore != nil {
				if historicalHashes == nil {
					historicalHashes = make(map[string][]byte)
				}
				historicalHashes[id] = append([]byte(nil), latest.RawHash...)
			}
		}

		// §3.2 (view): populate the sparse active set OUTSIDE the index guard.
		if !latest.Tombstone && latest.Sparse != nil {
			view.sparseSet[id] = latest.Sparse
		}
		if !latest.Tombstone && view.bm25 != nil {
			view.bm25.Upsert(id, latest.Text, latest.Metadata)
		}
		// Index population only on a cache miss (a cache hit reuses the built index).
		if !cached && !latest.Tombstone && flat != nil {
			if latest.Quantized != nil {
				flat.addQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
			} else if len(latest.Children) > 0 {
				for _, child := range latest.Children {
					flat.addPackedChild(id, latest, child)
				}
			}
		}
	}
	if flat != nil {
		view.index = flat
	}
	if c.matryoshka != nil {
		// Copy cached codes ONLY for IDs whose visible version matches the live
		// head so future edits never leak into historical At() views.
		view.matryoshka = c.matryoshka.cloneForView(headIDs)
	}
	if !cached && flat != nil && c.viewCache != nil {
		// Cache the full scaffolding (shallow: versions[:hi:hi] slices and the
		// immutable sparse/bm25/matryoshka values) so the next hit is O(1).
		c.viewCache.putEntry(viewEntry{
			clock:      maxLamport,
			index:      flat,
			dim:        view.dim,
			bm25:       view.bm25,
			sparseSet:  view.sparseSet,
			matryoshka: view.matryoshka,
			history:    view.history,
		})
	}
	c.mu.RUnlock()

	if view.matryoshka != nil && len(historicalHashes) > 0 {
		for id, h := range historicalHashes {
			raw, err := c.getRaw(h)
			if err != nil {
				continue
			}
			vec, err := decodeRawFloat32(raw)
			if err != nil {
				continue
			}
			view.matryoshka.recordRaw(id, vec)
		}
	}
	return view
}

func (v *CollectionView) Search(query string, k int, filters ...FilterOption) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.Search(v.name, query, k, filters, v.useAt, v.atClock, false)
	}
	vector, err := v.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	return v.SearchVector(vector, k, filters...)
}

func (v *CollectionView) SearchVector(query []float32, k int, filters ...FilterOption) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.SearchVector(v.name, query, k, filters, v.useAt, v.atClock, false)
	}
	if v.index == nil {
		return nil, nil
	}
	if len(query) != v.dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(query), v.dim)
	}

	// Exact rerank for view: supports both coldRecompute and coldRaw (when raw store
	// is enabled). When rerankDepth <= 1, uses Matryoshka funnel when configured,
	// falling back to plain index.Search.
	if v.rerankDepth > 1 && (v.coldTier == coldRecompute || (v.coldTier == coldRaw && v.rawStoreEnabled && v.rawStore != nil)) {
		flat, ok := v.index.(*index)
		if ok {
			kEff := k * v.rerankDepth
			flat.mu.RLock()
			if len(flat.entries) == 0 {
				flat.mu.RUnlock()
				return nil, nil
			}
			var hits []ScoredHit
			var filterBits *roaringBitset
			var viewTotalLive int
			if len(filters) > 0 && flat.metaIdx != nil {
				filterBits, viewTotalLive = flat.metaIdx.Match(filters)
				if filterBits.Count() == 0 {
					flat.mu.RUnlock()
					return nil, nil
				}
			}
			if v.matryoshka != nil {
				if mh, err := v.matryoshka.search(flat, query, kEff, filterBits); err == nil {
					hits = mh
				}
			}
			if hits == nil {
				ds := newDefaultScorer(flat.quantizer)
				pqPtr := flat.prepareQueryPooled(query)
				defer flat.releasePreparedQuery(pqPtr)
				pq := *pqPtr
				if filterBits != nil {
					// Filtered: FastScan over the metadata bitset when available.
					if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, kEff, filterBits, viewTotalLive); ok {
						hits = fsHits
					} else {
						hits = ds.scoreTopKFilteredBitset(liveEntryCorpus{entries: flat.entries}, pq, kEff, filterBits, viewTotalLive)
					}
				} else if fsHits, ok := ds.scoreFastScanParallel(flat, query, pq, kEff, nil, 0); ok {
					hits = fsHits
				} else {
					corpus := liveEntryCorpus{entries: flat.entries}
					accept := func(row int) bool {
						entry := &flat.entries[row]
						if entry.child || entry.dead {
							return false
						}
						return matchesFilters(entry.metadata, filters)
					}
					hits = ds.scoreTopKOver(corpus, pq, kEff, accept)
				}
			}
			cands := make([]candidate, 0, len(hits))
			for _, h := range hits {
				entry := &flat.entries[h.Index]
				cands = append(cands, candidate{
					id:             entry.id,
					storedCode:     entry.qv, // by-value copy; self-contained after lock release
					text:           entry.text,
					quantizedScore: h.Score,
					version:        entry.version,
					metadata:       cloneMetadata(entry.metadata),
				})
			}
			flat.mu.RUnlock() // release before rerankExact (no lock held during forward pass)

			ctx := &viewRerankCtx{
				encoder:         v.encoder,
				coldTier:        v.coldTier,
				dim:             v.dim,
				bitWidth:        v.bitWidth,
				seed:            v.seed,
				quantizer:       flat.quantizer,
				history:         v.history,
				rawStore:        v.rawStore,
				rawStoreEnabled: v.rawStoreEnabled,
			}
			reranked := rerankExact(ctx, cands, query, k)
			return candidatesToSearchResults(reranked), nil
		}
	}

	if v.matryoshka != nil {
		if flat, ok := v.index.(*index); ok && flat != nil {
			if _, validDim := v.matryoshka.quantizer.PrefixBandCount(len(query)); validDim {
				return searchPrefixVectorOnFlat(v.matryoshka, flat, query, k, filters)
			}
		}
	}

	return v.index.Search(query, k, filters), nil
}

// SearchPrefix encodes query via the view's EmbeddingProvider, slices and
// L2-normalizes the first prefixDim dimensions, and searches the point-in-time
// view's Matryoshka prefix funnel.
func (v *CollectionView) SearchPrefix(query string, prefixDim int, k int, filters ...FilterOption) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.SearchPrefix(v.name, query, prefixDim, k, filters, v.useAt, v.atClock, false)
	}
	if prefixDim <= 0 {
		return nil, fmt.Errorf("corkscrewdb: prefix dimension must be > 0, got %d", prefixDim)
	}
	vec, err := v.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	if prefixDim > len(vec) {
		return nil, fmt.Errorf("corkscrewdb: prefix dimension %d exceeds query embedding dimension %d", prefixDim, len(vec))
	}
	prefix := sliceAndNormalizePrefix(vec, prefixDim)
	return v.SearchPrefixVector(prefix, k, filters...)
}

// SearchPrefixVector searches a point-in-time view using a Matryoshka prefix
// query vector via turboquant's band-major funnel.
func (v *CollectionView) SearchPrefixVector(queryPrefix []float32, k int, filters ...FilterOption) ([]SearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.SearchPrefixVector(v.name, queryPrefix, k, filters, v.useAt, v.atClock, false)
	}
	if k <= 0 {
		return nil, nil
	}
	if v.matryoshka == nil {
		return nil, errors.New("corkscrewdb: SearchPrefixVector requires WithMatryoshkaPrefixFunnel or WithAutoMatryoshka")
	}
	flat, ok := v.index.(*index)
	if !ok || flat == nil {
		return nil, nil
	}
	return searchPrefixVectorOnFlat(v.matryoshka, flat, queryPrefix, k, filters)
}

func (v *CollectionView) SearchParents(query string, k int, opts ...ParentSearchOption) ([]ParentSearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return nil, errors.New("corkscrewdb: SearchParents is unsupported over remote collections in v1")
	}
	vector, err := v.encoder.EncodeQuery(query)
	if err != nil {
		return nil, err
	}
	return v.SearchParentsVector(vector, k, opts...)
}

func (v *CollectionView) SearchParentsVector(query []float32, k int, opts ...ParentSearchOption) ([]ParentSearchResult, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return nil, errors.New("corkscrewdb: SearchParentsVector is unsupported over remote collections in v1")
	}
	if v.index == nil {
		return nil, nil
	}
	if len(query) != v.dim {
		return nil, fmt.Errorf("corkscrewdb: query dimension %d does not match collection dimension %d", len(query), v.dim)
	}
	flat, ok := v.index.(*index)
	if !ok {
		return nil, errors.New("corkscrewdb: SearchParentsVector requires flat quantized_only index in v1")
	}
	return flat.SearchParents(query, k, collectParentSearchOptions(opts))
}

func (v *CollectionView) History(id string) ([]Version, error) {
	if v.err != nil {
		return nil, v.err
	}
	if v.remote != nil {
		return v.remote.History(v.name, id, v.useAt, v.atClock, false)
	}
	return cloneVersionsSlab(v.history[id]), nil
}

// RebuildIndex rebuilds the collection's vector index using the target algorithm.
// All existing vectors are copied into the new index structure.
func (c *Collection) RebuildIndex(target IndexType) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()

	if c.index == nil {
		return nil
	}

	switch target {
	case IndexHNSW:
		params := c.hnsw
		if params.M == 0 && params.EfConstruction == 0 && params.EfSearch == 0 {
			params = defaultHNSWParams()
		}
		hw := newHNSWIndexWithQuantizer(c.quantizerLocked(c.dim), params)
		// Re-insert all live entries directly from stored codes (no raw vector).
		for id, versions := range c.history {
			if len(versions) == 0 {
				continue
			}
			latest := versions[len(versions)-1]
			if latest.Tombstone || latest.Quantized == nil {
				continue
			}
			hw.AddQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
		}
		c.index = hw
		c.indexType = IndexHNSW
		c.hnsw = params
	case IndexFlat:
		switch idx := c.index.(type) {
		case *index:
			return nil // already flat
		case *hnswIndex:
			c.index = idx.flat
		default:
			return errors.New("corkscrewdb: unknown index type")
		}
		c.indexType = IndexFlat
	default:
		return fmt.Errorf("corkscrewdb: unsupported index type %d", target)
	}
	c.dirty = true
	meta := c.snapshotMetaLocked()
	locked = false
	c.mu.Unlock()
	return c.db.persistCollectionMeta(c.name, meta)
}

// ReQuantize recomputes and re-quantizes the FULL per-id history at new
// (bitWidth, seed) parameters. It requires the collection to be in
// coldRecompute mode (which stores per-version text needed for recomputation).
//
// Algorithm:
//  1. Reject unless coldTier == coldRecompute.
//  2. Acquire c.mu.Lock().
//  3. Iterate every id's history; for each non-tombstone dense version, batch
//     the version.Text values and call EncodeBatch in fixed-size batches.
//  4. Per version: OLD-param drift-detect — requantize the recomputed raw at
//     the CURRENT (c.bitWidth, c.seed) and byteEqualQuantized against the
//     stored Quantized. Mismatch aborts with ErrEmbedderDriftDetected (NO
//     partial write — staging map guarantees in-memory atomicity) unless
//     WithAllowReQuantizeDrift() was passed.
//  5. After all versions pass (or drift override): requantize at NEW params,
//     install into the staging map.
//  6. Install staging into c.history, update c.bitWidth/c.seed.
//  7. Rebuild the live index at new params (re-add live codes).
//  8. Invalidate the view cache (historical views held OLD-param codes).
//
// Lock ordering (CRITICAL — persistSnapshot acquires c.mu internally and
// sync.RWMutex is NON-reentrant): do all in-memory work under c.mu, then
// RELEASE c.mu BEFORE calling persistSnapshot and persistCollectionMeta.
// The in-memory install is atomic under the lock; the snapshot is the
// durable commit.
//
// Durability is via a fresh SNAPSHOT (Resolution 5), NOT new WAL entries.
// A re-appended EntryPut with the same (LamportClock, ActorID) is DEDUPED
// by applyVersionLocked on replay, silently reloading the OLD code. The
// snapshot writes every version's new Quantized and resets the WAL via
// pruneWALLocked, so no pre-requant EntryPut survives to be replayed.
func (c *Collection) ReQuantize(bitWidth int, seed int64, opts ...ReQuantizeOption) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	if bitWidth < 2 {
		return errors.New("corkscrewdb: bit width must be >= 2")
	}
	if seed < 0 {
		return errors.New("corkscrewdb: quantizer seed must be >= 0")
	}
	cfg := collectReQuantizeOptions(opts)

	// Step 1: reject unless coldRecompute.
	if c.coldTier != coldRecompute {
		return fmt.Errorf("corkscrewdb: ReQuantize requires a recompute-mode collection (WithRecomputeRawFromText); current mode is not recompute")
	}

	const batchSize = 256

	// Step 2-8: hold c.mu for the entire in-memory phase; release before persist.
	c.mu.Lock()
	if c.dim <= 0 {
		c.bitWidth = bitWidth
		c.seed = seed
		c.quantizer = nil
		c.quantizerDim = 0
		c.quantizerBit = 0
		c.quantizerSd = 0
		c.dirty = true
		meta := c.snapshotMetaLocked()
		c.mu.Unlock()
		if err := c.persistSnapshot(); err != nil {
			return fmt.Errorf("corkscrewdb: ReQuantize persistSnapshot failed: %w", err)
		}
		c.writeCachesBestEffort()
		if err := c.db.persistCollectionMeta(c.name, meta); err != nil {
			return fmt.Errorf("corkscrewdb: ReQuantize persistCollectionMeta failed: %w", err)
		}
		return nil
	}

	oldQ := c.quantizerLocked(c.dim)
	newQ := turboquant.NewIPWithSeed(c.dim, bitWidth, seed)

	// Collect all (id, versionIndex) that have non-tombstone dense versions
	// with text. We process in id-sorted order for determinism.
	type versionRef struct {
		id  string
		idx int
	}
	ids := make([]string, 0, len(c.history))
	for id := range c.history {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	// Build the flat list of references we need to process.
	var refs []versionRef
	for _, id := range ids {
		versions := c.history[id]
		for vi, v := range versions {
			if v.Tombstone || v.Quantized == nil || v.Text == "" {
				continue
			}
			refs = append(refs, versionRef{id: id, idx: vi})
		}
	}

	// staging maps (id, versionIndex) -> new *turboquant.IPQuantized
	type stageKey struct {
		id  string
		idx int
	}
	staging := make(map[stageKey]*turboquant.IPQuantized, len(refs))
	var latestMatRaw map[string][]float32
	if c.matryoshka != nil {
		latestMatRaw = make(map[string][]float32, len(ids))
	}

	// Process in batches of batchSize; one batch resident at a time.
	for start := 0; start < len(refs); start += batchSize {
		end := start + batchSize
		if end > len(refs) {
			end = len(refs)
		}
		batch := refs[start:end]

		texts := make([]string, len(batch))
		for i, ref := range batch {
			texts[i] = c.history[ref.id][ref.idx].Text
		}

		encoded, err := c.encoder.EncodeDocuments(texts)
		if err != nil {
			c.mu.Unlock()
			return fmt.Errorf("corkscrewdb: ReQuantize EncodeBatch failed: %w", err)
		}
		if len(encoded) == 0 {
			c.mu.Unlock()
			return errors.New("corkscrewdb: ReQuantize EncodeBatch returned no vectors")
		}
		if len(encoded) != len(batch) {
			c.mu.Unlock()
			return fmt.Errorf("corkscrewdb: ReQuantize EncodeBatch returned %d vectors for %d texts", len(encoded), len(batch))
		}

		for i, ref := range batch {
			raw := encoded[i]
			if len(raw) == 0 {
				c.mu.Unlock()
				return fmt.Errorf("corkscrewdb: ReQuantize: EncodeBatch returned empty vector for id %q version %d", ref.id, ref.idx)
			}
			if len(raw) != c.dim {
				c.mu.Unlock()
				return fmt.Errorf("corkscrewdb: ReQuantize: EncodeBatch returned dimension %d for id %q, want %d", len(raw), ref.id, c.dim)
			}

			stored := c.history[ref.id][ref.idx].Quantized

			// OLD-param drift-detect: requantize at current (old) params and compare.
			if !cfg.allowDrift {
				recompAtOld := oldQ.Quantize(raw)
				if len(stored.MSE) == 0 || !byteEqualQuantized(&recompAtOld, stored) {
					c.mu.Unlock()
					return fmt.Errorf("%w: id %q version %d codes do not match recomputed old-param codes",
						ErrEmbedderDriftDetected, ref.id, ref.idx)
				}
			}

			// Requantize at NEW params.
			newCode := newQ.Quantize(raw)
			staging[stageKey{ref.id, ref.idx}] = &newCode
			if latestMatRaw != nil && ref.idx == len(c.history[ref.id])-1 {
				latestMatRaw[ref.id] = append([]float32(nil), raw...)
			}
		}
	}

	// All versions passed (or drift allowed). Install staging into c.history.
	for key, newCode := range staging {
		c.history[key.id][key.idx].Quantized = newCode
	}

	// Update collection params and cached quantizer.
	c.bitWidth = bitWidth
	c.seed = seed
	c.quantizer = newQ
	c.quantizerDim = c.dim
	c.quantizerBit = bitWidth
	c.quantizerSd = seed

	if c.matryoshka != nil {
		rebuiltMat := newMatryoshkaIndex(c.matryoshka.spec, seed, c.matryoshka.shortlistFactor)
		for _, id := range ids {
			versions := c.history[id]
			if len(versions) == 0 || versions[len(versions)-1].Tombstone {
				continue
			}
			if raw, ok := latestMatRaw[id]; ok {
				rebuiltMat.recordRaw(id, raw)
			}
		}
		c.matryoshka = rebuiltMat
	}

	// Rebuild the live index at new params — mirror RebuildIndex's re-add loop
	// but using the new (bitWidth, seed) quantizer embedded in a fresh index.
	if c.index != nil && c.dim > 0 {
		// Build the rebuilt index only for the variant that consumes it: an HNSW
		// index rebuilds its own graph from the same codes, so the throwaway flat
		// pass is skipped for that case.
		switch idx := c.index.(type) {
		case *hnswIndex:
			params := c.hnsw
			if params.M == 0 && params.EfConstruction == 0 && params.EfSearch == 0 {
				params = defaultHNSWParams()
			}
			hw := newHNSWIndexWithQuantizer(newQ, params)
			for _, id := range ids {
				versions := c.history[id]
				if len(versions) == 0 {
					continue
				}
				latest := versions[len(versions)-1]
				if latest.Tombstone || latest.Quantized == nil {
					continue
				}
				hw.AddQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
			}
			_ = idx
			c.index = hw
		default:
			newIdx := newIndexWithQuantizer(newQ)
			for _, id := range ids {
				versions := c.history[id]
				if len(versions) == 0 {
					continue
				}
				latest := versions[len(versions)-1]
				if latest.Tombstone || latest.Quantized == nil {
					continue
				}
				newIdx.addQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
			}
			c.index = newIdx
		}
	}

	// Invalidate the view cache: all historical views are at the OLD params.
	if c.viewCache != nil {
		c.viewCache.invalidateHead(0)
	}

	c.dirty = true
	meta := c.snapshotMetaLocked()

	// CRITICAL: release c.mu BEFORE calling persistSnapshot and persistCollectionMeta.
	// Both acquire c.mu / db.mu internally; sync.RWMutex is NON-reentrant and
	// holding c.mu across these calls would self-deadlock.
	c.mu.Unlock()

	// Durability via SNAPSHOT (Resolution 5): persistSnapshot writes every
	// version's new Quantized and resets the WAL (pruneWALLocked), so no
	// pre-requant EntryPut survives to be replayed on reopen.
	if err := c.persistSnapshot(); err != nil {
		return fmt.Errorf("corkscrewdb: ReQuantize persistSnapshot failed: %w", err)
	}
	c.writeCachesBestEffort()
	if err := c.db.persistCollectionMeta(c.name, meta); err != nil {
		return fmt.Errorf("corkscrewdb: ReQuantize persistCollectionMeta failed: %w", err)
	}
	return nil
}

func (c *Collection) usable() error {
	if c == nil {
		return errors.New("corkscrewdb: nil collection")
	}
	if c.err != nil {
		return c.err
	}
	if c.db == nil {
		return errors.New("corkscrewdb: collection is not attached to a database")
	}
	if c.db.isClosed() {
		return errors.New("corkscrewdb: database is closed")
	}
	return nil
}

func (c *Collection) putVector(id string, vector []float32, text string, metadata map[string]string, sparse *SparseVector, federated bool) error {
	// Phase 1 (lock-free): quantize and persist the raw blob outside c.mu so
	// concurrent readers and writers are not serialized behind the hot-tier
	// quantization or the raw-store fsync. Codes are re-derived under the lock
	// below if ReQuantize changed (bitWidth, seed) in the meantime.
	c.mu.RLock()
	qBit, qSeed, rawOn := c.bitWidth, c.seed, c.rawStoreEnabled
	c.mu.RUnlock()
	q, _, _ := c.getOrCreateQuantizer(len(vector))
	qv := q.Quantize(vector)
	var rawHash []byte
	if rawOn {
		hash, err := c.rawStore.Put(rawFloat32Bytes(vector))
		if err != nil {
			return err
		}
		rawHash = hash
	}

	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()

	if sparse != nil {
		if !c.sparseEnabled {
			return errors.New("corkscrewdb: sparse vector supplied but collection was not created WithSparse")
		}
		if err := validateSparseVector(sparse); err != nil {
			return err
		}
	}

	// Recompute mode requires text on every dense write (O5 / §5.8): without text
	// there is nothing to re-derive raw floats from.
	if c.coldTier == coldRecompute && strings.TrimSpace(text) == "" {
		return ErrRecomputeRequiresText
	}

	if err := c.validateRawVectorLocked(vector); err != nil {
		return err
	}
	// If ReQuantize moved (bitWidth, seed) between phase 1 and now, re-quantize
	// under the lock so the stored codes match the collection parameters.
	if c.bitWidth != qBit || c.seed != qSeed {
		qv = c.quantizerLocked(len(vector)).Quantize(vector)
	}
	version := Version{
		Text:         text,
		Metadata:     cloneMetadata(metadata),
		LamportClock: c.clock.Now(),
		ActorID:      c.clock.ActorID(),
		WallClock:    time.Now().UTC(),
	}
	version.Quantized = &qv
	version.dim = len(vector)
	version.Sparse = cloneSparseVector(sparse)
	// Raw blob was made durable BEFORE the WAL append (cold tier).
	// For coldRecompute, rawStoreEnabled is false and RawHash stays nil.
	version.RawHash = rawHash
	if err := c.validateVersionLocked(version); err != nil {
		return err
	}
	entry := walpkg.Entry{
		Kind:         walpkg.EntryPut,
		CollectionID: c.name,
		VectorID:     id,
		Quantized:    toWALQuantized(version.Quantized),
		Dim:          version.dim,
		RawHash:      version.RawHash,
		Sparse:       toWALSparse(version.Sparse),
		Text:         version.Text,
		Metadata:     cloneMetadata(version.Metadata),
		LamportClock: version.LamportClock,
		ActorID:      version.ActorID,
		WallClock:    version.WallClock,
	}
	if err := c.wal.Append(entry); err != nil {
		return err
	}
	if c.db.streamer != nil {
		c.db.streamer.Record(c.name, entry)
	}
	createdDim, err := c.applyVersionLocked(id, version, true)
	if err != nil {
		return err
	}
	if c.matryoshka != nil {
		c.matryoshka.recordRaw(id, vector)
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

func (c *Collection) validateVersionLocked(version Version) error {
	return c.validateVersionForDimLocked(version, c.dim)
}

func (c *Collection) validateVersionForDimLocked(version Version, collectionDim int) error {
	if version.Tombstone {
		return nil
	}
	if collectionDim == 0 && version.dim == 0 {
		return errors.New("corkscrewdb: collection dimension is required for dense versions")
	}
	if collectionDim != 0 && version.dim != 0 && version.dim != collectionDim {
		return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", version.dim, collectionDim)
	}
	dim := collectionDim
	if dim == 0 {
		dim = version.dim
	}
	if len(version.Children) > 0 {
		for _, child := range version.Children {
			if strings.TrimSpace(child.ID) == "" {
				return errors.New("corkscrewdb: child id is required")
			}
			if child.dim != 0 && child.dim != dim {
				return fmt.Errorf("corkscrewdb: child vector dimension %d does not match collection dimension %d", child.dim, dim)
			}
			if err := validateQuantizedPayload(child.Quantized, dim, c.bitWidth); err != nil {
				return err
			}
		}
		return nil
	}
	return validateQuantizedPayload(version.Quantized, dim, c.bitWidth)
}

func (c *Collection) validateRawVectorLocked(vector []float32) error {
	if len(vector) == 0 {
		return errors.New("corkscrewdb: empty embedding")
	}
	if c.dim != 0 && len(vector) != c.dim {
		return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", len(vector), c.dim)
	}
	return nil
}

func (c *Collection) applyVersionLocked(id string, version Version, markDirty bool) (bool, error) {
	if err := c.validateVersionLocked(version); err != nil {
		return false, err
	}
	createdDim := false
	if !version.Tombstone && c.dim == 0 && version.dim > 0 {
		c.dim = version.dim
		createdDim = true
	}
	if c.autoMatryoshka && c.matryoshka == nil && c.dim > 0 {
		if spec, ok := DefaultMatryoshkaSpec(c.dim); ok {
			c.matryoshka = newMatryoshkaIndex(spec, c.seed, c.matryoshkaShort)
		}
	}

	// O(log v) ordered insert by (LamportClock, ActorID) with neighborhood dedup.
	versions := c.history[id]
	pos := sort.Search(len(versions), func(i int) bool {
		if versions[i].LamportClock != version.LamportClock {
			return versions[i].LamportClock >= version.LamportClock
		}
		return versions[i].ActorID >= version.ActorID
	})
	// Neighborhood dedup: identical (LamportClock, ActorID) already present?
	if pos < len(versions) && versions[pos].LamportClock == version.LamportClock && versions[pos].ActorID == version.ActorID {
		return false, nil
	}
	cloned := cloneVersion(version)
	versions = append(versions, Version{})
	copy(versions[pos+1:], versions[pos:])
	versions[pos] = cloned
	c.history[id] = versions
	latest := versions[len(versions)-1]

	// §3.2: clear any prior sparse entry UNCONDITIONALLY, outside the
	// `c.index != nil` guard, so a tombstone or sparse-less replacement always
	// drops the stale sparse channel even when the dense index is absent.
	delete(c.sparseSet, id)
	if c.sparseIdx != nil {
		c.sparseIdx.Delete(id)
	}

	if c.index != nil {
		c.index.Remove(id)
		if flat, ok := c.index.(*index); ok {
			flat.removePackedChildren(id)
		}
	}
	if !latest.Tombstone {
		if c.index == nil {
			// During deferred reopen, build a flat index even for HNSW collections;
			// the graph is adopted from cache or built once after the freshness check.
			q := c.quantizerLocked(c.dim)
			if c.indexType == IndexHNSW && len(latest.Children) == 0 && !c.deferHNSWBuild {
				c.index = newHNSWIndexWithQuantizer(q, c.hnsw)
			} else {
				c.index = newIndexWithQuantizer(q)
			}
		}
		switch idx := c.index.(type) {
		case *index:
			if latest.Quantized != nil {
				idx.addQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
			} else if len(latest.Children) > 0 {
				for _, child := range latest.Children {
					idx.addPackedChild(id, latest, child)
				}
			} else {
				return false, errors.New("corkscrewdb: non-tombstone version missing quantized payload")
			}
		case *hnswIndex:
			if latest.Quantized != nil {
				idx.AddQuantized(id, *latest.Quantized, latest.Text, latest.Metadata, latest.LamportClock)
			} else {
				return false, errors.New("corkscrewdb: packed parent multivectors require flat index")
			}
		default:
			return false, errors.New("corkscrewdb: unknown index type")
		}
		if c.dim == 0 {
			c.dim = c.index.Dim()
			createdDim = true
			if c.autoMatryoshka && c.matryoshka == nil && c.dim > 0 {
				if spec, ok := DefaultMatryoshkaSpec(c.dim); ok {
					c.matryoshka = newMatryoshkaIndex(spec, c.seed, c.matryoshkaShort)
				}
			}
		}
	}
	// Maintain the sparse active set in lockstep with the dense index. The
	// stored version's Sparse pointer is deep-cloned at store time
	// (cloneVersion), so aliasing it here is safe.
	if !latest.Tombstone && latest.Sparse != nil {
		if c.sparseSet == nil {
			c.sparseSet = make(map[string]*SparseVector)
		}
		c.sparseSet[id] = latest.Sparse
		if c.sparseIdx != nil {
			c.sparseIdx.Upsert(id, latest.Sparse)
		}
	}
	if c.autoBM25 && c.bm25 != nil {
		if latest.Tombstone {
			c.bm25.Delete(id)
		} else {
			c.bm25.Upsert(id, latest.Text, latest.Metadata)
		}
	}
	if c.matryoshka != nil && latest.Tombstone {
		c.matryoshka.deleteRaw(id)
	}
	c.clock.Witness(version.LamportClock)
	if markDirty {
		c.dirty = true
		// Live write: drop any cached view at/above this clock (the live head and
		// any future-clock view). Historical views (clock < this) stay valid (D7).
		if c.viewCache != nil {
			c.viewCache.invalidateHead(version.LamportClock)
		}
	}
	return createdDim, nil
}

// getRaw reads a raw blob by hash from the collection's content-addressed raw
// store, returning rawstore.ErrNotFound / rawstore.ErrIntegrity verbatim so
// callers can classify the failure. Returns ErrRawStoreRequired if the
// collection has no raw store.
// snapshotForPull serializes the collection's live history into the wire
// snapshot response, carrying each version's WAL v5 codes (quantized + raw hash
// + sparse + children) — the same data persistSnapshot writes to disk. No raw
// vectors are inlined: the gainer fetches raw by hash via GetRaw.
func (c *Collection) snapshotForPull() RPCPullSnapshotResponse {
	c.mu.RLock()
	defer c.mu.RUnlock()
	resp := RPCPullSnapshotResponse{
		Collection:    c.name,
		BitWidth:      c.bitWidth,
		Seed:          c.seed,
		Dim:           c.dim,
		MaxLamport:    c.clock.Current(),
		RawStore:      c.rawStoreEnabled,
		SparseEnabled: c.sparseEnabled,
	}
	ids := make([]string, 0, len(c.history))
	for id := range c.history {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		versions := c.history[id]
		record := RPCSnapshotRecord{ID: id, Versions: make([]RPCSnapshotVersion, 0, len(versions))}
		for _, v := range versions {
			sv := RPCSnapshotVersion{
				Quantized:    toWALQuantized(v.Quantized),
				Dim:          v.dim,
				Sparse:       toWALSparse(v.Sparse),
				Children:     toWALChildren(v.Children),
				Text:         v.Text,
				Metadata:     cloneMetadata(v.Metadata),
				LamportClock: v.LamportClock,
				ActorID:      v.ActorID,
				WallClock:    v.WallClock,
				Tombstone:    v.Tombstone,
			}
			if len(v.RawHash) == 32 {
				sv.RawHash = append([]byte(nil), v.RawHash...)
			}
			record.Versions = append(record.Versions, sv)
		}
		resp.Records = append(resp.Records, record)
	}
	return resp
}

func (c *Collection) getRaw(hash []byte) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	if !c.rawStoreEnabled || c.rawStore == nil {
		return nil, ErrRawStoreRequired
	}
	return c.rawStore.Get(hash)
}

// putRaw stores a raw blob in the collection's raw store (idempotent dedup).
func (c *Collection) putRaw(raw []byte) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	if !c.rawStoreEnabled || c.rawStore == nil {
		return nil, ErrRawStoreRequired
	}
	return c.rawStore.Put(raw)
}

// pinQuantizerSeed assigns the collection's quantizer seed from a replicated
// snapshot. Seeds produced by generateSeed() span the full int64 range
// (frequently negative), which the public WithQuantizerSeed option rejects, so
// replication pins the seed directly here. Safe only before any version is
// loaded into history (the seed governs code interpretation + index build).
func (c *Collection) pinQuantizerSeed(seed int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seed = seed
}

func (c *Collection) loadVersion(id string, version Version) error {
	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()
	createdDim, err := c.applyVersionLocked(id, version, false)
	if err != nil {
		return err
	}
	if c.matryoshka != nil && !version.Tombstone {
		c.matryoshka.invalidateCodes(id)
		c.matryoshka.markDirty()
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

// loadImportedVersion applies a rebalance-imported version DURABLY: it appends
// the (already-quantized) codes to the gainer's WAL and marks the collection
// dirty BEFORE building the in-memory index. This is the rebalance handoff
// counterpart to loadVersion (the in-memory-only, markDirty=false path used by
// WAL replay and the replication follower, which re-pulls from the primary on
// restart). A rebalance gainer becomes the authoritative owner once the 2PC
// COMMITs and the source PRUNES its copy, so the imported rows MUST be
// recoverable from the gainer's own WAL+snapshot without the source — otherwise
// a crash (or even a clean Close with no later write) silently loses them while
// the manifest still claims ownership.
//
// No re-quantization happens: the codes/sparse/children transmitted by the
// source are written to the WAL verbatim (the same payload the normal write path
// emits, minus the float32 quantize step).
func (c *Collection) loadImportedVersion(id string, version Version) error {
	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()

	if err := c.validateVersionLocked(version); err != nil {
		return err
	}

	// Idempotent re-import: a re-sent snapshot/entry for an already-applied
	// (LamportClock, ActorID) must not double-append to the WAL. applyVersionLocked
	// dedups on the same key, so probe history first and skip the WAL append when
	// the version is already present.
	if c.importedVersionPresentLocked(id, version) {
		return nil
	}

	kind := walpkg.EntryPut
	if version.Tombstone {
		kind = walpkg.EntryTombstone
	}
	entry := walpkg.Entry{
		Kind:         kind,
		CollectionID: c.name,
		VectorID:     id,
		Quantized:    toWALQuantized(version.Quantized),
		Dim:          version.dim,
		RawHash:      append([]byte(nil), version.RawHash...),
		Sparse:       toWALSparse(version.Sparse),
		Children:     toWALChildren(version.Children),
		Text:         version.Text,
		Metadata:     cloneMetadata(version.Metadata),
		LamportClock: version.LamportClock,
		ActorID:      version.ActorID,
		WallClock:    version.WallClock,
	}
	if c.wal != nil {
		if err := c.wal.Append(entry); err != nil {
			return err
		}
	}
	if c.db != nil && c.db.streamer != nil {
		c.db.streamer.Record(c.name, entry)
	}

	createdDim, err := c.applyVersionLocked(id, version, true)
	if err != nil {
		return err
	}
	if c.matryoshka != nil && !version.Tombstone {
		c.matryoshka.invalidateCodes(id)
		c.matryoshka.markDirty()
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

// importedVersionPresentLocked reports whether a version with the same
// (LamportClock, ActorID) as version is already in id's history (the same
// dedup key applyVersionLocked uses). Callers must hold c.mu.
func (c *Collection) importedVersionPresentLocked(id string, version Version) bool {
	versions := c.history[id]
	pos := sort.Search(len(versions), func(i int) bool {
		if versions[i].LamportClock != version.LamportClock {
			return versions[i].LamportClock >= version.LamportClock
		}
		return versions[i].ActorID >= version.ActorID
	})
	return pos < len(versions) &&
		versions[pos].LamportClock == version.LamportClock &&
		versions[pos].ActorID == version.ActorID
}

func (c *Collection) sync() error {
	if c.wal == nil {
		return nil
	}
	return c.wal.Sync()
}

func (c *Collection) close() error {
	var errs []error
	// Snapshot the fields close() inspects under the lock. Reading c.dirty
	// unlocked races with the markDirty write in applyVersionLocked and could read
	// a stale c.dirty==false, skipping persistSnapshot and silently dropping a
	// just-written version. persistSnapshot/writeCachesBestEffort do their own
	// c.mu dance, so the snapshot is read under a short-lived lock that is released
	// before those calls (callers are expected to have quiesced writers first).
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	dirty := c.dirty
	readOnly := c.readOnly
	wal := c.wal
	rawStore := c.rawStore
	c.mu.Unlock()

	if dirty && !readOnly {
		if err := c.persistSnapshot(); err != nil {
			errs = append(errs, err)
		} else {
			// Caches are pure optimizations over the now-durable snapshot. Written
			// best-effort (failures swallowed, never fail close). A clean (non-dirty)
			// close writes nothing and relies on the prior close's cache (D6).
			c.writeCachesBestEffort()
		}
	}
	if wal != nil {
		if err := wal.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if rawStore != nil {
		if err := rawStore.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	c.autoGPUMu.Lock()
	ag := c.autoGPU
	c.autoGPU = nil
	c.autoGPUMu.Unlock()
	if ag != nil {
		if err := ag.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// writeCachesBestEffort persists the live search index as the .tqi/graph.hnsw
// caches, stamped with the snapshot's MaxLamport. graph.hnsw is written FIRST and
// .tqi (the lamport authority) SECOND, so a graph.hnsw without a fresh sibling
// .tqi is treated as stale on load (option (i): graph.hnsw carries no lamport).
// All failures are swallowed — the snapshot+WAL remain authoritative.
func (c *Collection) writeCachesBestEffort() {
	c.mu.RLock()
	maxLamport := c.clock.Current()
	idx := c.flatIndexForCacheLocked()
	idxType := c.indexType
	var hw *hnswIndex
	if h, ok := c.index.(*hnswIndex); ok {
		hw = h
	}
	rawStore := c.rawStoreEnabled
	sparse := c.sparseEnabled
	mat := c.matryoshka
	c.mu.RUnlock()
	if idx == nil {
		return
	}
	hnswPath := c.db.collectionHNSWPath(c.name)
	indexPath := c.db.collectionIndexPath(c.name)
	// graph.hnsw FIRST, then .tqi — option (i) ordering.
	if idxType == IndexHNSW && hw != nil {
		_ = saveHNSWFile(hnswPath, hw) // best-effort; swallowed
	}
	// quantized.tqi is only needed as the lamport authority for HNSW graph caches
	// (graph.hnsw is option-(i) stale without a sibling .tqi). A flat collection
	// rebuilds its index from the snapshot+WAL, so skip the unused write.
	if idxType == IndexHNSW {
		_ = saveIndexFile(indexPath, idx, maxLamport, rawStore, sparse) // best-effort
	}
	if mat != nil {
		_ = saveMatryoshkaFile(c.db.collectionMatryoshkaPath(c.name), mat, maxLamport) // best-effort
	}
}

// flatIndexForCacheLocked returns the flat *index underlying the live search
// structure (the flat index itself, or the HNSW graph's wrapped flat). Caller
// holds c.mu.
func (c *Collection) flatIndexForCacheLocked() *index {
	switch idx := c.index.(type) {
	case *index:
		return idx
	case *hnswIndex:
		return idx.flat
	default:
		return nil
	}
}

func (c *Collection) persistSnapshot() error {
	c.mu.RLock()
	if len(c.history) == 0 {
		c.mu.RUnlock()
		// An emptied-but-dirty collection (every key removed, e.g. an aborted
		// rebalance gainer pruning the rows it pulled, or a loser pruning a handed
		// off range) has nothing to snapshot, but its WAL still holds the now-removed
		// PUTs. Reset the WAL so a reopen does not RESURRECT them by replaying those
		// orphaned entries. Without this the removal is durable in memory but lost on
		// disk — the inverse of the import-durability hole.
		return c.resetEmptiedWAL()
	}
	maxLamport := c.clock.Current()
	data := snap.Data{
		Collection:    c.name,
		BitWidth:      c.bitWidth,
		Seed:          c.seed,
		Dim:           c.dim,
		RawStore:      c.rawStoreEnabled,
		SparseEnabled: c.sparseEnabled,
		MaxLamport:    maxLamport,
		CreatedAt:     time.Now().UTC(),
		Records:       make([]snap.Record, 0, len(c.history)),
	}
	ids := make([]string, 0, len(c.history))
	for id := range c.history {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		record := snap.Record{ID: id, Versions: make([]snap.Version, 0, len(c.history[id]))}
		for _, version := range c.history[id] {
			// Version payloads are immutable once stored, and the snapshot is
			// encoded before c.mu is released-and-reacquired, so the Metadata
			// map and sparse/quantized payloads are shared rather than cloned.
			snapVersion := snap.Version{
				Quantized:    toSnapshotQuantized(version.Quantized),
				Sparse:       toSnapshotSparse(version.Sparse),
				Children:     toSnapshotChildren(version.Children),
				Text:         version.Text,
				Metadata:     version.Metadata,
				LamportClock: version.LamportClock,
				ActorID:      version.ActorID,
				WallClock:    version.WallClock,
				Tombstone:    version.Tombstone,
			}
			if c.rawStoreEnabled && len(version.RawHash) == 32 {
				// RawHash is immutable once stored (see comment above); share it.
				snapVersion.RawHash = version.RawHash
			}
			record.Versions = append(record.Versions, snapVersion)
		}
		data.Records = append(data.Records, record)
	}
	c.mu.RUnlock()

	path := filepath.Join(c.db.collectionDir(c.name), fmt.Sprintf("snapshot-%020d.csdb", maxLamport))
	if err := writeSnapshotFile(path, data); err != nil {
		return err
	}

	c.mu.Lock()
	if c.clock.Current() != maxLamport {
		// A concurrent write landed after the snapshot was taken; keep the WAL.
		c.mu.Unlock()
		return c.db.pruneSnapshots(c.name, path)
	}
	// The snapshot is the durable full-state copy after pruning. Keep writers
	// blocked between this clock check and the WAL reset + raw-store GC.
	if err := c.pruneWALLocked(); err != nil {
		c.mu.Unlock()
		return err
	}
	if c.rawStoreEnabled && c.rawStore != nil {
		// reachable = union(history RawHashes, post-snapshot-WAL RawHashes).
		// Phase 1: single-writer under c.mu, MaxLamport == c.clock.Current(), so the
		// post-snapshot-WAL term is empty and reachable == the history RawHash set.
		// (Distribution phase, which adds concurrent/streamed writes, must restore the
		// second term of the union here.)
		reachable := c.reachableRawHashSetLocked()
		if err := c.rawStore.GCSet(reachable); err != nil {
			c.mu.Unlock()
			return err
		}
	}
	c.dirty = false
	c.mu.Unlock()
	return c.db.pruneSnapshots(c.name, path)
}

// reachableRawHashSetLocked returns the fixed-size blake3 keys referenced by the
// current in-memory history, for rawstore.GCSet. Caller must hold c.mu.
func (c *Collection) reachableRawHashSetLocked() map[[32]byte]struct{} {
	reachable := make(map[[32]byte]struct{})
	for _, versions := range c.history {
		for _, version := range versions {
			if len(version.RawHash) == 32 {
				var k [32]byte
				copy(k[:], version.RawHash)
				reachable[k] = struct{}{}
			}
		}
	}
	return reachable
}

// resetEmptiedWAL discards the WAL and any snapshot file for a collection whose
// history is now empty but dirty (all keys removed). It re-checks emptiness under
// the write lock so a concurrent write that landed between the read-locked check
// in persistSnapshot and here is not silently dropped — in that case it leaves
// the WAL intact and the collection dirty for a later snapshot.
func (c *Collection) resetEmptiedWAL() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.history) != 0 {
		// A write raced in; the WAL/history are authoritative — keep them.
		return nil
	}
	if err := c.pruneWALLocked(); err != nil {
		return err
	}
	c.dirty = false
	// Remove every snapshot file: there is no live state to anchor one, and a
	// stale snapshot would re-seed the removed keys on reopen.
	return c.db.pruneSnapshots(c.name, "")
}

func (c *Collection) pruneWALLocked() error {
	if c.wal == nil {
		return nil
	}
	return c.wal.PruneAndReset()
}

// parallelFor runs fn(i) for i in [0,n), splitting the index range across
// GOMAXPROCS workers when n is large enough to amortize goroutine startup.
func parallelFor(n int, fn func(i int)) {
	workers := runtime.GOMAXPROCS(0)
	if n < 8 || workers <= 1 {
		for i := 0; i < n; i++ {
			fn(i)
		}
		return
	}
	if workers > n {
		workers = n
	}
	chunk := (n + workers - 1) / workers
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		lo := w * chunk
		if lo >= n {
			break
		}
		hi := lo + chunk
		if hi > n {
			hi = n
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				fn(i)
			}
		}(lo, hi)
	}
	wg.Wait()
}

// vectorScanOpts controls per-scan behaviour of searchVectorLocalOpts.
type vectorScanOpts struct {
	cloneMeta bool
}

// searchVectorLocalOpts is searchVectorLocal with explicit scan options.
func (c *Collection) searchVectorLocalOpts(query []float32, k int, filters []FilterOption, opts vectorScanOpts) ([]SearchResult, error) {
	return c.searchVectorLocalCore(query, k, filters, opts.cloneMeta)
}

// importedItem is one version to load during batched rebalance/replication import.
type importedItem struct {
	id string
	v  Version
}

// loadImportedVersions applies a batch of imported versions durably under a
// single c.mu acquisition with one WAL group commit (wal.AppendBatch). Each item
// is validated and deduplicated against history before the batch is written, so
// already-present versions are skipped exactly as loadImportedVersion would.
// The first validation error aborts the batch before anything is written.
func (c *Collection) loadImportedVersions(items []importedItem) error {
	if len(items) == 0 {
		return nil
	}
	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()

	// Phase 1: validate and dedup. Items that duplicate an existing version, or
	// an earlier item in this same batch, are skipped (no WAL, no apply).
	pending := make([]importedItem, 0, len(items))
	batchDim := c.dim
	for _, it := range items {
		if !it.v.Tombstone && it.v.dim != 0 {
			if batchDim == 0 {
				batchDim = it.v.dim
			} else if it.v.dim != batchDim {
				return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", it.v.dim, batchDim)
			}
		}
		if err := c.validateVersionForDimLocked(it.v, batchDim); err != nil {
			return err
		}
	}
	seen := make(map[string]map[[2]string]struct{})
	for _, it := range items {
		if c.importedVersionPresentLocked(it.id, it.v) {
			continue
		}
		key := [2]string{strconv.FormatUint(it.v.LamportClock, 10), it.v.ActorID}
		ids := seen[it.id]
		if ids == nil {
			ids = make(map[[2]string]struct{})
			seen[it.id] = ids
		}
		if _, dup := ids[key]; dup {
			continue
		}
		ids[key] = struct{}{}
		pending = append(pending, it)
	}
	if len(pending) == 0 {
		return nil
	}

	// Phase 2: one WAL group commit for every new entry, then stream.
	walEntries := make([]walpkg.Entry, 0, len(pending))
	for _, it := range pending {
		kind := walpkg.EntryPut
		if it.v.Tombstone {
			kind = walpkg.EntryTombstone
		}
		walEntries = append(walEntries, walpkg.Entry{
			Kind:         kind,
			CollectionID: c.name,
			VectorID:     it.id,
			Quantized:    toWALQuantized(it.v.Quantized),
			Dim:          it.v.dim,
			RawHash:      append([]byte(nil), it.v.RawHash...),
			Sparse:       toWALSparse(it.v.Sparse),
			Children:     toWALChildren(it.v.Children),
			Text:         it.v.Text,
			Metadata:     cloneMetadata(it.v.Metadata),
			LamportClock: it.v.LamportClock,
			ActorID:      it.v.ActorID,
			WallClock:    it.v.WallClock,
		})
	}
	if c.wal != nil {
		if err := c.wal.AppendBatch(walEntries); err != nil {
			return err
		}
	}
	if c.db != nil && c.db.streamer != nil {
		c.db.streamer.RecordBatch(c.name, toReplicaEntries(walEntries))
	}

	// Phase 3: apply in memory and invalidate matryoshka caches.
	createdDim := false
	for _, it := range pending {
		created, err := c.applyVersionLocked(it.id, it.v, true)
		if err != nil {
			return err
		}
		createdDim = createdDim || created
		if c.matryoshka != nil && !it.v.Tombstone {
			c.matryoshka.invalidateCodes(it.id)
			c.matryoshka.markDirty()
		}
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

// loadSnapshotVersions applies a batch of snapshot versions in memory only,
// under a single c.mu acquisition.
func (c *Collection) loadSnapshotVersions(items []importedItem) error {
	if len(items) == 0 {
		return nil
	}
	c.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()
	batchDim := c.dim
	for _, it := range items {
		if !it.v.Tombstone && it.v.dim != 0 {
			if batchDim == 0 {
				batchDim = it.v.dim
			} else if it.v.dim != batchDim {
				return fmt.Errorf("corkscrewdb: vector dimension %d does not match collection dimension %d", it.v.dim, batchDim)
			}
		}
		if err := c.validateVersionForDimLocked(it.v, batchDim); err != nil {
			return err
		}
	}
	if len(c.history) == 0 {
		c.history = make(map[string][]Version, len(items))
	}
	createdDim := false
	for _, it := range items {
		created, err := c.applyVersionLocked(it.id, it.v, false)
		if err != nil {
			return err
		}
		createdDim = createdDim || created
		if c.matryoshka != nil && !it.v.Tombstone {
			c.matryoshka.invalidateCodes(it.id)
			c.matryoshka.markDirty()
		}
	}
	if createdDim {
		meta := c.snapshotMetaLocked()
		locked = false
		c.mu.Unlock()
		return c.db.persistCollectionMeta(c.name, meta)
	}
	return nil
}

// Checkpoint durably persists a snapshot and resets the WAL for this collection.
func (c *Collection) Checkpoint() error {
	if c.readOnly {
		return ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return err
	}
	return c.persistSnapshot()
}

// Get returns the latest non-tombstone version of id. ok is false when the id
// is absent or deleted.
func (c *Collection) Get(id string) (*Version, bool, error) {
	if err := c.usable(); err != nil {
		return nil, false, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	versions := c.history[id]
	if len(versions) == 0 {
		return nil, false, nil
	}
	latest := versions[len(versions)-1]
	if latest.Tombstone {
		return nil, false, nil
	}
	v := cloneVersion(latest)
	return &v, true, nil
}

// GetBatch returns the latest live versions for ids, skipping absent or deleted
// ids. The result preserves input order.
func (c *Collection) GetBatch(ids []string) ([]Version, error) {
	if err := c.usable(); err != nil {
		return nil, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Version, 0, len(ids))
	for _, id := range ids {
		versions := c.history[id]
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			continue
		}
		out = append(out, cloneVersion(latest))
	}
	return out, nil
}

// Count returns the number of live entries whose latest version matches all
// filters (no filters counts every live entry).
func (c *Collection) Count(filters ...FilterOption) (int, error) {
	if err := c.usable(); err != nil {
		return 0, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	n := 0
	for _, versions := range c.history {
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			continue
		}
		if len(filters) > 0 && !matchesFilters(latest.Metadata, filters) {
			continue
		}
		n++
	}
	return n, nil
}

// SearchVectorBatch runs SearchVector for each query vector.
func (c *Collection) SearchVectorBatch(queries [][]float32, k int, filters ...FilterOption) ([][]SearchResult, error) {
	out := make([][]SearchResult, len(queries))
	for i, q := range queries {
		res, err := c.SearchVector(q, k, filters...)
		if err != nil {
			return nil, err
		}
		out[i] = res
	}
	return out, nil
}

// SearchBatch runs Search for each query string.
func (c *Collection) SearchBatch(queries []string, k int, filters ...FilterOption) ([][]SearchResult, error) {
	out := make([][]SearchResult, len(queries))
	for i, q := range queries {
		res, err := c.Search(q, k, filters...)
		if err != nil {
			return nil, err
		}
		out[i] = res
	}
	return out, nil
}

// DeleteBatch tombstones every id in one WAL commit.
func (c *Collection) DeleteBatch(ids []string) error {
	if c.readOnly {
		return ErrReadOnly
	}
	if len(ids) == 0 {
		return nil
	}
	return c.deleteBatch(ids)
}

// DeleteByFilter tombstones every live entry whose latest metadata matches all
// filters and returns the number removed.
func (c *Collection) DeleteByFilter(filters ...FilterOption) (int, error) {
	if c.readOnly {
		return 0, ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0)
	for id, versions := range c.history {
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Tombstone {
			continue
		}
		if len(filters) > 0 && !matchesFilters(latest.Metadata, filters) {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) == 0 {
		return 0, nil
	}
	walEntries := make([]walpkg.Entry, 0, len(ids))
	versions := make([]Version, 0, len(ids))
	for _, id := range ids {
		if c.db != nil && c.db.isFrozenKey(c.name, id) {
			return 0, ErrRebalanceInProgress
		}
		latest := c.history[id][len(c.history[id])-1]
		version := Version{
			Text:         latest.Text,
			Metadata:     cloneMetadata(latest.Metadata),
			LamportClock: c.clock.Now(),
			ActorID:      c.clock.ActorID(),
			WallClock:    time.Now().UTC(),
			Tombstone:    true,
		}
		versions = append(versions, version)
		walEntries = append(walEntries, walpkg.Entry{
			Kind:         walpkg.EntryTombstone,
			CollectionID: c.name,
			VectorID:     id,
			Text:         version.Text,
			Metadata:     cloneMetadata(version.Metadata),
			LamportClock: version.LamportClock,
			ActorID:      version.ActorID,
			WallClock:    version.WallClock,
		})
	}
	if c.wal != nil {
		if err := c.wal.AppendBatch(walEntries); err != nil {
			return 0, err
		}
	}
	if c.db != nil && c.db.streamer != nil {
		c.db.streamer.RecordBatch(c.name, toReplicaEntries(walEntries))
	}
	for i, id := range ids {
		if _, err := c.applyVersionLocked(id, versions[i], true); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}

// SearchOptions controls SearchVectorWithOptions / SearchWithOptions.
type SearchOptions struct {
	Filters      []FilterOption
	Offset       int
	HasMinScore  bool
	MinScore     float32
	OmitText     bool
	OmitMetadata bool
}

func applySearchOptions(res []SearchResult, opts SearchOptions) []SearchResult {
	out := make([]SearchResult, 0, len(res))
	for _, r := range res {
		if opts.HasMinScore && r.Score < opts.MinScore {
			continue
		}
		if opts.OmitText {
			r.Text = ""
		}
		if opts.OmitMetadata {
			r.Metadata = nil
		}
		out = append(out, r)
	}
	if opts.Offset > 0 {
		if opts.Offset >= len(out) {
			return nil
		}
		out = out[opts.Offset:]
	}
	return out
}

// SearchWithOptions runs Search with offset, score threshold, and projection options.
// k is applied before offset, so the window returned is results[Offset:k].
func (c *Collection) SearchWithOptions(query string, k int, opts SearchOptions) ([]SearchResult, error) {
	res, err := c.Search(query, k+opts.Offset, opts.Filters...)
	if err != nil {
		return nil, err
	}
	return applySearchOptions(res, opts), nil
}

// SearchVectorWithOptions runs SearchVector with offset, score threshold, and projection options.
func (c *Collection) SearchVectorWithOptions(query []float32, k int, opts SearchOptions) ([]SearchResult, error) {
	res, err := c.SearchVector(query, k+opts.Offset, opts.Filters...)
	if err != nil {
		return nil, err
	}
	return applySearchOptions(res, opts), nil
}

// CompactHistory drops superseded versions per id, keeping the newest
// keepPerID versions (minimum 1) and any versions newer than sinceClock. It
// returns the number of versions removed. Persisting the result is left to the
// next checkpoint.
func (c *Collection) CompactHistory(keepPerID int, sinceClock uint64) (int, error) {
	if c.readOnly {
		return 0, ErrReadOnly
	}
	if err := c.usable(); err != nil {
		return 0, err
	}
	if keepPerID < 1 {
		keepPerID = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := 0
	for id, versions := range c.history {
		if len(versions) <= keepPerID {
			continue
		}
		cut := len(versions) - keepPerID
		kept := make([]Version, 0, len(versions)-cut)
		for i, v := range versions {
			if i < cut && v.LamportClock <= sinceClock {
				removed++
				continue
			}
			kept = append(kept, v)
		}
		c.history[id] = kept
	}
	if removed > 0 {
		c.dirty = true
	}
	return removed, nil
}
