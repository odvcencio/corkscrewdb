package corkscrewdb

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"m31labs.dev/turboquant"
)

// Entry is the input payload for Put operations.
type Entry struct {
	Text     string
	Vector   []float32
	Metadata map[string]string
	Sparse   *SparseVector
}

// BatchEntry pairs an entry ID with its payload for Collection.PutBatch.
type BatchEntry struct {
	ID       string
	Text     string
	Vector   []float32
	Metadata map[string]string
	Sparse   *SparseVector
}

// Version is one immutable version in an entry's history.
type Version struct {
	Quantized    *turboquant.IPQuantized // ALWAYS present for non-tombstone dense versions
	RawHash      []byte                  // blake3-256 ref into the raw store; nil iff WithoutRawStore or tombstone
	Sparse       *SparseVector           // optional lexical/learned-sparse channel
	Children     []ChildVector           // multivector children (quantized; ordinal-compactible)
	Text         string
	Metadata     map[string]string
	LamportClock uint64
	ActorID      string
	WallClock    time.Time
	Tombstone    bool
	dim          int
}

// MultiVectorEntry is the input payload for a packed parent multivector write.
type MultiVectorEntry struct {
	Text     string
	Metadata map[string]string
	Children []MultiVectorChild
}

// MultiVectorChild is one compact child vector stored under a logical parent.
type MultiVectorChild struct {
	ID       string
	Vector   []float32
	Text     string
	Metadata map[string]string
}

// ChildVector is one immutable packed child in a parent version (quantized-only).
type ChildVector struct {
	ID        string
	Quantized *turboquant.IPQuantized
	Text      string
	Metadata  map[string]string
	dim       int
}

// SearchResult is one ranked similarity-search hit.
type SearchResult struct {
	ID       string
	Score    float32
	Text     string
	Metadata map[string]string
	Version  uint64
}

// ParentSearchResult is one parent result rolled up from the highest-scoring child.
type ParentSearchResult struct {
	ID            string
	Score         float32
	Text          string
	Metadata      map[string]string
	Version       uint64
	ChildID       string
	ChildScore    float32
	ChildText     string
	ChildMetadata map[string]string
}

func sortSearchResults(results []SearchResult) {
	sort.Slice(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return results[i].ID < results[j].ID
	})
}

type filterOp uint8

const (
	filterEq filterOp = iota
	filterNeq
	filterIn
	filterPrefix
	filterRange
	filterExists
	filterNotExists
	filterNotIn
	filterRangeFloat
	filterRangeInt
)

// FilterOption restricts search results by metadata predicate.
type FilterOption struct {
	op     filterOp
	key    string
	value  string
	maxVal string
	values []string
	hasMin bool
	hasMax bool
	// Numeric bounds for filterRangeFloat / filterRangeInt.
	fMin, fMax float64
	iMin, iMax int64
}

// Filter creates an exact equality metadata filter (meta[key] == value).
func Filter(key, value string) FilterOption {
	return FilterOption{op: filterEq, key: key, value: value}
}

// FilterNotEqual restricts search results to entries where meta[key] != value.
func FilterNotEqual(key, value string) FilterOption {
	return FilterOption{op: filterNeq, key: key, value: value}
}

// FilterIn restricts search results to entries where meta[key] is one of values.
func FilterIn(key string, values ...string) FilterOption {
	cp := make([]string, len(values))
	copy(cp, values)
	return FilterOption{op: filterIn, key: key, values: cp}
}

// FilterPrefix restricts search results to entries where meta[key] starts with prefix.
func FilterPrefix(key, prefix string) FilterOption {
	return FilterOption{op: filterPrefix, key: key, value: prefix}
}

// FilterRange restricts search results to entries where meta[key] falls within
// the inclusive lexicographic range [min, max]. An empty min or max leaves that
// bound open.
func FilterRange(key, min, max string) FilterOption {
	return FilterOption{
		op:     filterRange,
		key:    key,
		value:  min,
		maxVal: max,
		hasMin: min != "",
		hasMax: max != "",
	}
}

// FilterExists restricts results to entries where the metadata key is present.
func FilterExists(key string) FilterOption {
	return FilterOption{op: filterExists, key: key}
}

// FilterNotExists restricts results to entries where the metadata key is absent.
func FilterNotExists(key string) FilterOption {
	return FilterOption{op: filterNotExists, key: key}
}

// FilterNotIn restricts results to entries where meta[key] is absent or is not
// one of values.
func FilterNotIn(key string, values ...string) FilterOption {
	cp := make([]string, len(values))
	copy(cp, values)
	return FilterOption{op: filterNotIn, key: key, values: cp}
}

// FilterRangeFloat restricts results to entries where meta[key] parses as a
// float64 within the inclusive range [min, max].
func FilterRangeFloat(key string, min, max float64) FilterOption {
	return FilterOption{op: filterRangeFloat, key: key, fMin: min, fMax: max}
}

// FilterRangeInt restricts results to entries where meta[key] parses as an
// int64 within the inclusive range [min, max].
func FilterRangeInt(key string, min, max int64) FilterOption {
	return FilterOption{op: filterRangeInt, key: key, iMin: min, iMax: max}
}

func (f FilterOption) matches(meta map[string]string) bool {
	switch f.op {
	case filterExists:
		_, ok := meta[f.key]
		return ok
	case filterNotExists:
		_, ok := meta[f.key]
		return !ok
	case filterNotIn:
		v, ok := meta[f.key]
		if !ok {
			return true
		}
		for _, cand := range f.values {
			if v == cand {
				return false
			}
		}
		return true
	case filterRangeFloat:
		v, ok := meta[f.key]
		if !ok {
			return false
		}
		x, err := strconv.ParseFloat(v, 64)
		return err == nil && x >= f.fMin && x <= f.fMax
	case filterRangeInt:
		v, ok := meta[f.key]
		if !ok {
			return false
		}
		x, err := strconv.ParseInt(v, 10, 64)
		return err == nil && x >= f.iMin && x <= f.iMax
	case filterEq:
		if meta == nil {
			return false
		}
		return meta[f.key] == f.value
	case filterNeq:
		if meta == nil {
			return true
		}
		return meta[f.key] != f.value
	case filterIn:
		if meta == nil {
			return false
		}
		v, ok := meta[f.key]
		if !ok {
			return false
		}
		for _, cand := range f.values {
			if v == cand {
				return true
			}
		}
		return false
	case filterPrefix:
		if meta == nil {
			return false
		}
		v, ok := meta[f.key]
		return ok && strings.HasPrefix(v, f.value)
	case filterRange:
		if meta == nil {
			return false
		}
		v, ok := meta[f.key]
		if !ok {
			return false
		}
		if f.hasMin && v < f.value {
			return false
		}
		if f.hasMax && v > f.maxVal {
			return false
		}
		return true
	default:
		if meta == nil {
			return false
		}
		return meta[f.key] == f.value
	}
}

type putVectorConfig struct {
	text     string
	metadata map[string]string
}

// PutVectorOption configures PutVector calls.
type PutVectorOption interface {
	applyPutVector(*putVectorConfig)
}

type putVectorOptionFunc func(*putVectorConfig)

func (f putVectorOptionFunc) applyPutVector(cfg *putVectorConfig) {
	f(cfg)
}

// WithMetadata attaches metadata to PutVector.
func WithMetadata(meta map[string]string) PutVectorOption {
	return putVectorOptionFunc(func(cfg *putVectorConfig) {
		cfg.metadata = cloneMetadata(meta)
	})
}

// WithText stores source text alongside a PutVector write.
func WithText(text string) PutVectorOption {
	return putVectorOptionFunc(func(cfg *putVectorConfig) {
		cfg.text = text
	})
}

type parentSearchConfig struct {
	parentFilters  []FilterOption
	childFilters   []FilterOption
	childOverfetch int
}

// ParentSearchOption configures SearchParents and SearchParentsVector calls.
type ParentSearchOption interface {
	applyParentSearch(*parentSearchConfig)
}

type parentSearchOptionFunc func(*parentSearchConfig)

func (f parentSearchOptionFunc) applyParentSearch(cfg *parentSearchConfig) {
	f(cfg)
}

// WithParentFilters restricts parent results by exact parent metadata matches.
func WithParentFilters(filters ...FilterOption) ParentSearchOption {
	return parentSearchOptionFunc(func(cfg *parentSearchConfig) {
		cfg.parentFilters = append([]FilterOption(nil), filters...)
	})
}

// WithChildFilters restricts parent results by exact winning-child metadata matches.
func WithChildFilters(filters ...FilterOption) ParentSearchOption {
	return parentSearchOptionFunc(func(cfg *parentSearchConfig) {
		cfg.childFilters = append([]FilterOption(nil), filters...)
	})
}

// WithChildOverfetch reserves future approximate-index child overfetch control.
// Local flat v1 parent search is exact and rejects positive overfetch values.
func WithChildOverfetch(n int) ParentSearchOption {
	return parentSearchOptionFunc(func(cfg *parentSearchConfig) {
		cfg.childOverfetch = n
	})
}

// IndexType selects the vector index algorithm.
type IndexType int

const (
	// IndexFlat is a brute-force flat scan (default).
	IndexFlat IndexType = iota
	// IndexHNSW is a Hierarchical Navigable Small World graph index.
	IndexHNSW
)

// coldTierMode describes how raw vectors are stored (or not) for a collection.
type coldTierMode int

const (
	// coldRaw is the v0.3.x default: raw vectors are stored in the raw store (.rvs).
	coldRaw coldTierMode = iota
	// coldNone omits the raw store (WithoutRawStore). No raw vectors are available.
	coldNone
	// coldRecompute drops the raw store and re-derives raw floats from stored text
	// on demand (WithRecomputeRawFromText). Requires a deterministic provider.
	coldRecompute
)

type collectionConfig struct {
	bitWidth           int
	seed               int64
	indexType          IndexType
	indexTypeSet       bool // true iff WithIndexType was supplied (IndexFlat is the zero value)
	hnsw               HNSWParams
	hnswSet            bool // true iff WithHNSWParams was supplied
	rawStore           bool // default true; cleared by WithoutRawStore
	rawStoreSet        bool
	coldTier           coldTierMode
	coldTierSet        bool
	recomputeSet       bool // set by WithRecomputeRawFromText; survives later option application
	rerankDepth        int
	sparseEnabled      bool
	autoBM25           bool
	autoGPUScorer      bool
	autoMatryoshka     bool
	matryoshkaEnabled  bool
	matryoshkaSpec     turboquant.MatryoshkaSpec
	matryoshkaShortMul int
	scorer             Scorer // optional injected scorer; flat path uses defaultScorer when nil
}

// HNSWParams is the persisted HNSW configuration.
type HNSWParams struct {
	M              int // max connections per layer (default 16)
	EfConstruction int // build-time beam width (default 200)
	EfSearch       int // query-time beam width (default 50)
}

func defaultCollectionConfig(bitWidth int) collectionConfig {
	return collectionConfig{bitWidth: bitWidth, rawStore: true}
}

// CollectionOption configures Collection creation.
type CollectionOption interface {
	applyCollection(*collectionConfig)
}

type collectionOptionFunc func(*collectionConfig)

func (f collectionOptionFunc) applyCollection(cfg *collectionConfig) {
	f(cfg)
}

// WithBitWidth sets the collection quantization bit width.
func WithBitWidth(bits int) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.bitWidth = bits
	})
}

// WithQuantizerSeed sets the collection quantizer seed for reproducible indexes.
func WithQuantizerSeed(seed int64) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.seed = seed
	})
}

// WithIndexType selects the vector index algorithm.
func WithIndexType(t IndexType) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.indexType = t
		cfg.indexTypeSet = true
	})
}

// WithHNSWParams configures and persists HNSW-specific parameters.
func WithHNSWParams(p HNSWParams) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.hnsw = p
		cfg.hnswSet = true
	})
}

// WithoutRawStore opts out of the default content-addressed raw vector store.
func WithoutRawStore() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.rawStore = false
		cfg.rawStoreSet = true
		cfg.coldTier = coldNone
		cfg.coldTierSet = true
	})
}

// WithRecomputeRawFromText opts into cold-tier recompute mode: the raw vector
// store is dropped and raw floats are re-derived from Version.Text on demand
// for exact rerank. Requires a deterministic embedding provider. Mutually
// exclusive with WithoutRawStore. (Plan Task 2 / Resolution 4.)
func WithRecomputeRawFromText() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.rawStore = false
		// rawStoreSet is intentionally NOT set here (NIT N3): WithoutRawStore is the
		// unique setter of rawStoreSet, preserving Fix-2 silent-open reasoning.
		cfg.coldTier = coldRecompute
		cfg.coldTierSet = true
		cfg.recomputeSet = true // survives if WithoutRawStore is applied later
	})
}

// WithRerank sets the rerank depth for a collection. When rerankDepth > 1 and
// the collection is in coldRecompute or coldRaw (with raw store) mode, the
// search path overfetches k*rerankDepth candidates and re-scores them with
// exact float dot products before returning the top-k. Depth ≤ 1 is a no-op
// (codes-only scoring). (Resolution 2; read path wired in Task 4.)
func WithRerank(depth int) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.rerankDepth = depth
	})
}

// WithSparse enables the sparse channel for this collection.
func WithSparse() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) { cfg.sparseEnabled = true })
}

// WithAutoBM25 enables the per-collection native code-aware BM25F inverted index.
// When enabled, SearchMulti with Text automatically fuses dense + BM25F channels
// (without requiring manual SparseVector construction).
func WithAutoBM25() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) { cfg.autoBM25 = true })
}

// WithAutoGPUScorer enables automatic CUDA GPU scorer acceleration on flat
// collections when a CUDA-enabled build and GPU are available, transparently
// falling back to the parallel CPU scorer when unavailable.
func WithAutoGPUScorer() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) { cfg.autoGPUScorer = true })
}

// WithMatryoshkaPrefixFunnel enables turboquant's band-major MatryoshkaIPQuantizer
// two-stage prefix funnel (B0 FastScan shortlist -> B1..Bm exact expansion) on
// flat collections. shortlistFactor controls the Stage-1 overfetch multiplier
// (<= 0 defaults to 6, with a floor of 64 candidates).
func WithMatryoshkaPrefixFunnel(spec turboquant.MatryoshkaSpec, shortlistFactor int) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.matryoshkaEnabled = true
		cfg.matryoshkaSpec = spec
		cfg.matryoshkaShortMul = shortlistFactor
	})
}

// WithAutoMatryoshka enables the Matryoshka prefix funnel automatically using
// DefaultMatryoshkaSpec(dim) as soon as the collection's vector dimension is
// known (at create time or on first write). Collections whose dimension has no
// default spec safely continue using standard TurboQuant scoring.
func WithAutoMatryoshka(shortlistFactor ...int) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.autoMatryoshka = true
		if len(shortlistFactor) > 0 && shortlistFactor[0] > 0 {
			cfg.matryoshkaShortMul = shortlistFactor[0]
		}
	})
}

// WithEosOmniDefaults configures a collection for the Eos Omni embedder suite:
// 4-bit TurboQuant (matching Block-FWHT TQ4 QAT + SIMD FastScan), code-aware
// BM25F hybrid search, automatic Matryoshka prefix funnel, and 4x exact rerank.
func WithEosOmniDefaults() CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) {
		cfg.bitWidth = 4
		cfg.autoBM25 = true
		cfg.autoMatryoshka = true
		if cfg.matryoshkaShortMul <= 0 {
			cfg.matryoshkaShortMul = 6
		}
		if cfg.rerankDepth <= 1 {
			cfg.rerankDepth = 4
		}
	})
}

// ReQuantizeOption configures ReQuantize calls.
type ReQuantizeOption interface {
	applyReQuantize(*reQuantizeConfig)
}

type reQuantizeConfig struct {
	allowDrift bool
}

type reQuantizeOptionFunc func(*reQuantizeConfig)

func (f reQuantizeOptionFunc) applyReQuantize(cfg *reQuantizeConfig) {
	f(cfg)
}

// WithAllowReQuantizeDrift permits ReQuantize to proceed even when the
// per-version OLD-param drift-detect fires (the re-quantized code at the
// current (bitWidth,seed) does not byte-match the stored code). Without this
// option, any drift mismatch aborts with ErrEmbedderDriftDetected.
func WithAllowReQuantizeDrift() ReQuantizeOption {
	return reQuantizeOptionFunc(func(cfg *reQuantizeConfig) {
		cfg.allowDrift = true
	})
}

func collectReQuantizeOptions(opts []ReQuantizeOption) reQuantizeConfig {
	var cfg reQuantizeConfig
	for _, opt := range opts {
		if opt != nil {
			opt.applyReQuantize(&cfg)
		}
	}
	return cfg
}

// WithScorer injects a custom Scorer into the collection (frozen API seam).
// The injected scorer is active on the flat (non-HNSW) search path: it is
// called for unfiltered queries and bypassed in favour of the default scorer
// when filters are present (the CUDA kernel scores the whole corpus; per-row
// accept cannot be pushed down). The scorer is runtime-only and not persisted.
func WithScorer(s Scorer) CollectionOption {
	return collectionOptionFunc(func(cfg *collectionConfig) { cfg.scorer = s })
}

func cloneMetadata(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		out[k] = v
	}
	return out
}

func cloneVector(vec []float32) []float32 {
	if len(vec) == 0 {
		return nil
	}
	out := make([]float32, len(vec))
	copy(out, vec)
	return out
}

func cloneVersion(v Version) Version {
	var qv *turboquant.IPQuantized
	if v.Quantized != nil {
		cloned := cloneQuantized(*v.Quantized)
		qv = &cloned
	}
	return Version{
		Quantized:    qv,
		RawHash:      append([]byte(nil), v.RawHash...),
		Sparse:       cloneSparseVector(v.Sparse),
		Text:         v.Text,
		Metadata:     cloneMetadata(v.Metadata),
		Children:     cloneChildVectors(v.Children),
		LamportClock: v.LamportClock,
		ActorID:      v.ActorID,
		WallClock:    v.WallClock,
		Tombstone:    v.Tombstone,
		dim:          v.dim,
	}
}

func cloneChildVectors(children []ChildVector) []ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]ChildVector, len(children))
	for i, child := range children {
		var qv *turboquant.IPQuantized
		if child.Quantized != nil {
			cloned := cloneQuantized(*child.Quantized)
			qv = &cloned
		}
		out[i] = ChildVector{
			ID:        child.ID,
			Quantized: qv,
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
			dim:       child.dim,
		}
	}
	return out
}

func matchesFilters(meta map[string]string, filters []FilterOption) bool {
	for _, f := range filters {
		if !f.matches(meta) {
			return false
		}
	}
	return true
}

func collectPutVectorOptions(opts []PutVectorOption) putVectorConfig {
	var cfg putVectorConfig
	for _, opt := range opts {
		if opt != nil {
			opt.applyPutVector(&cfg)
		}
	}
	return cfg
}

func collectParentSearchOptions(opts []ParentSearchOption) parentSearchConfig {
	var cfg parentSearchConfig
	for _, opt := range opts {
		if opt != nil {
			opt.applyParentSearch(&cfg)
		}
	}
	return cfg
}
