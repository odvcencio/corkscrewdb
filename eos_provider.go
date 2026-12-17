package corkscrewdb

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"

	eosruntime "m31labs.dev/eos/runtime"
	mll "m31labs.dev/mll"
)

const importedBGECandidateProviderID = "corkscrewdb-imported-bge-eos-embed-v1-candidate"

var (
	mllTagXSTE = [4]byte{'X', 'S', 'T', 'E'}
	mllTagXPBT = [4]byte{'X', 'P', 'B', 'T'}
)

// EosEmbedderOption configures an Eos embedding provider.
type EosEmbedderOption func(*eosEmbedderConfig)

type eosEmbedderConfig struct {
	providerID         string
	outputDim          int
	maxLength          int
	batchSize          int
	hostOnly           bool
	decoderInstruction string
}

// WithOutputDim requests Matryoshka prefix truncation (and L2 re-normalization)
// to dim dimensions when opening an Eos embedder package.
func WithOutputDim(dim int) EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.outputDim = dim
	}
}

// WithEosProviderID overrides the derived provider ID exposed in CorkScrewDB
// manifests and RemoteInfo responses.
func WithEosProviderID(id string) EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.providerID = strings.TrimSpace(id)
	}
}

// WithEosMaxLength overrides the maximum sequence length for tokenized embedders.
func WithEosMaxLength(maxLen int) EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.maxLength = maxLen
	}
}

// WithEosBatchSize overrides the internal batch chunk size used by EncodeBatch.
func WithEosBatchSize(batchSize int) EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.batchSize = batchSize
	}
}

// WithEosHostOnly forces CPU host execution even when native GPU backends are available.
func WithEosHostOnly() EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.hostOnly = true
	}
}

// WithEosDecoderQueryInstruction sets the retrieval instruction for
// OpenEosDecoderEmbedderProvider. Empty uses Eos's model default.
func WithEosDecoderQueryInstruction(instruction string) EosEmbedderOption {
	return func(cfg *eosEmbedderConfig) {
		cfg.decoderInstruction = strings.TrimSpace(instruction)
	}
}

func collectEosEmbedderOptions(opts []EosEmbedderOption) eosEmbedderConfig {
	var cfg eosEmbedderConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// OpenEosEmbedderProvider opens any unified Eos embedder package (single-file
// XSTE static embedders, XPBT pretrained BERT packages, or legacy sealed
// embedding packages) via eosruntime.OpenEmbedder.
//
// It derives a safe, distinct ProviderID (never colliding with legacy
// corkscrewdb-default-embedder DBs), exposes an EmbeddingSpaceID-derived
// BackendFingerprint(), supports Matryoshka WithOutputDim(dim), and reports
// Deterministic() == true.
func OpenEosEmbedderProvider(artifactPath string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	if strings.TrimSpace(artifactPath) == "" {
		return nil, fmt.Errorf("corkscrewdb: Eos artifact path is required")
	}
	cfg := collectEosEmbedderOptions(opts)
	if cfg.decoderInstruction != "" {
		return nil, fmt.Errorf("corkscrewdb: decoder query instructions require OpenEosDecoderEmbedderProvider")
	}
	eosOpts := make([]eosruntime.OpenEmbedderOption, 0, 4)
	if cfg.outputDim > 0 {
		eosOpts = append(eosOpts, eosruntime.WithOutputDim(cfg.outputDim))
	} else if cfg.outputDim < 0 {
		return nil, fmt.Errorf("corkscrewdb: output dim must be >= 0, got %d", cfg.outputDim)
	}
	if cfg.maxLength > 0 {
		eosOpts = append(eosOpts, eosruntime.WithMaxLength(cfg.maxLength))
	}
	isXPBT := isXPBTEmbedderMLL(artifactPath)
	batchSize := cfg.batchSize
	if batchSize > 0 {
		eosOpts = append(eosOpts, eosruntime.WithBatchSize(batchSize))
	} else if isXPBT {
		// XPBT BERT micro-batching pads ragged sequences together, which can
		// introduce 1-ULP float32 drift between EncodeBatch([t]) and ragged
		// batches and trip recompute's byteEqualQuantized drift-check. Default
		// to micro-batch size 1 for bit-exact determinism unless the caller
		// explicitly opts into larger batches via WithEosBatchSize.
		batchSize = 1
		eosOpts = append(eosOpts, eosruntime.WithBatchSize(1))
	}
	if cfg.hostOnly {
		eosOpts = append(eosOpts, eosruntime.WithHostOnly())
	} else {
		// Wire registered native backends (CUDA/Metal) when available via Eos runtime.
		// OpenEmbedder falls back cleanly to host execution when no GPU is present.
	}
	emb, err := eosruntime.OpenEmbedder(context.Background(), artifactPath, eosOpts...)
	if err != nil {
		return nil, err
	}
	identity := emb.Identity()
	dim := emb.Dim()
	if dim <= 0 {
		_ = emb.Close()
		return nil, fmt.Errorf("corkscrewdb: Eos embedder %q returned invalid dimension %d", artifactPath, dim)
	}

	providerID := cfg.providerID
	if providerID == "" {
		providerID = deriveOpenEmbedderProviderID(artifactPath, identity)
	}

	activeBackend := "cpu"
	if rp, ok := emb.(eosruntime.EmbedderRuntimeInfoProvider); ok {
		if info := rp.RuntimeInfo(); strings.TrimSpace(info.ActiveBackend) != "" {
			activeBackend = strings.TrimSpace(info.ActiveBackend)
		}
	}

	asymmetric := identity.QueryPrefix != "" || identity.DocumentPrefix != ""
	queryRole := eosruntime.EmbeddingRoleRaw
	docRole := eosruntime.EmbeddingRoleRaw
	if asymmetric {
		queryRole = eosruntime.EmbeddingRoleQuery
		docRole = eosruntime.EmbeddingRoleDocument
	}

	return &eosOpenEmbedderProvider{
		id:          providerID,
		dim:         dim,
		embedder:    emb,
		identity:    identity,
		fingerprint: "eos-open-embedder:" + activeBackend + ":" + identity.EmbeddingSpaceID,
		queryRole:   queryRole,
		docRole:     docRole,
		isXPBT:      isXPBT,
		batchSize:   batchSize,
	}, nil
}

// OpenEosDecoderEmbedderProvider opens a sealed Eos decoder .mll package.
// It supports WithOutputDim, WithEosProviderID and WithEosDecoderQueryInstruction.
// Eos selects the backend, sequence length and serial batching.
func OpenEosDecoderEmbedderProvider(path string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("corkscrewdb: Eos decoder artifact path is required")
	}
	cfg := collectEosEmbedderOptions(opts)
	if cfg.hostOnly || cfg.maxLength != 0 || (cfg.batchSize != 0 && cfg.batchSize != 1) {
		return nil, fmt.Errorf("corkscrewdb: Eos decoder embedders use automatic backend selection, the model's maximum length and serial batches")
	}
	if cfg.outputDim < 0 {
		return nil, fmt.Errorf("corkscrewdb: output dim must be >= 0, got %d", cfg.outputDim)
	}
	emb, err := eosruntime.OpenDecoderEmbedder(path, cfg.decoderInstruction)
	if err != nil {
		return nil, fmt.Errorf("corkscrewdb: open Eos decoder embedder: %w", err)
	}
	provider, err := newEosDecoderEmbedderProvider(path, emb, cfg)
	if err != nil {
		_ = emb.Close()
		return nil, err
	}
	return provider, nil
}

// NewEosDecoderEmbedderProvider takes ownership of an Eos decoder embedder
// on success. It supports WithOutputDim and WithEosProviderID. Use a distinct
// provider ID for in-memory models that lack a package identity.
func NewEosDecoderEmbedderProvider(emb *eosruntime.DecoderEmbedder, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	cfg := collectEosEmbedderOptions(opts)
	if cfg.decoderInstruction != "" || cfg.hostOnly || cfg.maxLength != 0 || (cfg.batchSize != 0 && cfg.batchSize != 1) {
		return nil, fmt.Errorf("corkscrewdb: wrapped Eos decoder embedders use their existing execution and query settings")
	}
	return newEosDecoderEmbedderProvider("", emb, cfg)
}

func newEosDecoderEmbedderProvider(path string, emb *eosruntime.DecoderEmbedder, cfg eosEmbedderConfig) (EmbeddingProvider, error) {
	if emb == nil || emb.Dim() <= 0 {
		return nil, fmt.Errorf("corkscrewdb: a valid Eos decoder embedder is required")
	}
	identity := emb.Identity()
	if cfg.outputDim < 0 || cfg.outputDim > identity.Dim {
		return nil, fmt.Errorf("corkscrewdb: decoder output dim %d outside [0, %d]", cfg.outputDim, identity.Dim)
	}
	if cfg.outputDim > 0 && cfg.outputDim != identity.Dim {
		identity.Dim = cfg.outputDim
		if identity.EmbeddingSpaceID != "" {
			identity.EmbeddingSpaceID += ":d" + strconv.Itoa(identity.Dim)
		}
	}
	id := cfg.providerID
	if id == "" {
		id = deriveOpenEmbedderProviderID(path, identity)
		if identity.EmbeddingSpaceID != "" {
			id += ":" + identity.EmbeddingSpaceID
		}
	}
	fingerprint := ""
	if identity.EmbeddingSpaceID != "" {
		fingerprint = "eos-decoder:" + identity.EmbeddingSpaceID
	}
	return &eosOpenEmbedderProvider{
		id:          id,
		dim:         identity.Dim,
		embedder:    &eosDecoderEmbedderAdapter{DecoderEmbedder: emb, identity: identity},
		identity:    identity,
		fingerprint: fingerprint,
		queryRole:   eosruntime.EmbeddingRoleQuery,
		docRole:     eosruntime.EmbeddingRoleDocument,
	}, nil
}

type eosDecoderEmbedderAdapter struct {
	*eosruntime.DecoderEmbedder
	identity eosruntime.EmbedderIdentity
}

func (e *eosDecoderEmbedderAdapter) Dim() int                              { return e.identity.Dim }
func (e *eosDecoderEmbedderAdapter) Identity() eosruntime.EmbedderIdentity { return e.identity }

func (e *eosDecoderEmbedderAdapter) Embed(ctx context.Context, role, text string) ([]float32, error) {
	return e.EmbedWithDim(ctx, role, text, e.Dim())
}

func (e *eosDecoderEmbedderAdapter) EmbedBatch(ctx context.Context, role string, texts []string) ([][]float32, error) {
	if e.Dim() == e.DecoderEmbedder.Dim() {
		return e.DecoderEmbedder.EmbedBatch(ctx, role, texts)
	}
	rows := make([][]float32, len(texts))
	for i, text := range texts {
		vec, err := e.Embed(ctx, role, text)
		if err != nil {
			return nil, fmt.Errorf("embed text %d: %w", i, err)
		}
		rows[i] = vec
	}
	return rows, nil
}

func openEosCatalogProvider(alias, modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	resolved, err := eosruntime.ResolveModelPath(alias, modelsDir)
	if err != nil {
		return nil, err
	}
	return OpenEosEmbedderProvider(resolved, opts...)
}

// OpenEosCatalogProvider resolves any curated Eos embedder catalog alias (such
// as "eos-embed-omni-base-6l-q8", "eos-embed-omni-mini-3l-q8", "bge-small-q8",
// or "arctic-xs-q8") from modelsDir (or $EOS_MODELS_DIR / ~/.eos/models when
// modelsDir is empty) and opens it via OpenEosEmbedderProvider.
func OpenEosCatalogProvider(alias, modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider(alias, modelsDir, opts...)
}

// EosCatalog returns the curated list of Eos embedder catalog entries.
func EosCatalog() []eosruntime.CatalogEntry {
	return eosruntime.EmbedderCatalog()
}

var preferredEosOmniAliases = []string{
	"eos-embed-omni-v2-large-24l-q8",
	"eos-embed-omni-v2-large-24l-q4",
	"eos-embed-omni-v2-pro-12l-q8",
	"eos-embed-omni-v2-pro-12l-q4",
	"eos-embed-omni-v2-base-6l-q8",
	"eos-embed-omni-large-24l-q8",
	"eos-embed-omni-large-24l-q4",
	"eos-embed-omni-pro-12l-q8",
	"eos-embed-omni-pro-12l-q4",
	"eos-embed-omni-base-6l-q8",
	"eos-embed-omni-mini-3l-q8",
	"eos-embed-omni-static-256-q8",
	"eos-embed-mini-3l-q8",
	"eos-embed-static-256-q8",
}

// OpenBestAvailableEosOmniProvider resolves and opens the highest-tier Eos
// Omni / Suite embedder installed in modelsDir (or $EOS_MODELS_DIR /
// ~/.eos/models when empty). Unlike Open()'s legacy embedded default, it never
// falls back silently to hash or legacy 256d embeddings if no Omni model is
// installed locally.
func OpenBestAvailableEosOmniProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	for _, alias := range preferredEosOmniAliases {
		resolved, err := eosruntime.ResolveModelPath(alias, modelsDir)
		if err != nil {
			continue
		}
		return OpenEosEmbedderProvider(resolved, opts...)
	}
	return nil, fmt.Errorf("corkscrewdb: no Eos Omni/Suite embedder found in modelsDir=%q (checked %s); install one with `eos pull eos-embed-omni-mini-3l-q8`",
		modelsDir, strings.Join(preferredEosOmniAliases, ", "))
}

// OpenEosMini3LProvider resolves "eos-embed-mini-3l-q8" from modelsDir (or
// $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty) and opens it via
// OpenEosEmbedderProvider.
func OpenEosMini3LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-mini-3l-q8", modelsDir, opts...)
}

// OpenEosStatic256Provider resolves "eos-embed-static-256-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty) and opens it
// via OpenEosEmbedderProvider.
func OpenEosStatic256Provider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-static-256-q8", modelsDir, opts...)
}

// OpenEosOmniBase6LProvider resolves "eos-embed-omni-base-6l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty) and opens it via
// OpenEosEmbedderProvider.
func OpenEosOmniBase6LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-base-6l-q8", modelsDir, opts...)
}

// OpenEosOmniMini3LProvider resolves "eos-embed-omni-mini-3l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty) and opens it via
// OpenEosEmbedderProvider.
func OpenEosOmniMini3LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-mini-3l-q8", modelsDir, opts...)
}

// OpenEosOmniStatic256Provider resolves "eos-embed-omni-static-256-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty) and opens it via
// OpenEosEmbedderProvider.
func OpenEosOmniStatic256Provider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-static-256-q8", modelsDir, opts...)
}

// OpenEosOmniPro12LProvider resolves "eos-embed-omni-pro-12l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty).
func OpenEosOmniPro12LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-pro-12l-q8", modelsDir, opts...)
}

// OpenEosOmniLarge24LProvider resolves "eos-embed-omni-large-24l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty).
func OpenEosOmniLarge24LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-large-24l-q8", modelsDir, opts...)
}

// OpenEosOmniV2Base6LProvider resolves "eos-embed-omni-v2-base-6l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty).
func OpenEosOmniV2Base6LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-v2-base-6l-q8", modelsDir, opts...)
}

// OpenEosOmniV2Pro12LProvider resolves "eos-embed-omni-v2-pro-12l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty).
func OpenEosOmniV2Pro12LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-v2-pro-12l-q8", modelsDir, opts...)
}

// OpenEosOmniV2Large24LProvider resolves "eos-embed-omni-v2-large-24l-q8" from modelsDir
// (or $EOS_MODELS_DIR / ~/.eos/models when modelsDir is empty).
func OpenEosOmniV2Large24LProvider(modelsDir string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	return openEosCatalogProvider("eos-embed-omni-v2-large-24l-q8", modelsDir, opts...)
}

func deriveOpenEmbedderProviderID(artifactPath string, id eosruntime.EmbedderIdentity) string {
	kind := strings.TrimSpace(id.Kind)
	if kind == "" {
		kind = "mll"
	}
	name := strings.TrimSpace(id.ModelName)
	if name == "" {
		base := filepath.Base(artifactPath)
		name = strings.TrimSuffix(base, filepath.Ext(base))
	}
	if name == "" {
		name = "embedder"
	}
	// Include kind, model name, and output dimension so XSTE/XPBT packages and
	// Matryoshka truncations never collide with legacy 256d default-embedder DBs.
	derived := "eos-embedder:" + kind + ":" + name + ":d" + strconv.Itoa(id.Dim)
	if derived == defaultEosProviderID || derived == legacyDefaultEosProviderID {
		derived = "eos-open:" + derived
	}
	return derived
}

// On-disk MLL layout: a 24-byte FileHeader (sizeof(mll.FileHeader)) whose
// SectionCount field (uint32, little-endian) sits at the offset reported by
// reflect for mll.FileHeader.SectionCount (16: Version+Profile+Flags and
// padding occupy the first 8 bytes, then the 8-byte TotalFileSize),
// followed immediately by SectionCount 64-byte directory entries, each
// beginning with its 4-byte section tag.
var (
	mllFileHeaderSize     = int(reflect.TypeOf(mll.FileHeader{}).Size())
	mllSectionCountOffset = func() int {
		if f, ok := reflect.TypeOf(mll.FileHeader{}).FieldByName("SectionCount"); ok {
			return int(f.Offset)
		}
		return 16
	}()
)

const mllSectionEntrySize = 64

// readMLLSectionTags returns only the section tags from an MLL file,
// reading the 24-byte mll.FileHeader plus the SectionCount*64-byte section
// directory. It deliberately avoids mll.ReadFile, which loads and retains
// the entire file in memory just to answer "is there an XSTE/XPBT section?"
// for artifacts that may be hundreds of megabytes.
func readMLLSectionTags(path string) ([][4]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() //nolint:errcheck // read-only close
	header := make([]byte, mllFileHeaderSize)
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, fmt.Errorf("corkscrewdb: read Eos MLL header %q: %w", path, err)
	}
	if mllSectionCountOffset+4 > len(header) {
		return nil, fmt.Errorf("corkscrewdb: Eos MLL header %q too small for SectionCount", path)
	}
	sectionCount := binary.LittleEndian.Uint32(header[mllSectionCountOffset:])
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("corkscrewdb: stat Eos MLL %q: %w", path, err)
	}
	// Validate the claimed directory against the real file size before
	// allocating for it, so a corrupt or non-MLL file cannot force a huge
	// allocation from a garbage SectionCount.
	if info.Size() < int64(mllFileHeaderSize) || uint64(sectionCount) > uint64(info.Size()-int64(mllFileHeaderSize))/mllSectionEntrySize {
		return nil, fmt.Errorf("corkscrewdb: Eos MLL %q section directory (%d entries) exceeds file size %d", path, sectionCount, info.Size())
	}
	directory := make([]byte, int(sectionCount)*mllSectionEntrySize)
	if _, err := io.ReadFull(f, directory); err != nil {
		return nil, fmt.Errorf("corkscrewdb: read Eos MLL section directory %q: %w", path, err)
	}
	tags := make([][4]byte, int(sectionCount))
	for i := range tags {
		copy(tags[i][:], directory[i*mllSectionEntrySize:])
	}
	return tags, nil
}

func hasMLLSectionTag(tags [][4]byte, tag [4]byte) bool {
	for _, t := range tags {
		if t == tag {
			return true
		}
	}
	return false
}

func isXPBTEmbedderMLL(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	tags, err := readMLLSectionTags(path)
	if err != nil {
		return false
	}
	return hasMLLSectionTag(tags, mllTagXPBT)
}

// IsUnifiedEosEmbedderMLL reports whether path is a unified single-file Eos
// embedder package (XSTE static or XPBT pretrained BERT).
func IsUnifiedEosEmbedderMLL(path string) bool {
	return isUnifiedEosEmbedderMLL(path)
}

func isUnifiedEosEmbedderMLL(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	tags, err := readMLLSectionTags(path)
	if err != nil {
		return false
	}
	return hasMLLSectionTag(tags, mllTagXSTE) || hasMLLSectionTag(tags, mllTagXPBT)
}

type eosOpenEmbedderProvider struct {
	id          string
	dim         int
	embedder    eosruntime.Embedder
	identity    eosruntime.EmbedderIdentity
	fingerprint string
	queryRole   string
	docRole     string
	isXPBT      bool
	batchSize   int

	closeMu sync.RWMutex
	closed  bool
}

var (
	_ EmbeddingProvider = (*eosOpenEmbedderProvider)(nil)
	_ roleAwareProvider = (*eosOpenEmbedderProvider)(nil)
)

func (p *eosOpenEmbedderProvider) encodeRole(role, text string) ([]float32, error) {
	if p == nil || p.embedder == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Eos embedder provider")
	}
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Eos embedder provider is closed")
	}
	if strings.TrimSpace(text) == "" {
		return make([]float32, p.dim), nil
	}
	vec, err := p.embedder.Embed(context.Background(), role, text)
	if err != nil {
		return nil, err
	}
	if len(vec) != p.dim {
		return nil, fmt.Errorf("corkscrewdb: Eos embedder returned dim=%d, want %d", len(vec), p.dim)
	}
	// Embed hands over ownership of a freshly allocated row; cloning it
	// into a second allocation is redundant.
	return vec, nil
}

func (p *eosOpenEmbedderProvider) encodeBatchRole(role string, texts []string) ([][]float32, error) {
	if p == nil || p.embedder == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Eos embedder provider")
	}
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Eos embedder provider is closed")
	}
	if len(texts) == 0 {
		return make([][]float32, 0), nil
	}
	// Fast path for the overwhelmingly common no-blank batch: pass texts
	// straight to EmbedBatch with no nonblank/positions copies, and adopt
	// its freshly allocated rows without cloning them.
	hasBlank := false
	for _, text := range texts {
		if strings.TrimSpace(text) == "" {
			hasBlank = true
			break
		}
	}
	if !hasBlank {
		vecs, err := p.embedder.EmbedBatch(context.Background(), role, texts)
		if err != nil {
			return nil, err
		}
		if len(vecs) != len(texts) {
			return nil, fmt.Errorf("corkscrewdb: Eos embedder batch rows=%d, want %d", len(vecs), len(texts))
		}
		out := make([][]float32, len(texts))
		for i, vec := range vecs {
			if len(vec) != p.dim {
				return nil, fmt.Errorf("corkscrewdb: Eos embedder batch row %d dim=%d, want %d", i, len(vec), p.dim)
			}
			out[i] = vec
		}
		return out, nil
	}
	out := make([][]float32, len(texts))
	nonblank := make([]string, 0, len(texts))
	positions := make([]int, 0, len(texts))
	for i, text := range texts {
		if strings.TrimSpace(text) == "" {
			out[i] = make([]float32, p.dim)
			continue
		}
		nonblank = append(nonblank, text)
		positions = append(positions, i)
	}
	if len(nonblank) == 0 {
		return out, nil
	}
	vecs, err := p.embedder.EmbedBatch(context.Background(), role, nonblank)
	if err != nil {
		return nil, err
	}
	if len(vecs) != len(nonblank) {
		return nil, fmt.Errorf("corkscrewdb: Eos embedder batch rows=%d, want %d", len(vecs), len(nonblank))
	}
	for i, vec := range vecs {
		if len(vec) != p.dim {
			return nil, fmt.Errorf("corkscrewdb: Eos embedder batch row %d dim=%d, want %d", i, len(vec), p.dim)
		}
		out[positions[i]] = vec
	}
	return out, nil
}

func (p *eosOpenEmbedderProvider) Encode(text string) ([]float32, error) {
	return p.encodeRole(p.queryRole, text)
}

func (p *eosOpenEmbedderProvider) EncodeBatch(texts []string) ([][]float32, error) {
	return p.encodeBatchRole(p.docRole, texts)
}

func (p *eosOpenEmbedderProvider) EncodeQuery(text string) ([]float32, error) {
	return p.encodeRole(p.queryRole, text)
}

func (p *eosOpenEmbedderProvider) EncodeDocument(text string) ([]float32, error) {
	return p.encodeRole(p.docRole, text)
}

func (p *eosOpenEmbedderProvider) EncodeDocuments(texts []string) ([][]float32, error) {
	return p.encodeBatchRole(p.docRole, texts)
}

func (p *eosOpenEmbedderProvider) Dim() int {
	if p == nil {
		return 0
	}
	return p.dim
}

func (p *eosOpenEmbedderProvider) Close() error {
	if p == nil || p.embedder == nil {
		return nil
	}
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return p.embedder.Close()
}

func (p *eosOpenEmbedderProvider) ProviderID() string {
	if p == nil {
		return ""
	}
	return p.id
}

func (p *eosOpenEmbedderProvider) Deterministic() bool {
	if p == nil {
		return false
	}
	// The decoder API does not expose its active backend for recompute pinning.
	if p.identity.Kind == eosruntime.EmbedderKindDecoder {
		return false
	}
	return !(p.isXPBT && p.batchSize > 1)
}

func (p *eosOpenEmbedderProvider) BackendFingerprint() string {
	if p == nil {
		return ""
	}
	return p.fingerprint
}

func (p *eosOpenEmbedderProvider) EmbeddingSpaceID() string {
	if p == nil {
		return ""
	}
	return p.identity.EmbeddingSpaceID
}

func (p *eosOpenEmbedderProvider) Identity() eosruntime.EmbedderIdentity {
	if p == nil {
		return eosruntime.EmbedderIdentity{}
	}
	return p.identity
}

// LoadEosProvider loads a Eos embedding package from disk. Single-file XSTE
// and XPBT packages are opened via eosruntime.OpenEmbedder; legacy packages
// continue using the legacy embedding package loader.
func LoadEosProvider(artifactPath string) (EmbeddingProvider, error) {
	if isUnifiedEosEmbedderMLL(artifactPath) {
		return OpenEosEmbedderProvider(artifactPath)
	}
	return loadEosProvider(loadEosConfig{
		ArtifactPath: artifactPath,
	})
}

// ImportedBGECandidateProviderID is the stable CorkScrewDB provider ID exposed
// by LoadImportedBGECandidateProvider.
const ImportedBGECandidateProviderID = importedBGECandidateProviderID

// LoadImportedBGECandidateProvider loads the verified Eos imported-BGE
// eos-embed-v1 candidate as a non-default CorkScrewDB provider. Encode uses
// the BGE query role; EncodeBatch uses the BGE document role.
func LoadImportedBGECandidateProvider(packagePath string) (EmbeddingProvider, error) {
	if strings.TrimSpace(packagePath) == "" {
		return nil, fmt.Errorf("corkscrewdb: imported BGE candidate package path is required")
	}
	rt := newEosRuntime()
	embedder, err := eosruntime.LoadImportedBERTEmbedderCandidate(context.Background(), packagePath, rt)
	if err != nil {
		return nil, err
	}
	dim := embedder.NativeDim()
	if dim <= 0 {
		probe, _, err := embedder.EmbedTextBatchWithRole(context.Background(), []string{"dimension probe"}, eosruntime.EmbeddingRoleDocument)
		if err != nil {
			return nil, err
		}
		if len(probe) != 1 || len(probe[0]) == 0 {
			return nil, fmt.Errorf("corkscrewdb: imported BGE candidate returned invalid dimension probe")
		}
		dim = len(probe[0])
	}
	return &importedBGECandidateProvider{
		embedder: embedder,
		dim:      dim,
	}, nil
}

// LoadEosProviderWithID loads a Eos embedding package from disk and exposes it
// under providerID in CorkScrewDB manifests and RemoteInfo responses.
func LoadEosProviderWithID(providerID, artifactPath string) (EmbeddingProvider, error) {
	if isUnifiedEosEmbedderMLL(artifactPath) {
		return OpenEosEmbedderProvider(artifactPath, WithEosProviderID(providerID))
	}
	return loadEosProvider(loadEosConfig{
		ID:           strings.TrimSpace(providerID),
		ArtifactPath: artifactPath,
	})
}

type eosProvider struct {
	id           string
	dim          int
	runtime      *eosruntime.Runtime
	model        *eosruntime.EmbeddingModel
	tokenizer    *eosruntime.BPETokenizer
	artifactSHA  string // hex-encoded SHA256 of the .mll artifact; empty for custom-loaded providers
	tokenizerSHA string // hex-encoded SHA256 of the tokenizer .mll; empty for custom-loaded providers

	mu      sync.Mutex
	tempDir string
	closed  bool
}

type importedBGECandidateProvider struct {
	embedder *eosruntime.PretrainedBERTTextEmbedder
	dim      int
	mu       sync.Mutex
}

func (p *importedBGECandidateProvider) Encode(text string) ([]float32, error) {
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil imported BGE candidate provider")
	}
	if strings.TrimSpace(text) == "" {
		return make([]float32, p.dim), nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	vecs, _, err := p.embedder.EmbedTextBatchWithRole(context.Background(), []string{text}, eosruntime.EmbeddingRoleQuery)
	if err != nil {
		return nil, err
	}
	if len(vecs) != 1 || len(vecs[0]) != p.dim {
		return nil, fmt.Errorf("corkscrewdb: imported BGE query embedding shape rows=%d dim=%d, want rows=1 dim=%d", len(vecs), firstEmbeddingDim(vecs), p.dim)
	}
	return vecs[0], nil
}

func (p *importedBGECandidateProvider) EncodeBatch(texts []string) ([][]float32, error) {
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil imported BGE candidate provider")
	}
	if len(texts) == 0 {
		return make([][]float32, 0), nil
	}
	// Fast path for no-blank batches: embed texts directly (no
	// nonblank/positions copies) and adopt the freshly allocated rows
	// without cloning them.
	hasBlank := false
	for _, text := range texts {
		if strings.TrimSpace(text) == "" {
			hasBlank = true
			break
		}
	}
	if !hasBlank {
		p.mu.Lock()
		defer p.mu.Unlock()
		vecs, _, err := p.embedder.EmbedTextBatchWithRole(context.Background(), texts, eosruntime.EmbeddingRoleDocument)
		if err != nil {
			return nil, err
		}
		if len(vecs) != len(texts) {
			return nil, fmt.Errorf("corkscrewdb: imported BGE document embedding rows=%d, want %d", len(vecs), len(texts))
		}
		out := make([][]float32, len(texts))
		for i, vec := range vecs {
			if len(vec) != p.dim {
				return nil, fmt.Errorf("corkscrewdb: imported BGE document embedding dim=%d, want %d", len(vec), p.dim)
			}
			out[i] = vec
		}
		return out, nil
	}
	out := make([][]float32, len(texts))
	nonblank := make([]string, 0, len(texts))
	positions := make([]int, 0, len(texts))
	for i, text := range texts {
		if strings.TrimSpace(text) == "" {
			out[i] = make([]float32, p.dim)
			continue
		}
		nonblank = append(nonblank, text)
		positions = append(positions, i)
	}
	if len(nonblank) == 0 {
		return out, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	vecs, _, err := p.embedder.EmbedTextBatchWithRole(context.Background(), nonblank, eosruntime.EmbeddingRoleDocument)
	if err != nil {
		return nil, err
	}
	if len(vecs) != len(nonblank) {
		return nil, fmt.Errorf("corkscrewdb: imported BGE document embedding rows=%d, want %d", len(vecs), len(nonblank))
	}
	for i, vec := range vecs {
		if len(vec) != p.dim {
			return nil, fmt.Errorf("corkscrewdb: imported BGE document embedding dim=%d, want %d", len(vec), p.dim)
		}
		out[positions[i]] = vec
	}
	return out, nil
}

func (p *importedBGECandidateProvider) EncodeQuery(text string) ([]float32, error) {
	return p.Encode(text)
}

func (p *importedBGECandidateProvider) EncodeDocument(text string) ([]float32, error) {
	vecs, err := p.EncodeBatch([]string{text})
	if err != nil {
		return nil, err
	}
	if len(vecs) == 0 {
		return nil, fmt.Errorf("corkscrewdb: imported BGE document embedding returned no rows")
	}
	return vecs[0], nil
}

func (p *importedBGECandidateProvider) EncodeDocuments(texts []string) ([][]float32, error) {
	return p.EncodeBatch(texts)
}

func (p *importedBGECandidateProvider) Dim() int {
	if p == nil {
		return 0
	}
	return p.dim
}

func (p *importedBGECandidateProvider) Close() error { return nil }

func (p *importedBGECandidateProvider) ProviderID() string {
	if p == nil {
		return ""
	}
	return ImportedBGECandidateProviderID
}

func (p *importedBGECandidateProvider) Deterministic() bool { return true }

func (p *importedBGECandidateProvider) BackendFingerprint() string {
	if p == nil {
		return ""
	}
	return importedBGECandidateBackendFingerprint()
}

func importedBGECandidateBackendFingerprint() string {
	return "eos-imported-bge:" +
		eosruntime.ImportedBERTEmbedderCandidatePackageSHA256 + ":" +
		eosruntime.ImportedBERTEmbedderCandidatePackageIdentitySHA256
}

func firstEmbeddingDim(vecs [][]float32) int {
	if len(vecs) == 0 {
		return 0
	}
	return len(vecs[0])
}

type loadEosConfig struct {
	ID            string
	ArtifactPath  string
	TokenizerPath string
	TempDir       string
	ArtifactSHA   string // optional: pinned hex-encoded SHA256 of the artifact for BackendFingerprint
	TokenizerSHA  string // optional: pinned hex-encoded SHA256 of the tokenizer for BackendFingerprint
}

func loadEosProvider(cfg loadEosConfig) (*eosProvider, error) {
	if strings.TrimSpace(cfg.ArtifactPath) == "" {
		return nil, fmt.Errorf("corkscrewdb: Eos artifact path is required")
	}
	rt := newEosRuntime()
	model, err := rt.LoadEmbeddingPackage(context.Background(), cfg.ArtifactPath)
	if err != nil {
		if cfg.TempDir != "" {
			_ = os.RemoveAll(cfg.TempDir)
		}
		return nil, err
	}
	manifest := model.Manifest()
	var tokenizerFile eosruntime.TokenizerFile
	if cfg.TokenizerPath == "" {
		var ok bool
		if tokenizerFile, ok = model.TokenizerFile(); !ok {
			tokenizerPath := eosruntime.DefaultTokenizerPath(cfg.ArtifactPath)
			tokenizerFile, err = eosruntime.ReadTokenizerFile(tokenizerPath)
			if err != nil {
				if cfg.TempDir != "" {
					_ = os.RemoveAll(cfg.TempDir)
				}
				return nil, err
			}
		}
	} else {
		tokenizerFile, err = eosruntime.ReadTokenizerFile(cfg.TokenizerPath)
		if err != nil {
			if cfg.TempDir != "" {
				_ = os.RemoveAll(cfg.TempDir)
			}
			return nil, err
		}
	}
	tokenizer, err := eosruntime.NewBPETokenizer(tokenizerFile, manifest.Tokenizer)
	if err != nil {
		if cfg.TempDir != "" {
			_ = os.RemoveAll(cfg.TempDir)
		}
		return nil, err
	}
	dim, err := detectEosEmbeddingDim(model)
	if err != nil {
		if cfg.TempDir != "" {
			_ = os.RemoveAll(cfg.TempDir)
		}
		return nil, err
	}
	id := cfg.ID
	if id == "" {
		if manifest.Name != "" {
			id = manifest.Name
		} else {
			base := filepath.Base(cfg.ArtifactPath)
			id = strings.TrimSuffix(base, filepath.Ext(base))
		}
	}
	return &eosProvider{
		id:           id,
		dim:          dim,
		runtime:      rt,
		model:        model,
		tokenizer:    tokenizer,
		artifactSHA:  cfg.ArtifactSHA,
		tokenizerSHA: cfg.TokenizerSHA,
		tempDir:      cfg.TempDir,
	}, nil
}

func (p *eosProvider) Encode(text string) ([]float32, error) {
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Eos provider")
	}
	if strings.TrimSpace(text) == "" {
		return make([]float32, p.dim), nil
	}
	tokens, _, err := p.tokenizer.Encode(text)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Eos provider is closed")
	}
	result, err := p.model.Embed(context.Background(), tokens)
	if err != nil {
		return nil, err
	}
	return append([]float32(nil), result.Embeddings.F32...), nil
}

func (p *eosProvider) EncodeBatch(texts []string) ([][]float32, error) {
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Eos provider")
	}
	out := make([][]float32, len(texts))
	batches := make([][]int32, 0, len(texts))
	positions := make([]int, 0, len(texts))
	for i, text := range texts {
		if strings.TrimSpace(text) == "" {
			out[i] = make([]float32, p.dim)
			continue
		}
		tokens, _, err := p.tokenizer.Encode(text)
		if err != nil {
			return nil, err
		}
		batches = append(batches, tokens)
		positions = append(positions, i)
	}
	if len(batches) == 0 {
		return out, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Eos provider is closed")
	}
	result, err := p.model.EmbedBatch(context.Background(), batches)
	if err != nil {
		return nil, err
	}
	if len(result.Embeddings.Shape) != 2 || result.Embeddings.Shape[1] != p.dim {
		return nil, fmt.Errorf("corkscrewdb: Eos batch embedding shape %v does not match dim %d", result.Embeddings.Shape, p.dim)
	}
	for row, pos := range positions {
		start := row * p.dim
		out[pos] = append([]float32(nil), result.Embeddings.F32[start:start+p.dim]...)
	}
	return out, nil
}

func (p *eosProvider) Dim() int {
	if p == nil {
		return 0
	}
	return p.dim
}

func (p *eosProvider) Close() error {
	if p == nil {
		return nil
	}
	// Hold p.mu so Close cannot remove tempDir while Encode/EncodeBatch is
	// running the model; they check p.closed under the same lock.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.tempDir != "" {
		return os.RemoveAll(p.tempDir)
	}
	return nil
}

func (p *eosProvider) ProviderID() string {
	if p == nil {
		return ""
	}
	return p.id
}

// Deterministic reports that this Eos provider's EncodeBatch output is
// deterministic — a DECIDED true, not a literal pending test results.
//
// Justification (Resolution 1, v0.4.0 plan §5.6 / §9.4):
//
//  1. The recompute write path and the recompute rerank path both call
//     EncodeBatch([text])[0] — the SAME Eos graph entry point. Because they
//     share one entry point, the drift-check MATCHes by construction on the
//     host that wrote the codes. (Tasks 3 and 4 enforce this.)
//
//  2. The §9.4 backend-fingerprint pin cross-backend fast-fails any Open on a
//     host with a divergent backend before any query is issued.
//
//  3. The per-candidate drift-check degrades gracefully to codes-only on any
//     mismatch that slips through — so a parity regression does NOT produce
//     incorrect results, it merely loses the exact-float rerank for affected
//     candidates.
//
// The §5.6 gate (eos_determinism_test.go) VERIFIES that the EncodeBatch
// single-element path equals the ragged-batch path; it does NOT gate this
// literal. A gate failure would be informational evidence of a parity
// regression and trigger investigation, but the drift-check keeps results
// correct throughout.
func (p *eosProvider) Deterministic() bool { return true }

// BackendFingerprint returns an opaque string that identifies the combination
// of backend kind, artifact binary, and tokenizer binary that this provider is
// running. The format is:
//
//	"<backendKind>:<artifactSHA256[:12]>:<tokenizerSHA256[:12]>"
//
// The fingerprint is stored in the collection manifest at create time and
// re-verified on Open for recompute collections (§9.4 backend-fingerprint pin).
// For providers loaded via LoadEosProvider (not the embedded default), the SHA
// fields are empty and the fingerprint reduces to "<backendKind>::".
func (p *eosProvider) BackendFingerprint() string {
	if p == nil || p.model == nil {
		return ""
	}
	kind := string(p.model.Backend())
	artSHA := p.artifactSHA
	if len(artSHA) > 12 {
		artSHA = artSHA[:12]
	}
	tokSHA := p.tokenizerSHA
	if len(tokSHA) > 12 {
		tokSHA = tokSHA[:12]
	}
	return kind + ":" + artSHA + ":" + tokSHA
}

func newEmbeddedEosProvider(id string, assets fs.FS, dir string) (*eosProvider, error) {
	if assets == nil {
		return nil, fmt.Errorf("corkscrewdb: embedded Eos assets are required")
	}
	tempDir, err := os.MkdirTemp("", "corkscrewdb-"+id+"-")
	if err != nil {
		return nil, err
	}
	if err := copyEmbeddedDir(tempDir, assets, dir); err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, err
	}
	artifactPath := filepath.Join(tempDir, id+".mll")
	return loadEosProvider(loadEosConfig{
		ID:            id,
		ArtifactPath:  artifactPath,
		TokenizerPath: filepath.Join(tempDir, id+".tokenizer.mll"),
		TempDir:       tempDir,
		ArtifactSHA:   defaultEosProviderArtifactSHA256,
		TokenizerSHA:  defaultEosProviderTokenizerSHA256,
	})
}

func copyEmbeddedDir(dstRoot string, assets fs.FS, dir string) error {
	return fs.WalkDir(assets, dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		data, err := fs.ReadFile(assets, path)
		if err != nil {
			return err
		}
		outPath := filepath.Join(dstRoot, rel)
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			return err
		}
		return os.WriteFile(outPath, data, 0o644)
	})
}

func detectEosEmbeddingDim(model *eosruntime.EmbeddingModel) (int, error) {
	if model == nil {
		return 0, fmt.Errorf("corkscrewdb: Eos embedding model is not loaded")
	}
	manifest := model.Manifest()
	token := manifest.Tokenizer.BOSID
	switch {
	case token > 0:
	case manifest.Tokenizer.UnknownID >= 0:
		token = manifest.Tokenizer.UnknownID
	case manifest.Tokenizer.PadID >= 0:
		token = manifest.Tokenizer.PadID
	default:
		token = 0
	}
	result, err := model.Embed(context.Background(), []int32{token})
	if err != nil {
		return 0, err
	}
	if result.Embeddings == nil || len(result.Embeddings.Shape) != 1 {
		return 0, fmt.Errorf("corkscrewdb: Eos embedding bootstrap returned invalid shape %v", result.Embeddings.Shape)
	}
	return result.Embeddings.Shape[0], nil
}
