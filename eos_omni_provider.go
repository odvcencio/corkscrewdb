package corkscrewdb

import (
	"container/list"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"m31labs.dev/corkscrewdb/internal/omni"
)

// eosOmniProvider is an EmbeddingProvider backed by a pure-Go Omni embedder
// model decoded entirely in memory. No temporary extraction directory is
// required.
type eosOmniProvider struct {
	id     string
	dim    int
	rawDim int
	sha256 string
	mu     sync.RWMutex
	closed bool
	model  *omni.Model
}

var _ EmbeddingProvider = (*eosOmniProvider)(nil)

// Cache for the decoded immutable default embedded model. Sharing the
// *omni.Model pointer across provider instances is safe: Model is
// immutable after Decode and each provider owns its id/dim/closed state,
// so Close() on one instance does not affect others.
var (
	defaultOmniOnce   sync.Once
	defaultOmniModel  *omni.Model
	defaultOmniSHA256 string
	defaultOmniErr    error
)

// loadDefaultOmniModel decodes the default embedded model exactly once,
// skipping zip decompression and SHA-256 hashing on repeated calls.
func loadDefaultOmniModel() (*omni.Model, string, error) {
	defaultOmniOnce.Do(func() {
		data, err := fs.ReadFile(defaultOmniEmbedderAssets, defaultOmniEmbedderAssetPath)
		if err != nil {
			defaultOmniErr = err
			return
		}
		sum := sha256.Sum256(data)
		sumHex := hex.EncodeToString(sum[:])
		if expected := strings.TrimSpace(defaultOmniEmbedderSHA256); expected != "" && !strings.EqualFold(sumHex, expected) {
			defaultOmniErr = fmt.Errorf("corkscrewdb: embedded Omni SHA-256 mismatch for %q: got %s, want %s", defaultOmniEmbedderAssetPath, sumHex, expected)
			return
		}
		model, err := omni.Decode(data)
		if err != nil {
			defaultOmniErr = fmt.Errorf("corkscrewdb: decode Omni model %q: %w", defaultOmniEmbedderAssetPath, err)
			return
		}
		defaultOmniModel = model
		defaultOmniSHA256 = sumHex
	})
	return defaultOmniModel, defaultOmniSHA256, defaultOmniErr
}

func isDefaultEmbeddedAssets(assets fs.FS, path, expectedSHA256 string) bool {
	if path != defaultOmniEmbedderAssetPath {
		return false
	}
	if strings.TrimSpace(expectedSHA256) != defaultOmniEmbedderSHA256 {
		return false
	}
	_, ok := assets.(embed.FS)
	return ok
}

// newEmbeddedOmniProvider reads an Omni model from assets, verifies its
// SHA-256 (when expectedSHA256 is non-empty), and decodes it in memory.
// The default embedded asset is decoded only once via loadDefaultOmniModel.
func newEmbeddedOmniProvider(id string, assets fs.FS, path, expectedSHA256 string) (*eosOmniProvider, error) {
	if assets == nil {
		return nil, fmt.Errorf("corkscrewdb: embedded Omni assets are required")
	}
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("corkscrewdb: embedded Omni path is required")
	}
	var model *omni.Model
	var sumHex string
	if isDefaultEmbeddedAssets(assets, path, expectedSHA256) {
		var err error
		model, sumHex, err = loadDefaultOmniModel()
		if err != nil {
			return nil, err
		}
	} else {
		data, err := fs.ReadFile(assets, path)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		sumHex = hex.EncodeToString(sum[:])
		if expected := strings.TrimSpace(expectedSHA256); expected != "" && !strings.EqualFold(sumHex, expected) {
			return nil, fmt.Errorf("corkscrewdb: embedded Omni SHA-256 mismatch for %q: got %s, want %s", path, sumHex, expected)
		}
		model, err = omni.Decode(data)
		if err != nil {
			return nil, fmt.Errorf("corkscrewdb: decode Omni model %q: %w", path, err)
		}
	}
	if model == nil || model.Dim() <= 0 {
		return nil, fmt.Errorf("corkscrewdb: Omni model %q returned invalid dimension", path)
	}
	return &eosOmniProvider{
		id:     id,
		dim:    model.Dim(),
		rawDim: model.Dim(),
		sha256: sumHex,
		model:  model,
	}, nil
}

// maxOmniFileBytes bounds how much of an .omni artifact is read into memory.
const maxOmniFileBytes = 64 << 20
const maxOmniFileCacheEntries = 16

// omniFileCacheEntry caches a decoded model keyed by absolute path and the
// file's size and mtime. The model is immutable after Decode, so sharing it
// across providers is safe and the output is unchanged.
type omniFileCacheEntry struct {
	modelPath string
	size      int64
	mtime     int64
	model     *omni.Model
	sumHex    string
}

var (
	omniFileCacheMu  sync.Mutex
	omniFileCacheLRU = list.New()
	omniFileCache    = map[string]*list.Element{}
)

// loadOmniFileCached reads and decodes an .omni file, enforcing the 64 MiB
// limit and reusing a previously decoded model when the path, size and mtime
// are unchanged.
func loadOmniFileCached(path string) (*omni.Model, string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	if !fi.Mode().IsRegular() {
		return nil, "", fmt.Errorf("corkscrewdb: Omni artifact %q is not a regular file", path)
	}
	if fi.Size() > maxOmniFileBytes {
		return nil, "", fmt.Errorf("corkscrewdb: Omni artifact %q is %d bytes, exceeds limit of %d", path, fi.Size(), maxOmniFileBytes)
	}
	mtime := fi.ModTime().UnixNano()

	omniFileCacheMu.Lock()
	if el, ok := omniFileCache[abs]; ok {
		e := el.Value.(*omniFileCacheEntry)
		if e.size == fi.Size() && e.mtime == mtime {
			omniFileCacheLRU.MoveToFront(el)
			omniFileCacheMu.Unlock()
			return e.model, e.sumHex, nil
		}
		omniFileCacheLRU.Remove(el)
		delete(omniFileCache, abs)
	}
	omniFileCacheMu.Unlock()

	// Read at most the limit plus one byte so a file that grows after Stat
	// is still rejected.
	data, err := io.ReadAll(io.LimitReader(f, maxOmniFileBytes+1))
	if err != nil {
		return nil, "", err
	}
	if int64(len(data)) > maxOmniFileBytes {
		return nil, "", fmt.Errorf("corkscrewdb: Omni artifact %q exceeds limit of %d bytes", path, maxOmniFileBytes)
	}
	sum := sha256.Sum256(data)
	sumHex := hex.EncodeToString(sum[:])
	model, err := omni.Decode(data)
	if err != nil {
		return nil, "", fmt.Errorf("corkscrewdb: decode Omni model %q: %w", path, err)
	}

	omniFileCacheMu.Lock()
	el := omniFileCacheLRU.PushFront(&omniFileCacheEntry{modelPath: abs, size: fi.Size(), mtime: mtime, model: model, sumHex: sumHex})
	omniFileCache[abs] = el
	for omniFileCacheLRU.Len() > maxOmniFileCacheEntries {
		oldest := omniFileCacheLRU.Back()
		delete(omniFileCache, oldest.Value.(*omniFileCacheEntry).modelPath)
		omniFileCacheLRU.Remove(oldest)
	}
	omniFileCacheMu.Unlock()
	return model, sumHex, nil
}

// OpenEosOmniProvider opens a pure-Go Omni embedder (.omni) from disk. It
// supports Matryoshka truncation via WithOutputDim (with re-normalization)
// and WithEosProviderID. Decoder query instructions are not supported.
func OpenEosOmniProvider(path string, opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("corkscrewdb: Omni artifact path is required")
	}
	cfg := collectEosEmbedderOptions(opts)
	if cfg.decoderInstruction != "" {
		return nil, fmt.Errorf("corkscrewdb: decoder query instructions require OpenEosDecoderEmbedderProvider")
	}
	if cfg.outputDim < 0 {
		return nil, fmt.Errorf("corkscrewdb: output dim must be >= 0, got %d", cfg.outputDim)
	}
	model, sumHex, err := loadOmniFileCached(path)
	if err != nil {
		return nil, err
	}
	if model == nil || model.Dim() <= 0 {
		return nil, fmt.Errorf("corkscrewdb: Omni model %q returned invalid dimension", path)
	}
	dim := model.Dim()
	if cfg.outputDim > 0 {
		if cfg.outputDim > model.Dim() {
			return nil, fmt.Errorf("corkscrewdb: output dim %d exceeds Omni model dim %d", cfg.outputDim, model.Dim())
		}
		dim = cfg.outputDim
	}
	providerID := cfg.providerID
	if providerID == "" {
		providerID = "eos-omni:" + filepath.Base(path) + ":d" + strconv.Itoa(dim)
	}
	if providerID == defaultEosProviderID || providerID == legacyDefaultEosProviderID {
		providerID = "eos-open:" + providerID
	}
	return &eosOmniProvider{
		id:     providerID,
		dim:    dim,
		rawDim: model.Dim(),
		sha256: sumHex,
		model:  model,
	}, nil
}

// OpenDefaultOmniProvider opens the embedded default Omni embedder. It
// supports Matryoshka truncation via WithOutputDim (with re-normalization)
// and WithEosProviderID. Decoder query instructions are not supported.
// Unless a custom provider ID is given, the provider ID is
// defaultEosProviderID at the model's raw dimension, or that ID suffixed
// with ":d<dim>" when truncated.
func OpenDefaultOmniProvider(opts ...EosEmbedderOption) (EmbeddingProvider, error) {
	cfg := collectEosEmbedderOptions(opts)
	if cfg.decoderInstruction != "" {
		return nil, fmt.Errorf("corkscrewdb: decoder query instructions require OpenEosDecoderEmbedderProvider")
	}
	if cfg.outputDim < 0 {
		return nil, fmt.Errorf("corkscrewdb: output dim must be >= 0, got %d", cfg.outputDim)
	}
	providerID := cfg.providerID
	if providerID == "" {
		providerID = defaultEosProviderID
	}
	prov, err := newEmbeddedOmniProvider(providerID, defaultOmniEmbedderAssets, defaultOmniEmbedderAssetPath, defaultOmniEmbedderSHA256)
	if err != nil {
		return nil, err
	}
	if cfg.outputDim > 0 {
		if cfg.outputDim > prov.rawDim {
			return nil, fmt.Errorf("corkscrewdb: output dim %d exceeds Omni model dim %d", cfg.outputDim, prov.rawDim)
		}
		prov.dim = cfg.outputDim
	}
	if cfg.providerID == "" && prov.dim != prov.rawDim {
		prov.id = defaultEosProviderID + ":d" + strconv.Itoa(prov.dim)
	}
	return prov, nil
}

func (p *eosOmniProvider) Encode(text string) ([]float32, error) {
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Omni embedder provider")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Omni embedder provider is closed")
	}
	if p.model == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Omni embedder provider")
	}
	return p.encodeLocked(text)
}

// encodeLocked encodes text assuming p.mu is read-locked and the
// closed/model checks in Encode/EncodeBatch have already passed. Each
// result is freshly allocated by Embed (or here), so when
// dim == rawDim it can be returned directly without a redundant copy.
func (p *eosOmniProvider) encodeLocked(text string) ([]float32, error) {
	if strings.TrimSpace(text) == "" {
		return make([]float32, p.dim), nil
	}
	vec := p.model.Embed(text)
	if p.dim < p.rawDim {
		if len(vec) < p.dim {
			return nil, fmt.Errorf("corkscrewdb: Omni embedder returned dim=%d, want %d", len(vec), p.rawDim)
		}
		out := make([]float32, p.dim)
		copy(out, vec[:p.dim])
		normalizeVector(out)
		return out, nil
	}
	if len(vec) != p.dim {
		return nil, fmt.Errorf("corkscrewdb: Omni embedder returned dim=%d, want %d", len(vec), p.dim)
	}
	return vec, nil
}

func (p *eosOmniProvider) EncodeBatch(texts []string) ([][]float32, error) {
	// Encode per item for bit-exact parity between Encode and EncodeBatch.
	out := make([][]float32, len(texts))
	if len(texts) == 0 {
		return out, nil
	}
	if p == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Omni embedder provider")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, fmt.Errorf("corkscrewdb: Omni embedder provider is closed")
	}
	if p.model == nil {
		return nil, fmt.Errorf("corkscrewdb: nil Omni embedder provider")
	}
	if len(texts) < 4 {
		for i, text := range texts {
			vec, err := p.encodeLocked(text)
			if err != nil {
				return nil, err
			}
			out[i] = vec
		}
		return out, nil
	}
	workers := min(runtime.GOMAXPROCS(0), len(texts))
	errs := make([]error, len(texts))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(texts) {
					return
				}
				vec, err := p.encodeLocked(texts[i])
				if err != nil {
					errs[i] = err
					continue
				}
				out[i] = vec
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (p *eosOmniProvider) Dim() int {
	if p == nil {
		return 0
	}
	return p.dim
}

func (p *eosOmniProvider) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.model = nil
	return nil
}

func (p *eosOmniProvider) ProviderID() string {
	if p == nil {
		return ""
	}
	return p.id
}

// Deterministic reports that this provider's EncodeBatch output is
// deterministic: EncodeBatch encodes each item with the same
// encodeLocked logic as Encode (possibly in parallel), so single==batch
// is exact by construction.
func (p *eosOmniProvider) Deterministic() bool {
	return true
}

// BackendFingerprint identifies the Omni artifact. It is empty for a nil
// or closed provider.
func (p *eosOmniProvider) BackendFingerprint() string {
	if p == nil {
		return ""
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.model == nil {
		return ""
	}
	sha := p.sha256
	if len(sha) > 12 {
		sha = sha[:12]
	}
	fingerprint := "eos-omni:" + sha
	if p.dim != p.rawDim {
		fingerprint += ":d" + strconv.Itoa(p.dim)
	}
	return fingerprint
}
