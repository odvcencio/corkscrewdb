package corkscrewdb

import (
	"math"
	"runtime"
	"strings"
	"sync"
	"unicode"
)

const defaultEmbeddingDim = 384

// builtinProvider produces deterministic keyword-based embeddings using FNV
// hashing. Word unigrams and bigrams are hashed into sparse feature vectors.
// This is the zero-dependency fallback when the embedded Eos model is
// unavailable. It provides keyword matching, not semantic similarity. "dog"
// and "canine" produce unrelated vectors.
type builtinProvider struct {
	dim int
}

func newBuiltinProvider() EmbeddingProvider {
	return &builtinProvider{dim: defaultEmbeddingDim}
}

func (p *builtinProvider) Encode(text string) ([]float32, error) {
	vec := make([]float32, p.dim)
	if strings.TrimSpace(text) == "" {
		return vec, nil
	}

	if !isASCII(text) {
		// Non-ASCII fallback: keep the original rune-based pipeline
		// (strings.ToLower plus unicode letter/digit/space mapping, then
		// rune-wise FNV-1a over the feature strings) bit-for-bit. The ASCII
		// streaming path below hashes bytes, which equals rune hashing only
		// when every rune is < 128.
		normalized := normalizeText(text)
		if normalized == "" {
			return vec, nil
		}
		for _, feature := range hashedFeatures(normalized) {
			accumulateFeature(vec, feature)
		}
		normalizeVector(vec)
		return vec, nil
	}

	accumulateASCIIFeatures(vec, text)
	normalizeVector(vec)
	return vec, nil
}

func (p *builtinProvider) EncodeBatch(texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	if len(texts) == 0 {
		return out, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > len(texts) {
		workers = len(texts)
	}
	if workers <= 1 {
		for i, text := range texts {
			vec, err := p.Encode(text)
			if err != nil {
				return nil, err
			}
			out[i] = vec
		}
		return out, nil
	}
	// Each row is computed independently by Encode and stored at its own
	// index, so parallel execution is bit-for-bit identical to the
	// sequential loop regardless of scheduling.
	errs := make([]error, len(texts))
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(texts); i += workers {
				vec, err := p.Encode(texts[i])
				if err != nil {
					errs[i] = err
					continue
				}
				out[i] = vec
			}
		}(w)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (p *builtinProvider) Dim() int {
	return p.dim
}

func (p *builtinProvider) Close() error {
	return nil
}

func (p *builtinProvider) ProviderID() string {
	return "builtin-deterministic-v1"
}

// Deterministic reports that the builtin provider's EncodeBatch output is
// deterministic: each batch row is an independent Encode call stored at its
// own index (parallel scheduling cannot change any row), so
// single==batch is exact by construction.
func (p *builtinProvider) Deterministic() bool { return true }

// builtinFNVSeed and builtinFNVPrime are the exact constants the original
// rune-wise accumulateFeature used. Do not "correct" the seed to the
// textbook FNV offset basis: bit-for-bit compatibility depends on it.
const (
	builtinFNVSeed  uint64 = 1469598103934665603
	builtinFNVPrime uint64 = 1099511628211
)

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func lowerASCIIByte(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b + 'a' - 'A'
	}
	return b
}

// accumulateASCIIFeatures streams ASCII tokens through the same
// unigram/bigram FNV-1a accumulation as the original normalizeText +
// hashedFeatures pipeline, in the exact original feature order:
// w:w0, p:w0_w1, w:w1, p:w1_w2, w:w2, ...
//
// For ASCII, normalizeText reduces to: lowercase A-Z, keep [a-z0-9], and
// treat every other byte as a separator (strings.Fields semantics). A
// token is therefore a maximal [A-Za-z0-9] run, hashed lowercased. This
// allocates nothing: tokens are byte ranges of text (only lowercase
// folding happens on the fly while hashing), so Encode's only allocation
// is the result vector.
func accumulateASCIIFeatures(vec []float32, text string) {
	prevStart, prevEnd := 0, 0
	hasPrev := false
	tokenStart := -1
	for i := 0; i < len(text); i++ {
		b := lowerASCIIByte(text[i])
		if ('a' <= b && b <= 'z') || ('0' <= b && b <= '9') {
			if tokenStart < 0 {
				tokenStart = i
			}
			continue
		}
		if tokenStart >= 0 {
			accumulateASCIIToken(vec, text, prevStart, prevEnd, hasPrev, tokenStart, i)
			prevStart, prevEnd = tokenStart, i
			hasPrev = true
			tokenStart = -1
		}
	}
	if tokenStart >= 0 {
		accumulateASCIIToken(vec, text, prevStart, prevEnd, hasPrev, tokenStart, len(text))
	}
}

func accumulateASCIIToken(vec []float32, text string, prevStart, prevEnd int, hasPrev bool, start, end int) {
	if hasPrev {
		accumulateASCIIBigram(vec, text[prevStart:prevEnd], text[start:end])
	}
	accumulateASCIIUnigram(vec, text[start:end])
}

func accumulateASCIIUnigram(vec []float32, word string) {
	seed := builtinFNVSeed
	seed ^= uint64('w')
	seed *= builtinFNVPrime
	seed ^= uint64(':')
	seed *= builtinFNVPrime
	for i := 0; i < len(word); i++ {
		seed ^= uint64(lowerASCIIByte(word[i]))
		seed *= builtinFNVPrime
	}
	accumulateSeed(vec, seed)
}

func accumulateASCIIBigram(vec []float32, prev, word string) {
	seed := builtinFNVSeed
	seed ^= uint64('p')
	seed *= builtinFNVPrime
	seed ^= uint64(':')
	seed *= builtinFNVPrime
	for i := 0; i < len(prev); i++ {
		seed ^= uint64(lowerASCIIByte(prev[i]))
		seed *= builtinFNVPrime
	}
	seed ^= uint64('_')
	seed *= builtinFNVPrime
	for i := 0; i < len(word); i++ {
		seed ^= uint64(lowerASCIIByte(word[i]))
		seed *= builtinFNVPrime
	}
	accumulateSeed(vec, seed)
}

// accumulateSeed is the shared splitmix64 tail of accumulateFeature: the
// same four weighted index updates, in the same order.
func accumulateSeed(vec []float32, seed uint64) {
	for i := 0; i < 4; i++ {
		seed = splitmix64(seed + uint64(i)*0x9e3779b97f4a7c15)
		idx := int(seed % uint64(len(vec)))
		weight := float32(1.0 / float64(i+1))
		vec[idx] += weight
	}
}

func normalizeText(text string) string {
	text = strings.ToLower(text)
	text = strings.Map(func(r rune) rune {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r), unicode.IsSpace(r):
			return r
		default:
			return ' '
		}
	}, text)
	return strings.Join(strings.Fields(text), " ")
}

func hashedFeatures(text string) []string {
	words := strings.Fields(text)
	if len(words) == 0 {
		return nil
	}
	features := make([]string, 0, len(words)*2)
	for i, word := range words {
		features = append(features, "w:"+word)
		if i+1 < len(words) {
			features = append(features, "p:"+word+"_"+words[i+1])
		}
	}
	return features
}

func accumulateFeature(vec []float32, feature string) {
	seed := builtinFNVSeed
	for _, r := range feature {
		seed ^= uint64(r)
		seed *= builtinFNVPrime
	}
	accumulateSeed(vec, seed)
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func normalizeVector(vec []float32) {
	var sum float64
	for _, v := range vec {
		sum += float64(v * v)
	}
	if sum == 0 {
		return
	}
	inv := float32(1 / math.Sqrt(sum))
	for i := range vec {
		vec[i] *= inv
	}
}
