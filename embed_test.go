package corkscrewdb

import "testing"

type mockProvider struct {
	dim int
}

func (m *mockProvider) Encode(text string) ([]float32, error) {
	v := make([]float32, m.dim)
	for i, r := range text {
		if i >= m.dim {
			break
		}
		v[i] = float32(r) / 1000.0
	}
	return v, nil
}

func (m *mockProvider) EncodeBatch(texts []string) ([][]float32, error) {
	results := make([][]float32, len(texts))
	for i, text := range texts {
		vec, err := m.Encode(text)
		if err != nil {
			return nil, err
		}
		results[i] = vec
	}
	return results, nil
}

func (m *mockProvider) Dim() int     { return m.dim }
func (m *mockProvider) Close() error { return nil }
func (m *mockProvider) ProviderID() string {
	return "mock-provider"
}

func TestEncoderWithProvider(t *testing.T) {
	enc := newEncoder(&mockProvider{dim: 32})
	vec, err := enc.Encode("hello")
	if err != nil {
		t.Fatal(err)
	}
	if len(vec) != 32 {
		t.Fatalf("dim = %d, want 32", len(vec))
	}
	if vec[0] == 0 {
		t.Fatal("expected non-zero embedding")
	}
}

func TestEncoderDim(t *testing.T) {
	enc := newEncoder(&mockProvider{dim: 384})
	if enc.Dim() != 384 {
		t.Fatalf("Dim = %d, want 384", enc.Dim())
	}
}

func TestEncoderNilProviderErrors(t *testing.T) {
	enc := newEncoder(nil)
	_, err := enc.Encode("hello")
	if err == nil {
		t.Fatal("expected error with nil provider")
	}
}

func TestBuiltinProviderDeterministic(t *testing.T) {
	p := newBuiltinProvider()
	a, err := p.Encode("hello world")
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.Encode("hello world")
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != defaultEmbeddingDim {
		t.Fatalf("dim = %d, want %d", len(a), defaultEmbeddingDim)
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("embedding mismatch at %d", i)
		}
	}
}

// legacyBuiltinEncode replays the original (pre-streaming) builtin pipeline
// through normalizeText/hashedFeatures/accumulateFeature, which the
// production code still uses for non-ASCII input. The ASCII streaming path
// in Encode must reproduce it bit-for-bit.
func legacyBuiltinEncode(dim int, text string) []float32 {
	vec := make([]float32, dim)
	if text == "" {
		return vec
	}
	normalized := normalizeText(text)
	if normalized == "" {
		return vec
	}
	for _, feature := range hashedFeatures(normalized) {
		accumulateFeature(vec, feature)
	}
	normalizeVector(vec)
	return vec
}

func TestBuiltinProviderMatchesLegacyPipeline(t *testing.T) {
	p := newBuiltinProvider()
	inputs := []string{
		"",
		" ",
		"hello",
		"Hello World",
		"HELLO   world\tfoo\nbar42",
		"a",
		"a b a b a",
		"foo_bar-baz!qux",
		"123 456 789",
		"trailing spaces   ",
		"   leading spaces",
		"MixedCASE123 with-punct...end",
		"café Über",
		"naïve résumé",
		"日本語 テスト",
		"emoji 😀 test",
		"\x00\x01control\x7fchars",
		"one two two three three three",
	}
	// A longer ASCII input exercises many unigram/bigram accumulations.
	long := ""
	for i := 0; i < 64; i++ {
		long += "Word"
	}
	inputs = append(inputs, long)

	for _, text := range inputs {
		got, err := p.Encode(text)
		if err != nil {
			t.Fatalf("Encode(%q): %v", text, err)
		}
		want := legacyBuiltinEncode(defaultEmbeddingDim, text)
		if len(got) != len(want) {
			t.Fatalf("Encode(%q) dim = %d, want %d", text, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("Encode(%q) mismatch at %d: got %v, want legacy %v", text, i, got[i], want[i])
			}
		}
	}

	// Parallel EncodeBatch must be bit-identical to per-text Encode.
	batch, err := p.EncodeBatch(inputs)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch) != len(inputs) {
		t.Fatalf("EncodeBatch rows = %d, want %d", len(batch), len(inputs))
	}
	for i, text := range inputs {
		single, err := p.Encode(text)
		if err != nil {
			t.Fatal(err)
		}
		for j := range single {
			if batch[i][j] != single[j] {
				t.Fatalf("EncodeBatch row %d (%q) mismatch at %d", i, text, j)
			}
		}
	}

	// The ASCII streaming path allocates (essentially) only the result
	// vector: contrast with the legacy pipeline's per-feature strings.
	allocs := testing.AllocsPerRun(50, func() {
		_, _ = p.Encode("hello world this is a somewhat longer ascii sentence with several words")
	})
	if allocs > 2 {
		t.Fatalf("Encode ASCII allocs/run = %v, want <= 2 (result vector only)", allocs)
	}
}

// roleProbeProvider records which encoder entry point serviced a call and
// returns a marker-filled vector per role so routing is observable.
type roleProbeProvider struct {
	dim        int
	queryCalls int
	docCalls   int
	docsCalls  int
	encodeCall int
}

func (p *roleProbeProvider) fill(marker float32) []float32 {
	v := make([]float32, p.dim)
	for i := range v {
		v[i] = marker
	}
	return v
}

func (p *roleProbeProvider) Encode(string) ([]float32, error) {
	p.encodeCall++
	return p.fill(1), nil
}

func (p *roleProbeProvider) EncodeBatch(texts []string) ([][]float32, error) {
	p.encodeCall++
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = p.fill(1)
	}
	return out, nil
}

func (p *roleProbeProvider) EncodeQuery(string) ([]float32, error) {
	p.queryCalls++
	return p.fill(2), nil
}

func (p *roleProbeProvider) EncodeDocument(string) ([]float32, error) {
	p.docCalls++
	return p.fill(3), nil
}

func (p *roleProbeProvider) EncodeDocuments(texts []string) ([][]float32, error) {
	p.docsCalls++
	out := make([][]float32, len(texts))
	for i := range out {
		out[i] = p.fill(3)
	}
	return out, nil
}

func (p *roleProbeProvider) Dim() int     { return p.dim }
func (p *roleProbeProvider) Close() error { return nil }
func (p *roleProbeProvider) ProviderID() string { return "role-probe" }

func TestEncoderCachesRoleAwareProvider(t *testing.T) {
	p := &roleProbeProvider{dim: 4}
	enc := newEncoder(p)
	if enc.roleAware != roleAwareProvider(p) {
		t.Fatal("newEncoder did not cache the roleAwareProvider capability")
	}
	if _, err := enc.EncodeQuery("q"); err != nil {
		t.Fatal(err)
	}
	if _, err := enc.EncodeDocument("d"); err != nil {
		t.Fatal(err)
	}
	if _, err := enc.EncodeDocuments([]string{"d"}); err != nil {
		t.Fatal(err)
	}
	if p.queryCalls != 1 || p.docCalls != 1 || p.docsCalls != 1 || p.encodeCall != 0 {
		t.Fatalf("role routing calls = query %d doc %d docs %d encode %d, want 1/1/1/0",
			p.queryCalls, p.docCalls, p.docsCalls, p.encodeCall)
	}

	plain := newEncoder(&mockProvider{dim: 4})
	if plain.roleAware != nil {
		t.Fatal("provider without role capability must leave cached roleAware nil")
	}
	vec, err := plain.EncodeQuery("hello")
	if err != nil {
		t.Fatal(err)
	}
	if len(vec) != 4 || vec[0] == 0 {
		t.Fatalf("fallback EncodeQuery = %v, want mock Encode output", vec)
	}
}
