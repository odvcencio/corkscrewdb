package corkscrewdb

import (
	"math"
	"testing"
)

func TestOpenDefaultOmniProvider(t *testing.T) {
	checkUnitNorm := func(vec []float32, wantDim int) {
		t.Helper()
		if len(vec) != wantDim {
			t.Fatalf("len(vec) = %d, want %d", len(vec), wantDim)
		}
		var sum float64
		for _, v := range vec {
			sum += float64(v) * float64(v)
		}
		if norm := math.Sqrt(sum); math.Abs(norm-1) > 1e-3 {
			t.Fatalf("norm = %f, want ~1", norm)
		}
	}

	prov, err := OpenDefaultOmniProvider()
	if err != nil {
		t.Fatalf("OpenDefaultOmniProvider: %v", err)
	}
	defer func() { _ = prov.Close() }()
	if prov.Dim() != 512 {
		t.Fatalf("Dim() = %d, want 512", prov.Dim())
	}
	idProv, ok := prov.(interface{ ProviderID() string })
	if !ok {
		t.Fatal("provider does not expose ProviderID()")
	}
	if got := idProv.ProviderID(); got != defaultEosProviderID {
		t.Fatalf("ProviderID() = %q, want %q", got, defaultEosProviderID)
	}
	fpProv, ok := prov.(backendFingerprintProvider)
	if !ok {
		t.Fatal("provider does not expose BackendFingerprint()")
	}
	if fpProv.BackendFingerprint() == "" {
		t.Fatal("BackendFingerprint() is empty")
	}
	for _, text := range []string{"hello world", "corkscrewdb vector search"} {
		vec, err := prov.Encode(text)
		if err != nil {
			t.Fatalf("Encode(%q): %v", text, err)
		}
		checkUnitNorm(vec, 512)
	}

	truncated, err := OpenDefaultOmniProvider(WithOutputDim(256))
	if err != nil {
		t.Fatalf("OpenDefaultOmniProvider(WithOutputDim(256)): %v", err)
	}
	defer func() { _ = truncated.Close() }()
	if truncated.Dim() != 256 {
		t.Fatalf("truncated Dim() = %d, want 256", truncated.Dim())
	}
	if got := truncated.(interface{ ProviderID() string }).ProviderID(); got != defaultEosProviderID+":d256" {
		t.Fatalf("truncated ProviderID() = %q, want %q", got, defaultEosProviderID+":d256")
	}
	vec, err := truncated.Encode("hello world")
	if err != nil {
		t.Fatalf("truncated Encode: %v", err)
	}
	checkUnitNorm(vec, 256)

	for _, tc := range []struct {
		name string
		opts []EosEmbedderOption
	}{
		{"output dim exceeds model dim", []EosEmbedderOption{WithOutputDim(9999)}},
		{"decoder query instruction", []EosEmbedderOption{WithEosDecoderQueryInstruction("foo")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := OpenDefaultOmniProvider(tc.opts...)
			if err == nil {
				if p != nil {
					_ = p.Close()
				}
				t.Fatal("expected error, got nil")
			}
			if p != nil {
				t.Fatalf("expected nil provider on error, got %v", p)
			}
		})
	}
}
