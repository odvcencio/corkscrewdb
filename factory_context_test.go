package corkscrewdb

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	eosruntime "m31labs.dev/eos/runtime"
)

func TestFactoryRepoContextProvider_EndToEndWithEosGateway(t *testing.T) {
	ctx := context.Background()
	xstePath := buildTestXSTEEosPackage(t, "eos-factory-ctx", 64)
	prov, err := OpenEosEmbedderProvider(xstePath, WithEosHostOnly())
	if err != nil {
		t.Fatalf("OpenEosEmbedderProvider: %v", err)
	}
	defer prov.Close()

	db, err := Open(filepath.Join(t.TempDir(), "factory.csdb"), WithProvider(prov))
	if err != nil {
		t.Fatalf("Open CorkScrewDB: %v", err)
	}
	defer db.Close()

	coll := db.Collection("repo_context", WithBitWidth(4), WithRecomputeRawFromText(), WithAutoBM25())
	if coll.err != nil {
		t.Fatalf("Collection: %v", coll.err)
	}
	if err := coll.PutBatch([]BatchEntry{
		{
			ID:       "doc-wrap",
			Text:     "func wrapSentinelError(op string, err error) error { return fmt.Errorf(\"%s: %w\", op, err) }",
			Metadata: map[string]string{"file_path": "internal/errors/wrap.go", "language": "go"},
		},
		{
			ID:       "doc-http",
			Text:     "func handleHTTPTimeout(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }",
			Metadata: map[string]string{"file_path": "internal/http/timeout.go", "language": "go"},
		},
	}); err != nil {
		t.Fatalf("PutBatch: %v", err)
	}

	ctxProv, err := NewFactoryRepoContextProvider(coll, WithFactoryContextTopK(2), WithFactoryContextLanguageFilter(true))
	if err != nil {
		t.Fatalf("NewFactoryRepoContextProvider: %v", err)
	}

	var seenRepoCtx string
	gw, err := eosruntime.NewFactoryGateway(eosruntime.FactoryGatewayConfig{
		RepoContextProvider: ctxProv,
		FoundryDir:          filepath.Join(t.TempDir(), "foundry"),
		FrontierHandler: func(_ context.Context, pkt eosruntime.FrontierEscalationPacket) (eosruntime.FrontierEscalationResult, error) {
			seenRepoCtx = pkt.RepoCtx
			return eosruntime.FrontierEscalationResult{
				Patch:        "\treturn fmt.Errorf(\"wrap: %w\", err)\n}",
				TeacherModel: "mock-teacher",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFactoryGateway: %v", err)
	}

	resp, err := gw.Decide(ctx, eosruntime.FactoryDecideRequest{
		Key:        "corkscrew-ctx-1",
		Task:       "wrapSentinelError with %w error formatting",
		Language:   "go",
		Prefix:     "package p\n\nfunc run(err error) error {\n",
		Suffix:     "\n",
		ClusterKey: "go:wrap",
	})
	if err != nil {
		t.Fatalf("FactoryGateway.Decide: %v", err)
	}
	if resp.Action != eosruntime.FactoryActionEscalateFrontier || resp.Status != "resolved" {
		t.Fatalf("unexpected FactoryGateway decision: %+v", resp)
	}
	if !strings.Contains(seenRepoCtx, "internal/errors/wrap.go") || !strings.Contains(seenRepoCtx, "wrapSentinelError") {
		t.Fatalf("expected CorkscrewDB semantic context in escalation packet, got:\n%s", seenRepoCtx)
	}
}
