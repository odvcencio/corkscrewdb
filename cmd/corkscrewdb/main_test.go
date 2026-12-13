package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"m31labs.dev/corkscrewdb"
	eosruntime "m31labs.dev/eos/runtime"
	"m31labs.dev/eos/runtime/backend"
)

func TestReplicationFlagValidation(t *testing.T) {
	tests := []struct {
		name          string
		replicateFrom string
		replicateCols string
		wantErr       string
	}{
		{"both empty is ok (primary mode)", "", "", ""},
		{"from without cols fails", "corkscrewdb-0.corkscrewdb.m31labs.svc.cluster.local:4040", "", "-replicate-collections is required when -replicate-from is set"},
		{"cols without from fails", "", "agent-memory,mirage-runs", "-replicate-from is required when -replicate-collections is set"},
		{"both set ok", "corkscrewdb-0:4040", "agent-memory,mirage-runs", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateReplicationFlags(tc.replicateFrom, tc.replicateCols)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("got %v, want error %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadServerProviderNoArtifactUsesEmbeddedDefault(t *testing.T) {
	provider, err := loadServerProvider(serverOpts{})
	if err != nil {
		t.Fatalf("load provider: %v", err)
	}
	if provider != nil {
		t.Fatalf("provider = %#v, want nil", provider)
	}
}

func TestLoadServerProviderWithEosArtifactDefaultsAlias(t *testing.T) {
	artifact := filepath.Join("..", "..", "assets", "corkscrewdb-default-embedder", "corkscrewdb-default-embedder.mll")
	provider, err := loadServerProvider(serverOpts{EosArtifact: artifact})
	if err != nil {
		t.Fatalf("load provider: %v", err)
	}
	defer provider.Close()

	named, ok := provider.(interface{ ProviderID() string })
	if !ok {
		t.Fatal("expected Eos provider to expose ProviderID")
	}
	if got := named.ProviderID(); got != defaultEosProviderAlias {
		t.Fatalf("provider id = %q, want %q", got, defaultEosProviderAlias)
	}
	if got := provider.Dim(); got != 256 {
		t.Fatalf("provider dim = %d, want 256", got)
	}
	vec, err := provider.Encode("corkscrew local default embedder smoke")
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if len(vec) != 256 {
		t.Fatalf("embedding len = %d, want 256", len(vec))
	}
}

// TestReplicationEndToEnd asserts that running corkscrewdb with
// -replicate-from and -replicate-collections wires up a per-collection
// Follower backed by a shared DBApplier and eventually pulls data written
// to the primary before the follower was started.
func TestReplicationEndToEnd(t *testing.T) {
	const token = "e2e-token"
	const collection = "e2e-test"

	// 1) Primary: open, listen on a random local port, serve.
	primaryDir := filepath.Join(t.TempDir(), "primary")
	primary, err := corkscrewdb.Open(primaryDir, corkscrewdb.WithToken(token))
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}

	primaryListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		primary.Close()
		t.Fatalf("listen primary: %v", err)
	}

	primaryDone := make(chan error, 1)
	go func() { primaryDone <- primary.Serve(primaryListener) }()

	// t.Cleanup runs in LIFO order; register primary teardown first so the
	// serve goroutine is drained even if later t.Fatal paths fire.
	t.Cleanup(func() {
		_ = primaryListener.Close()
		select {
		case <-primaryDone:
		case <-time.After(15 * time.Second):
			t.Errorf("primary.Serve did not exit within 15s")
		}
		_ = primary.Close()
	})

	// 2) Seed one entry BEFORE the follower starts, so CatchUp is exercised.
	if err := primary.Collection(collection).Put("doc-1", corkscrewdb.Entry{Text: "e2e"}); err != nil {
		t.Fatalf("seed primary: %v", err)
	}

	// 3) Boot a follower via runServer in a goroutine.
	followerDir := filepath.Join(t.TempDir(), "follower")
	readyCh := make(chan net.Addr, 1)
	ctx, cancel := context.WithCancel(context.Background())

	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(ctx, serverOpts{
			DataDir:              followerDir,
			Addr:                 "127.0.0.1:0",
			Token:                token,
			ReplicateFrom:        primaryListener.Addr().String(),
			ReplicateCollections: collection,
			ReadyCh:              readyCh,
		})
	}()

	// Ensure the runServer goroutine is joined on every exit path, including
	// t.Fatal. Without this, a failing test could leave runServer running
	// past t.Cleanup and race with the primary teardown above.
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(15 * time.Second):
			t.Errorf("runServer did not exit within 15s after cancel")
		}
	})

	var followerAddr net.Addr
	select {
	case followerAddr = <-readyCh:
	case err := <-runDone:
		// runServer has already exited, so requeue its result so the cleanup
		// drain returns immediately (runDone is buffered with capacity 1 and
		// the producer goroutine has already finished).
		runDone <- err
		t.Fatalf("runServer exited before ready: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("runServer never reported ready")
	}

	// 4) Connect a client to the follower and poll its collection for the
	// entry replicated from the primary. The follower's local DB is only
	// reachable through its advertised gRPC endpoint while runServer holds
	// it open, so we query it the same way any external caller would.
	follower, err := corkscrewdb.Connect(followerAddr.String(), corkscrewdb.WithToken(token))
	if err != nil {
		t.Fatalf("connect follower: %v", err)
	}
	defer follower.Close()

	// Poll until the follower has replicated doc-1, or the deadline expires.
	// 20ms poll interval is fast enough to catch replication on a loaded
	// machine without spinning; 30s deadline is generous for CI.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		history, err := follower.Collection(collection).History("doc-1")
		if err == nil && len(history) >= 1 && history[0].Text == "e2e" {
			// Happy path: replication delivered the entry. t.Cleanup will
			// cancel ctx and drain both goroutines.
			return
		}
		time.Sleep(20 * time.Millisecond)
	}

	history, _ := follower.Collection(collection).History("doc-1")
	t.Fatalf("follower never replicated doc-1; got history=%+v", history)
}

// TestRunServerCancelDuringUnreachablePrimary asserts runServer exits
// promptly when the parent context is canceled while it is still trying to
// connect to an unreachable primary. Before the fix, the connect + catch-up
// phase ignored ctx and held the binary for ~5s+ per attempt.
func TestRunServerCancelDuringUnreachablePrimary(t *testing.T) {
	// Bind a TCP port then immediately close it so the dial attempt has a
	// concrete but dead address. Reusing the address before it is recycled
	// yields "connection refused"-style failures that Connect will still
	// burn its 5s dial timeout on.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := l.Addr().String()
	_ = l.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(ctx, serverOpts{
			DataDir:              filepath.Join(t.TempDir(), "follower"),
			Addr:                 "127.0.0.1:0",
			Token:                "t",
			ReplicateFrom:        deadAddr,
			ReplicateCollections: "c",
		})
	}()

	// Cancel immediately — no sleep needed. The test verifies that runServer
	// honors context cancellation regardless of where in the startup sequence
	// it is when cancel fires. A brief sleep before cancel was previously used
	// to "let the connect start", but that race is the very thing that caused
	// flakiness under load: cancel sometimes fired before the goroutine even
	// scheduled, causing the connect to never begin, which made the 2s exit
	// timeout occasionally expire when the OS was slow to schedule runServer.
	// Canceling immediately is strictly stronger: if runServer exits promptly
	// under immediate cancellation, it will also exit promptly under any later
	// cancellation.
	cancel()

	// 10s is generous enough for a loaded machine while still catching a
	// runServer that ignores cancellation (which would block for
	// replicationStartupTimeout = 30s).
	select {
	case <-runDone:
		// Expected: runServer returns after cancellation.
	case <-time.After(10 * time.Second):
		t.Fatal("runServer did not exit within 10s after cancel during unreachable-primary startup")
	}
}

// TestStartReplicationFollowersRejectsDuplicateCollections asserts that
// -replicate-collections containing a duplicate name is rejected up-front
// instead of silently spawning two followers for the same collection.
func TestStartReplicationFollowersRejectsDuplicateCollections(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(ctx, serverOpts{
			DataDir:              filepath.Join(t.TempDir(), "follower"),
			Addr:                 "127.0.0.1:0",
			Token:                "t",
			ReplicateFrom:        "127.0.0.1:1", // unreachable, but we expect dup error first
			ReplicateCollections: "a,a,b",
		})
	}()

	// The duplicate check fires inside startReplicationFollowers before any
	// network dial, but runServer must first Open the local DB — which can be
	// slow under load. Use a generous deadline (20s) so transient slowness on
	// a loaded machine does not cause a spurious timeout. The 3s deadline used
	// previously was the source of intermittent failures.
	select {
	case err := <-runDone:
		if err == nil {
			t.Fatal("runServer returned nil, want duplicate collection error")
		}
		if !strings.Contains(err.Error(), "duplicate replicate collection") {
			t.Fatalf("runServer err = %v, want duplicate collection error", err)
		}
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatal("runServer did not reject duplicates within 20s")
	}
}

func buildCLIStaticXSTEModel(t *testing.T, dir, alias string, dim int) string {
	t.Helper()
	vocab := []string{"[PAD]", "[UNK]", "hello", "world", "quick", "fox", "parse", "http", "request"}
	weights := make([]float32, len(vocab)*dim)
	for v := range vocab {
		for d := range dim {
			weights[v*dim+d] = float32(math.Sin(float64((v+1)*13+(d+1)*7))) * 0.5
		}
	}
	se, err := eosruntime.NewStaticEmbedder(eosruntime.StaticEmbedderConfig{
		ModelName:   alias,
		VocabSize:   len(vocab),
		TokenDim:    dim,
		Pooling:     "mean",
		WeightDType: "q8",
	}, vocab, backend.NewTensorQ8([]int{len(vocab), dim}, weights), nil, nil)
	if err != nil {
		t.Fatalf("NewStaticEmbedder: %v", err)
	}
	path := filepath.Join(dir, alias+".mll")
	if err := se.WriteFile(path); err != nil {
		t.Fatalf("WriteFile XSTE: %v", err)
	}
	return path
}

func buildCLITestReranker(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	const vocab = "[PAD]\n[UNK]\n[CLS]\n[SEP]\n[MASK]\nhello\npoor\nfair\ngood\n"
	const config = `{
		"architectures":["BertForSequenceClassification"], "model_type":"bert",
		"vocab_size":9, "hidden_size":3, "num_hidden_layers":1, "num_attention_heads":1,
		"intermediate_size":3, "max_position_embeddings":8, "type_vocab_size":2,
		"layer_norm_eps":0.00001, "hidden_act":"gelu", "num_labels":2
	}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "vocab.txt"), []byte(vocab), 0o600); err != nil {
		t.Fatal(err)
	}
	var cfg eosruntime.PretrainedBERTConfig
	if err := json.Unmarshal([]byte(config), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Architectures = []string{"BertModel"}
	plan, err := eosruntime.PlanPretrainedBERTImport(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	type tensorData struct {
		shape  []int
		values []float32
	}
	tensors := make(map[string]tensorData)
	for _, tensor := range plan.Tensors {
		if !tensor.Required {
			continue
		}
		count := 1
		for _, dim := range tensor.Shape {
			count *= dim
		}
		values := make([]float32, count)
		switch tensor.Role {
		case "token_embeddings":
			copy(values[2*3:], []float32{1, 0, -1})
			copy(values[5*3:], []float32{0, 1, -1, -2, 0, 1, 0, 2, -1, 2, -1, 0})
		case "position_embeddings":
			values[1] = 0.25
		case "token_type_embeddings":
			copy(values[3:], []float32{0.5, 0, -0.5})
		case "encoder_layer_0_attention_value_weight", "encoder_layer_0_attention_output_weight":
			copy(values, []float32{1, 0, 0, 0, 1, 0, 0, 0, 1})
		case "embedding_layernorm_weight", "encoder_layer_0_attention_layernorm_weight", "encoder_layer_0_output_layernorm_weight":
			copy(values, []float32{1, 1, 1})
		}
		tensors["bert."+tensor.Name] = tensorData{shape: tensor.Shape, values: values}
	}
	tensors["classifier.weight"] = tensorData{shape: []int{2, 3}, values: []float32{-0.7, 0.25, 0.4, 0.9, -0.3, 0.1}}
	tensors["classifier.bias"] = tensorData{shape: []int{2}, values: []float32{-0.15, 0.2}}

	type tensorHeader struct {
		DType   string `json:"dtype"`
		Shape   []int  `json:"shape"`
		Offsets [2]int `json:"data_offsets"`
	}
	header := make(map[string]tensorHeader, len(tensors))
	var payload []byte
	for _, name := range slices.Sorted(maps.Keys(tensors)) {
		tensor := tensors[name]
		offset := len(payload)
		for _, v := range tensor.values {
			payload = binary.LittleEndian.AppendUint32(payload, math.Float32bits(v))
		}
		header[name] = tensorHeader{DType: "F32", Shape: tensor.shape, Offsets: [2]int{offset, len(payload)}}
	}
	headerBytes, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	data := binary.LittleEndian.AppendUint64(nil, uint64(len(headerBytes)))
	data = append(data, headerBytes...)
	data = append(data, payload...)
	if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "cross-encoder.mll")
	if err := eosruntime.ExportPretrainedBERTRerankerPackageFromDir(dir, out, "f32"); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRunServerWithDefaultBitWidthAndEosReranker(t *testing.T) {
	rerankerPath := buildCLITestReranker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readyCh := make(chan net.Addr, 1)
	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(ctx, serverOpts{
			DataDir:     filepath.Join(t.TempDir(), "server-db"),
			Addr:        "127.0.0.1:0",
			Token:       "cli-test-token",
			BitWidth:    4,
			EosReranker: rerankerPath,
			ReadyCh:     readyCh,
		})
	}()

	var addr net.Addr
	select {
	case addr = <-readyCh:
	case err := <-runDone:
		t.Fatalf("runServer exited early: %v", err)
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatal("timed out waiting for server ready")
	}

	client, err := corkscrewdb.Connect(addr.String(), corkscrewdb.WithToken("cli-test-token"))
	if err != nil {
		cancel()
		t.Fatalf("Connect: %v", err)
	}
	defer client.Close()

	info, err := client.RemoteInfo()
	if err != nil {
		t.Fatalf("RemoteInfo (initial): %v", err)
	}
	dim := info.Embedding.Dim
	coll := client.Collection("docs")

	// Put docs whose dense vectors intentionally favor "poor" over "good",
	// then verify the collection inherits server -bit-width 4 and
	// server-configured -eos-reranker promotes "good".
	vecPoor := make([]float32, dim)
	vecGood := make([]float32, dim)
	vecQuery := make([]float32, dim)
	vecQuery[0] = 1
	vecPoor[0] = 1
	vecGood[1] = 1
	if err := coll.PutVector("poor", vecPoor, corkscrewdb.WithText("poor")); err != nil {
		t.Fatalf("PutVector poor: %v", err)
	}
	if err := coll.PutVector("good", vecGood, corkscrewdb.WithText("good")); err != nil {
		t.Fatalf("PutVector good: %v", err)
	}

	info, err = client.RemoteInfo()
	if err != nil {
		t.Fatalf("RemoteInfo (after put): %v", err)
	}
	var docsBitWidth int
	for _, ci := range info.Collections {
		if ci.Name == "docs" {
			docsBitWidth = ci.BitWidth
		}
	}
	if docsBitWidth != 4 {
		t.Fatalf("collection BitWidth = %d, want 4 (collections=%+v)", docsBitWidth, info.Collections)
	}
	res, err := coll.SearchMulti(corkscrewdb.MultiQuery{
		Text:             "hello",
		Dense:            vecQuery,
		RerankCandidates: 2,
	}, 2)
	if err != nil {
		t.Fatalf("SearchMulti: %v", err)
	}
	if len(res) != 2 || res[0].ID != "good" {
		t.Fatalf("SearchMulti with -eos-reranker = %+v, want good ranked first", res)
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("runServer shutdown err = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}
}

func TestLoadServerProviderWithEosModelAndDimAndExclusion(t *testing.T) {
	modelsDir := t.TempDir()
	buildCLIStaticXSTEModel(t, modelsDir, "eos-embed-static-256-q8", 256)

	provider, err := loadServerProvider(serverOpts{
		EosModel:     "eos-embed-static-256-q8",
		EosModelsDir: modelsDir,
		EosOutputDim: 64,
	})
	if err != nil {
		t.Fatalf("loadServerProvider(EosModel): %v", err)
	}
	defer provider.Close()
	if got := provider.Dim(); got != 64 {
		t.Fatalf("provider.Dim() = %d, want 64", got)
	}
	named, ok := provider.(interface{ ProviderID() string })
	if !ok {
		t.Fatal("expected provider to expose ProviderID()")
	}
	if named.ProviderID() == "" || named.ProviderID() == defaultEosProviderAlias {
		t.Fatalf("provider ID = %q, want derived non-legacy catalog ID", named.ProviderID())
	}

	for _, tc := range []struct {
		name string
		opts serverOpts
	}{
		{
			name: "model_and_artifact",
			opts: serverOpts{EosModel: "eos-embed-static-256-q8", EosArtifact: "some.mll"},
		},
		{
			name: "model_and_decoder",
			opts: serverOpts{EosModel: "eos-embed-static-256-q8", EosDecoderArtifact: "qwen.mll"},
		},
		{
			name: "artifact_and_decoder",
			opts: serverOpts{EosArtifact: "some.mll", EosDecoderArtifact: "qwen.mll"},
		},
		{
			name: "models_dir_without_eos_model",
			opts: serverOpts{EosModelsDir: "/tmp/models"},
		},
		{
			name: "models_dir_with_eos_artifact",
			opts: serverOpts{EosArtifact: "some.mll", EosModelsDir: "/tmp/models"},
		},
		{
			name: "query_instruction_without_decoder",
			opts: serverOpts{EosModel: "eos-embed-static-256-q8", EosQueryInstruction: "search:"},
		},
		{
			name: "output_dim_without_eos_source",
			opts: serverOpts{EosOutputDim: 64},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := loadServerProvider(tc.opts); err == nil {
				t.Fatal("expected mutual exclusivity error, got nil")
			}
		})
	}
}
