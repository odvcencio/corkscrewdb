package corkscrewdb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	eosruntime "m31labs.dev/eos/runtime"
)

const (
	eosEmbedder1DefaultReleaseSmokeSchema = "eos.embedder1_default_release_smoke.v1"
	eosEmbedder1ThroughputGateSchema      = "eos.embedder1_startup_load_encode_throughput_gate.v1"
)

type eosEmbedder1DefaultReleaseSmokeEvidence struct {
	Schema                  string   `json:"schema"`
	PackageSHA256           string   `json:"package_sha256"`
	IdentitySHA256          string   `json:"identity_sha256"`
	DefaultProviderID       string   `json:"default_provider_id"`
	BackendFingerprint      string   `json:"backend_fingerprint,omitempty"`
	Dim                     int      `json:"dim"`
	QueryRoleSmokePassed    bool     `json:"query_role_smoke_passed"`
	DocumentRoleSmokePassed bool     `json:"document_role_smoke_passed"`
	New384DDBSmokePassed    bool     `json:"new_384d_db_smoke_passed"`
	MismatchSmokePassed     bool     `json:"mismatch_smoke_passed"`
	QualityClaim            bool     `json:"quality_claim"`
	DefaultAliasChanged     bool     `json:"default_alias_changed"`
	PackagePath             string   `json:"package_path,omitempty"`
	DBPath                  string   `json:"db_path,omitempty"`
	MismatchDBPath          string   `json:"mismatch_db_path,omitempty"`
	ObservedMismatchError   string   `json:"observed_mismatch_error,omitempty"`
	SearchTopIDBeforeReopen string   `json:"search_top_id_before_reopen,omitempty"`
	SearchTopIDAfterReopen  string   `json:"search_top_id_after_reopen,omitempty"`
	QueryVectorNorm         float64  `json:"query_vector_norm,omitempty"`
	DocumentVectorNorm      float64  `json:"document_vector_norm,omitempty"`
	GeneratedAtUTC          string   `json:"generated_at_utc,omitempty"`
	ExecutionNotes          []string `json:"execution_notes,omitempty"`
}

type eosEmbedder1ThroughputGateEvidence struct {
	Schema                   string         `json:"schema"`
	PackageSHA256            string         `json:"package_sha256"`
	IdentitySHA256           string         `json:"identity_sha256"`
	ColdLoadMS               float64        `json:"cold_load_ms"`
	FirstQueryEncodeMS       float64        `json:"first_query_encode_ms"`
	WarmBatch64DocsPerSecond float64        `json:"warm_batch64_docs_per_second"`
	PeakRSSMB                float64        `json:"peak_rss_mb"`
	ExplicitOwnerException   bool           `json:"explicit_owner_exception"`
	PackagePath              string         `json:"package_path,omitempty"`
	ProviderID               string         `json:"provider_id,omitempty"`
	Dim                      int            `json:"dim,omitempty"`
	BackendFingerprint       string         `json:"backend_fingerprint,omitempty"`
	BatchSize                int            `json:"batch_size,omitempty"`
	WarmBatchEncodeMS        float64        `json:"warm_batch_encode_ms,omitempty"`
	Hardware                 map[string]any `json:"hardware,omitempty"`
	BackendSettings          map[string]any `json:"backend_settings,omitempty"`
	GeneratedAtUTC           string         `json:"generated_at_utc,omitempty"`
	ThresholdInterpretation  map[string]any `json:"threshold_interpretation,omitempty"`
}

func TestEosEmbedder1DefaultReleaseAndThroughputEvidence(t *testing.T) {
	packagePath := strings.TrimSpace(os.Getenv("CORKSCREWDB_EOS_EMBEDDER1_PACKAGE"))
	defaultEvidencePath := strings.TrimSpace(os.Getenv("CORKSCREWDB_EOS_EMBEDDER1_DEFAULT_RELEASE_SMOKE_EVIDENCE"))
	throughputEvidencePath := strings.TrimSpace(os.Getenv("CORKSCREWDB_EOS_EMBEDDER1_THROUGHPUT_GATE_EVIDENCE"))
	runDir := strings.TrimSpace(os.Getenv("CORKSCREWDB_EOS_EMBEDDER1_RUN_DIR"))
	if packagePath == "" || defaultEvidencePath == "" || throughputEvidencePath == "" || runDir == "" {
		t.Skip("set CORKSCREWDB_EOS_EMBEDDER1_PACKAGE, CORKSCREWDB_EOS_EMBEDDER1_DEFAULT_RELEASE_SMOKE_EVIDENCE, CORKSCREWDB_EOS_EMBEDDER1_THROUGHPUT_GATE_EVIDENCE, and CORKSCREWDB_EOS_EMBEDDER1_RUN_DIR to run")
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatalf("create run dir: %v", err)
	}

	startLoad := time.Now()
	provider, err := LoadImportedBGECandidateProvider(packagePath)
	coldLoadMS := elapsedMillis(startLoad)
	if err != nil {
		t.Fatalf("load imported BGE candidate provider: %v", err)
	}
	defer provider.Close()

	providerID := providerIDOf(provider)
	fingerprint := backendFingerprintOf(provider)
	if providerID != ImportedBGECandidateProviderID {
		t.Fatalf("provider id = %q, want %q", providerID, ImportedBGECandidateProviderID)
	}
	if provider.Dim() != 384 {
		t.Fatalf("provider dim = %d, want 384", provider.Dim())
	}

	queryStart := time.Now()
	queryVec, err := provider.Encode("Which documents discuss statin therapy for LDL cholesterol?")
	firstQueryEncodeMS := elapsedMillis(queryStart)
	if err != nil {
		t.Fatalf("query role encode: %v", err)
	}
	if len(queryVec) != 384 || vectorNorm(queryVec) == 0 {
		t.Fatalf("query vector dim/norm = %d/%.6f, want 384/nonzero", len(queryVec), vectorNorm(queryVec))
	}

	documentVecs, err := provider.EncodeBatch([]string{"Statins lower LDL cholesterol and reduce cardiovascular risk."})
	if err != nil {
		t.Fatalf("document role encode batch: %v", err)
	}
	if len(documentVecs) != 1 || len(documentVecs[0]) != 384 || vectorNorm(documentVecs[0]) == 0 {
		t.Fatalf("document vector shape/norm = rows=%d dim=%d norm=%.6f", len(documentVecs), firstVecDim(documentVecs), firstVecNorm(documentVecs))
	}

	batchTexts := make([]string, 64)
	for i := range batchTexts {
		batchTexts[i] = fmt.Sprintf("Release throughput document %02d about search, retrieval, and operational readiness.", i)
	}
	if _, err := provider.EncodeBatch(batchTexts); err != nil {
		t.Fatalf("warmup batch encode: %v", err)
	}
	batchStart := time.Now()
	batchVecs, err := provider.EncodeBatch(batchTexts)
	warmBatchMS := elapsedMillis(batchStart)
	if err != nil {
		t.Fatalf("warm batch64 document encode: %v", err)
	}
	if len(batchVecs) != len(batchTexts) || firstVecDim(batchVecs) != 384 {
		t.Fatalf("warm batch shape rows=%d dim=%d, want rows=64 dim=384", len(batchVecs), firstVecDim(batchVecs))
	}
	docsPerSecond := float64(len(batchTexts)) / (warmBatchMS / 1000.0)

	dbPath := filepath.Join(runDir, "bge-384d.csdb")
	if err := os.RemoveAll(dbPath); err != nil {
		t.Fatalf("reset bge DB: %v", err)
	}
	db, err := Open(dbPath, WithProvider(provider))
	if err != nil {
		t.Fatalf("open new 384d DB: %v", err)
	}
	if db.manifest.Embedding.ID != ImportedBGECandidateProviderID || db.manifest.Embedding.Dim != 384 {
		t.Fatalf("new DB embedding = %s/%d, want %s/384", db.manifest.Embedding.ID, db.manifest.Embedding.Dim, ImportedBGECandidateProviderID)
	}
	if db.manifest.Embedding.BackendFingerprint != fingerprint {
		t.Fatalf("new DB backend fingerprint = %q, want %q", db.manifest.Embedding.BackendFingerprint, fingerprint)
	}
	coll := db.Collection("docs", WithBitWidth(4), WithRecomputeRawFromText())
	if coll.err != nil {
		t.Fatalf("create BGE collection: %v", coll.err)
	}
	if err := coll.Put("doc-statin", Entry{Text: "Statins lower LDL cholesterol and reduce cardiovascular risk."}); err != nil {
		t.Fatalf("put statin doc: %v", err)
	}
	if err := coll.Put("doc-kafka", Entry{Text: "Kafka consumers track offsets and retry failed messages."}); err != nil {
		t.Fatalf("put kafka doc: %v", err)
	}
	before, err := coll.Search("LDL cholesterol treatment", 1)
	if err != nil {
		t.Fatalf("search before reopen: %v", err)
	}
	if len(before) != 1 {
		t.Fatalf("search before reopen returned %d results, want 1", len(before))
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close BGE DB: %v", err)
	}

	reopenProvider, err := LoadImportedBGECandidateProvider(packagePath)
	if err != nil {
		t.Fatalf("load reopen provider: %v", err)
	}
	defer reopenProvider.Close()
	reopened, err := Open(dbPath, WithProvider(reopenProvider))
	if err != nil {
		t.Fatalf("reopen BGE DB: %v", err)
	}
	after, err := reopened.Collection("docs").Search("LDL cholesterol treatment", 1)
	if err != nil {
		t.Fatalf("search after reopen: %v", err)
	}
	if len(after) != 1 {
		t.Fatalf("search after reopen returned %d results, want 1", len(after))
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened BGE DB: %v", err)
	}

	legacyPath := filepath.Join(runDir, "legacy-256d.csdb")
	if err := os.RemoveAll(legacyPath); err != nil {
		t.Fatalf("reset legacy DB: %v", err)
	}
	legacyProvider, err := LoadEosProviderWithID(legacyDefaultEosProviderID, filepath.Join("assets", "corkscrewdb-default-embedder", "corkscrewdb-default-embedder.mll"))
	if err != nil {
		t.Fatalf("load legacy 256d provider: %v", err)
	}
	defer legacyProvider.Close()

	legacyDB, err := Open(legacyPath, WithProvider(legacyProvider))
	if err != nil {
		t.Fatalf("open legacy default DB: %v", err)
	}
	if legacyDB.manifest.Embedding.ID != legacyDefaultEosProviderID || legacyDB.manifest.Embedding.Dim != 256 {
		t.Fatalf("legacy embedding = %s/%d, want %s/256", legacyDB.manifest.Embedding.ID, legacyDB.manifest.Embedding.Dim, legacyDefaultEosProviderID)
	}
	if err := legacyDB.Close(); err != nil {
		t.Fatalf("close legacy DB: %v", err)
	}
	_, mismatchErr := Open(legacyPath, WithProvider(reopenProvider))
	if mismatchErr == nil {
		t.Fatal("expected legacy 256d DB plus imported BGE provider to reject")
	}
	mismatchPassed := strings.Contains(mismatchErr.Error(), "embedding config mismatch") &&
		strings.Contains(mismatchErr.Error(), legacyDefaultEosProviderID+"/256") &&
		strings.Contains(mismatchErr.Error(), ImportedBGECandidateProviderID+"/384")
	if !mismatchPassed {
		t.Fatalf("mismatch error = %q, want clear provider/dim mismatch", mismatchErr.Error())
	}

	defaultEvidence := eosEmbedder1DefaultReleaseSmokeEvidence{
		Schema:                  eosEmbedder1DefaultReleaseSmokeSchema,
		PackageSHA256:           eosruntime.ImportedBERTEmbedderCandidatePackageSHA256,
		IdentitySHA256:          eosruntime.ImportedBERTEmbedderCandidatePackageIdentitySHA256,
		DefaultProviderID:       ImportedBGECandidateProviderID,
		BackendFingerprint:      fingerprint,
		Dim:                     384,
		QueryRoleSmokePassed:    true,
		DocumentRoleSmokePassed: true,
		New384DDBSmokePassed:    true,
		MismatchSmokePassed:     true,
		QualityClaim:            false,
		DefaultAliasChanged:     false,
		PackagePath:             packagePath,
		DBPath:                  dbPath,
		MismatchDBPath:          legacyPath,
		ObservedMismatchError:   mismatchErr.Error(),
		SearchTopIDBeforeReopen: before[0].ID,
		SearchTopIDAfterReopen:  after[0].ID,
		QueryVectorNorm:         vectorNorm(queryVec),
		DocumentVectorNorm:      vectorNorm(documentVecs[0]),
		GeneratedAtUTC:          time.Now().UTC().Format(time.RFC3339),
		ExecutionNotes: []string{
			"Provider loaded through LoadImportedBGECandidateProvider.",
			"Encode used BGE query role; EncodeBatch used BGE document role.",
			"Default alias and checked-in default assets were not changed.",
		},
	}
	writeJSONFile(t, defaultEvidencePath, defaultEvidence)

	throughputEvidence := eosEmbedder1ThroughputGateEvidence{
		Schema:                   eosEmbedder1ThroughputGateSchema,
		PackageSHA256:            eosruntime.ImportedBERTEmbedderCandidatePackageSHA256,
		IdentitySHA256:           eosruntime.ImportedBERTEmbedderCandidatePackageIdentitySHA256,
		ColdLoadMS:               coldLoadMS,
		FirstQueryEncodeMS:       firstQueryEncodeMS,
		WarmBatch64DocsPerSecond: docsPerSecond,
		PeakRSSMB:                peakRSSMB(),
		ExplicitOwnerException:   false,
		PackagePath:              packagePath,
		ProviderID:               providerID,
		Dim:                      provider.Dim(),
		BackendFingerprint:       fingerprint,
		BatchSize:                len(batchTexts),
		WarmBatchEncodeMS:        warmBatchMS,
		Hardware: map[string]any{
			"goos":       goruntime.GOOS,
			"goarch":     goruntime.GOARCH,
			"num_cpu":    goruntime.NumCPU(),
			"gomaxprocs": goruntime.GOMAXPROCS(0),
		},
		BackendSettings: map[string]any{
			"provider_loader":   "LoadImportedBGECandidateProvider",
			"runtime_backends":  []string{"cuda", "metal"},
			"encode_role":       "query",
			"encode_batch_role": "document",
		},
		GeneratedAtUTC: time.Now().UTC().Format(time.RFC3339),
		ThresholdInterpretation: map[string]any{
			"cold_load_ms_ceiling":                    5000.0,
			"cold_load_ms_passed":                     coldLoadMS <= 5000.0,
			"warm_batch64_docs_per_second_floor":      10.0,
			"warm_batch64_docs_per_second_passed":     docsPerSecond >= 10.0,
			"explicit_owner_exception_available":      false,
			"explicit_owner_exception_source_in_repo": "",
		},
	}
	writeJSONFile(t, throughputEvidencePath, throughputEvidence)
}

func writeJSONFile(t *testing.T, path string, value any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create JSON parent: %v", err)
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatalf("marshal JSON: %v", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write JSON %s: %v", path, err)
	}
}

func providerIDOf(provider EmbeddingProvider) string {
	if named, ok := provider.(providerIdentifier); ok {
		return named.ProviderID()
	}
	return ""
}

func backendFingerprintOf(provider EmbeddingProvider) string {
	if fingerprinted, ok := provider.(backendFingerprintProvider); ok {
		return fingerprinted.BackendFingerprint()
	}
	return ""
}

func elapsedMillis(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}

func vectorNorm(vec []float32) float64 {
	var sum float64
	for _, value := range vec {
		sum += float64(value) * float64(value)
	}
	return sqrt(sum)
}

func sqrt(value float64) float64 {
	if value <= 0 {
		return 0
	}
	x := value
	for i := 0; i < 12; i++ {
		x = 0.5 * (x + value/x)
	}
	return x
}

func firstVecDim(vecs [][]float32) int {
	if len(vecs) == 0 {
		return 0
	}
	return len(vecs[0])
}

func firstVecNorm(vecs [][]float32) float64 {
	if len(vecs) == 0 {
		return 0
	}
	return vectorNorm(vecs[0])
}

func peakRSSMB() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	// Linux reports Maxrss in KiB. This smoke currently runs on Linux.
	return float64(usage.Maxrss) / 1024.0
}
