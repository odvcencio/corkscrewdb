// Command corkscrewdb runs an embedded CorkScrewDB server over the gRPC transport.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"m31labs.dev/corkscrewdb"
	"m31labs.dev/corkscrewdb/offload"
	"m31labs.dev/corkscrewdb/replica"
)

// serverOpts bundles every configuration knob the corkscrewdb binary exposes.
// It lets runServer be called directly from tests without shelling out.
type serverOpts struct {
	DataDir    string
	Addr       string
	Token      string
	Peers      string
	BitWidth   int
	OffloadDir string
	// S3 offload (pure-stdlib S3-compatible backend; see offload.S3Config).
	OffloadS3Bucket       string
	OffloadS3Region       string
	OffloadS3Endpoint     string
	OffloadS3Prefix       string
	OffloadS3PathStyle    bool
	OffloadS3SSE          string // server-side encryption mode (e.g. AES256, aws:kms)
	OffloadS3KMSKeyID     string // KMS key ID for SSE (requires -offload-s3-bucket)
	OffloadS3StorageClass string // storage class for pushed objects (e.g. STANDARD_IA)
	// GCS offload (pure-stdlib GCS XML API backend; see offload.GCSConfig).
	OffloadGCSBucket       string
	OffloadGCSPrefix       string
	OffloadGCSCredentials  string // service-account JSON credentials file
	OffloadGCSMetadataAuth bool   // use the GCE/GKE metadata server for auth
	OffloadGCSEndpoint     string
	OffloadGCSKMSKey       string // CMEK key name (requires -offload-gcs-bucket)
	OffloadGCSStorageClass string // storage class for pushed objects (e.g. NEARLINE)
	// OffloadPruneRemote deletes superseded remote objects after each
	// successful push sweep (requires some offload backend).
	OffloadPruneRemote bool
	// OffloadRestore restores the database from the configured offload
	// backend on boot when DataDir is empty (or does not exist yet).
	OffloadRestore bool
	// WALSyncMode is "", "every" (default), or "on-rotate"; see
	// parseWALSyncMode.
	WALSyncMode string
	// CheckpointInterval enables background auto-checkpointing when > 0.
	CheckpointInterval time.Duration
	// ReplicaMaxEntries bounds retained replication-streamer entries
	// per collection (0 = unlimited).
	ReplicaMaxEntries    int
	EosArtifact          string
	EosProviderID        string
	EosModel             string
	EosModelsDir         string
	EosOutputDim         int
	EosMaxLength         int
	EosBatchSize         int
	EosHostOnly          bool
	EosDecoderArtifact   string
	EosQueryInstruction  string
	EosReranker          string
	ReplicateFrom        string
	ReplicateCollections string
	// ReadyCh, if non-nil, receives the bound listener address after the
	// listener is bound and replication followers are wired. Tests use
	// this to know when it is safe to dial the server's advertised port.
	ReadyCh chan<- net.Addr
}

// validateReplicationFlags enforces that -replicate-from and
// -replicate-collections are either both empty (primary mode) or both
// non-empty (follower mode).
func validateReplicationFlags(from, cols string) error {
	from = strings.TrimSpace(from)
	cols = strings.TrimSpace(cols)
	if from == "" && cols == "" {
		return nil
	}
	if from != "" && cols == "" {
		return fmt.Errorf("-replicate-collections is required when -replicate-from is set")
	}
	if from == "" && cols != "" {
		return fmt.Errorf("-replicate-from is required when -replicate-collections is set")
	}
	return nil
}

// validateOffloadFlags enforces the offload flag combinations:
//   - at most one backend (-offload-dir, -offload-s3-bucket, or
//     -offload-gcs-bucket) may be selected;
//   - backend-specific sub-flags require their bucket;
//   - -offload-restore requires some backend to restore from.
func validateOffloadFlags(opts serverOpts) error {
	s3Bucket := strings.TrimSpace(opts.OffloadS3Bucket)
	gcsBucket := strings.TrimSpace(opts.OffloadGCSBucket)
	fsDir := strings.TrimSpace(opts.OffloadDir)

	backends := 0
	for _, set := range []bool{fsDir != "", s3Bucket != "", gcsBucket != ""} {
		if set {
			backends++
		}
	}
	if backends > 1 {
		return fmt.Errorf("specify at most one offload backend: -offload-dir, -offload-s3-bucket, and -offload-gcs-bucket are mutually exclusive")
	}

	if s3Bucket == "" {
		if strings.TrimSpace(opts.OffloadS3Region) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-region is set")
		}
		if strings.TrimSpace(opts.OffloadS3Endpoint) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-endpoint is set")
		}
		if strings.TrimSpace(opts.OffloadS3Prefix) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-prefix is set")
		}
		if opts.OffloadS3PathStyle {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-path-style is set")
		}
		if strings.TrimSpace(opts.OffloadS3SSE) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-sse is set")
		}
		if strings.TrimSpace(opts.OffloadS3KMSKeyID) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-kms-key-id is set")
		}
		if strings.TrimSpace(opts.OffloadS3StorageClass) != "" {
			return fmt.Errorf("-offload-s3-bucket is required when -offload-s3-storage-class is set")
		}
	}
	if gcsBucket == "" {
		if strings.TrimSpace(opts.OffloadGCSPrefix) != "" {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-prefix is set")
		}
		if strings.TrimSpace(opts.OffloadGCSCredentials) != "" {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-credentials is set")
		}
		if opts.OffloadGCSMetadataAuth {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-metadata-auth is set")
		}
		if strings.TrimSpace(opts.OffloadGCSEndpoint) != "" {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-endpoint is set")
		}
		if strings.TrimSpace(opts.OffloadGCSKMSKey) != "" {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-kms-key is set")
		}
		if strings.TrimSpace(opts.OffloadGCSStorageClass) != "" {
			return fmt.Errorf("-offload-gcs-bucket is required when -offload-gcs-storage-class is set")
		}
	}

	if opts.OffloadRestore && backends == 0 {
		return fmt.Errorf("-offload-restore requires an offload backend (-offload-dir, -offload-s3-bucket, or -offload-gcs-bucket)")
	}
	if opts.OffloadPruneRemote && backends == 0 {
		return fmt.Errorf("-offload-prune-remote requires an offload backend (-offload-dir, -offload-s3-bucket, or -offload-gcs-bucket)")
	}
	return nil
}

// buildOffloadBackend constructs the configured offload backend, or
// (nil, nil) when offload is disabled. S3 credentials are read from
// CORKSCREWDB_OFFLOAD_S3_ACCESS_KEY_ID /
// CORKSCREWDB_OFFLOAD_S3_SECRET_ACCESS_KEY /
// CORKSCREWDB_OFFLOAD_S3_SESSION_TOKEN (pair validated by the backend);
// with no credentials the S3 backend talks unsigned to compatible
// stores (MinIO/LocalStack/fakes). GCS auth is the credentials file
// (-offload-gcs-credentials), the metadata server
// (-offload-gcs-metadata-auth), or unsigned for emulators.
func buildOffloadBackend(opts serverOpts) (offload.Backend, error) {
	if err := validateOffloadFlags(opts); err != nil {
		return nil, err
	}
	switch {
	case strings.TrimSpace(opts.OffloadDir) != "":
		return offload.NewFSBackend(strings.TrimSpace(opts.OffloadDir)), nil
	case strings.TrimSpace(opts.OffloadS3Bucket) != "":
		backend, err := offload.NewS3Backend(offload.S3Config{
			Bucket:               strings.TrimSpace(opts.OffloadS3Bucket),
			Region:               strings.TrimSpace(opts.OffloadS3Region),
			Endpoint:             strings.TrimSpace(opts.OffloadS3Endpoint),
			Prefix:               strings.TrimSpace(opts.OffloadS3Prefix),
			ForcePathStyle:       opts.OffloadS3PathStyle,
			ServerSideEncryption: strings.TrimSpace(opts.OffloadS3SSE),
			SSEKMSKeyID:          strings.TrimSpace(opts.OffloadS3KMSKeyID),
			StorageClass:         strings.TrimSpace(opts.OffloadS3StorageClass),
			AccessKeyID:          strings.TrimSpace(os.Getenv("CORKSCREWDB_OFFLOAD_S3_ACCESS_KEY_ID")),
			SecretAccessKey:      strings.TrimSpace(os.Getenv("CORKSCREWDB_OFFLOAD_S3_SECRET_ACCESS_KEY")),
			SessionToken:         strings.TrimSpace(os.Getenv("CORKSCREWDB_OFFLOAD_S3_SESSION_TOKEN")),
		})
		if err != nil {
			return nil, fmt.Errorf("offload s3: %w", err)
		}
		return backend, nil
	case strings.TrimSpace(opts.OffloadGCSBucket) != "":
		backend, err := offload.NewGCSBackend(offload.GCSConfig{
			Bucket:            strings.TrimSpace(opts.OffloadGCSBucket),
			Prefix:            strings.TrimSpace(opts.OffloadGCSPrefix),
			Endpoint:          strings.TrimSpace(opts.OffloadGCSEndpoint),
			CredentialsFile:   strings.TrimSpace(opts.OffloadGCSCredentials),
			UseMetadataServer: opts.OffloadGCSMetadataAuth,
			KMSKeyName:        strings.TrimSpace(opts.OffloadGCSKMSKey),
			StorageClass:      strings.TrimSpace(opts.OffloadGCSStorageClass),
		})
		if err != nil {
			return nil, fmt.Errorf("offload gcs: %w", err)
		}
		return backend, nil
	default:
		return nil, nil
	}
}

// offloadBackendDescription renders the configured backend for logs.
func offloadBackendDescription(opts serverOpts) string {
	switch {
	case strings.TrimSpace(opts.OffloadDir) != "":
		return strings.TrimSpace(opts.OffloadDir)
	case strings.TrimSpace(opts.OffloadS3Bucket) != "":
		loc := "s3://" + strings.TrimSpace(opts.OffloadS3Bucket)
		if prefix := strings.Trim(strings.TrimSpace(opts.OffloadS3Prefix), "/"); prefix != "" {
			loc += "/" + prefix
		}
		return loc
	case strings.TrimSpace(opts.OffloadGCSBucket) != "":
		loc := "gs://" + strings.TrimSpace(opts.OffloadGCSBucket)
		if prefix := strings.Trim(strings.TrimSpace(opts.OffloadGCSPrefix), "/"); prefix != "" {
			loc += "/" + prefix
		}
		return loc
	default:
		return ""
	}
}

// isEmptyDir reports whether dir has no entries. A missing dir counts
// as empty (Restore creates it); other errors are returned.
func isEmptyDir(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}

// restoreOffloadIfEmpty restores the database from backend into
// opts.DataDir when -offload-restore is set and the data dir is empty.
// A non-empty data dir is left untouched, so restarts with local data
// never overwrite it from cold storage. It must run before Open.
func restoreOffloadIfEmpty(ctx context.Context, opts serverOpts, backend offload.Backend) error {
	if !opts.OffloadRestore {
		return nil
	}
	if backend == nil {
		return fmt.Errorf("-offload-restore requires an offload backend (-offload-dir, -offload-s3-bucket, or -offload-gcs-bucket)")
	}
	dataDir := strings.TrimSpace(opts.DataDir)
	if dataDir == "" {
		return fmt.Errorf("-offload-restore requires a data dir (-data)")
	}
	empty, err := isEmptyDir(dataDir)
	if err != nil {
		return fmt.Errorf("offload restore: stat data dir: %w", err)
	}
	if !empty {
		return nil
	}
	log.Printf("corkscrewdb: offload restore enabled → %s into empty data dir %s", offloadBackendDescription(opts), dataDir)
	if err := offload.Restore(ctx, backend, dataDir); err != nil {
		return fmt.Errorf("offload restore: %w", err)
	}
	return nil
}

// splitAndTrim splits s by sep, trims whitespace on each item, and drops empties.
func splitAndTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseEnvInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func parseEnvBool(key string) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return false
	}
	v, err := strconv.ParseBool(raw)
	return err == nil && v
}

func parseEnvDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return v
}

// parseWALSyncMode maps the -wal-sync-mode flag value to a DB WAL sync
// mode. "" and "every" select the durable default (fsync per commit);
// "on-rotate" fsyncs only on segment rotation and close.
func parseWALSyncMode(s string) (corkscrewdb.WALSyncMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "every", "sync-every":
		return corkscrewdb.WALSyncEvery, nil
	case "on-rotate", "sync-on-rotate":
		return corkscrewdb.WALSyncOnRotate, nil
	default:
		return 0, fmt.Errorf("-wal-sync-mode %q is invalid: want \"every\" or \"on-rotate\"", s)
	}
}

func main() {
	var (
		dataDir              = flag.String("data", "./corkscrewdb-data", "database directory")
		addr                 = flag.String("addr", "0.0.0.0:4040", "listen address")
		token                = flag.String("token", "", "auth token (empty = no auth)")
		peers                = flag.String("peers", "", "comma-separated peer addresses")
		bitWidth             = flag.Int("bit-width", 2, "default quantization bit width")
		offloadDir           = flag.String("offload-dir", os.Getenv("CORKSCREWDB_OFFLOAD_DIR"), "local directory for cold storage offload (empty = disabled; or CORKSCREWDB_OFFLOAD_DIR)")
		offloadS3Bucket      = flag.String("offload-s3-bucket", os.Getenv("CORKSCREWDB_OFFLOAD_S3_BUCKET"), "S3 bucket for cold storage offload (or CORKSCREWDB_OFFLOAD_S3_BUCKET)")
		offloadS3Region      = flag.String("offload-s3-region", os.Getenv("CORKSCREWDB_OFFLOAD_S3_REGION"), "S3 region for offload (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_REGION)")
		offloadS3Endpoint    = flag.String("offload-s3-endpoint", os.Getenv("CORKSCREWDB_OFFLOAD_S3_ENDPOINT"), "custom S3 endpoint URL for offload (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_ENDPOINT)")
		offloadS3Prefix      = flag.String("offload-s3-prefix", os.Getenv("CORKSCREWDB_OFFLOAD_S3_PREFIX"), "key prefix for S3 offload objects (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_PREFIX)")
		offloadS3PathStyle   = flag.Bool("offload-s3-path-style", parseEnvBool("CORKSCREWDB_OFFLOAD_S3_PATH_STYLE"), "use path-style addressing for S3 offload (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_PATH_STYLE)")
		offloadS3SSE         = flag.String("offload-s3-sse", os.Getenv("CORKSCREWDB_OFFLOAD_S3_SSE"), "server-side encryption mode for S3 offload, e.g. AES256 or aws:kms (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_SSE)")
		offloadS3KMSKeyID    = flag.String("offload-s3-kms-key-id", os.Getenv("CORKSCREWDB_OFFLOAD_S3_KMS_KEY_ID"), "KMS key ID for S3 offload SSE (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_KMS_KEY_ID)")
		offloadS3Storage     = flag.String("offload-s3-storage-class", os.Getenv("CORKSCREWDB_OFFLOAD_S3_STORAGE_CLASS"), "storage class for S3 offload objects, e.g. STANDARD_IA (requires -offload-s3-bucket; or CORKSCREWDB_OFFLOAD_S3_STORAGE_CLASS)")
		offloadGCSBucket     = flag.String("offload-gcs-bucket", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_BUCKET"), "GCS bucket for cold storage offload (or CORKSCREWDB_OFFLOAD_GCS_BUCKET)")
		offloadGCSPrefix     = flag.String("offload-gcs-prefix", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_PREFIX"), "key prefix for GCS offload objects (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_PREFIX)")
		offloadGCSCreds      = flag.String("offload-gcs-credentials", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_CREDENTIALS"), "service-account credentials file for GCS offload (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_CREDENTIALS)")
		offloadGCSMetadata   = flag.Bool("offload-gcs-metadata-auth", parseEnvBool("CORKSCREWDB_OFFLOAD_GCS_METADATA_AUTH"), "use GCE/GKE metadata server auth for GCS offload (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_METADATA_AUTH)")
		offloadGCSEndpoint   = flag.String("offload-gcs-endpoint", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_ENDPOINT"), "custom GCS endpoint URL for offload (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_ENDPOINT)")
		offloadGCSKMSKey     = flag.String("offload-gcs-kms-key", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_KMS_KEY"), "CMEK KMS key name for GCS offload (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_KMS_KEY)")
		offloadGCSStorage    = flag.String("offload-gcs-storage-class", os.Getenv("CORKSCREWDB_OFFLOAD_GCS_STORAGE_CLASS"), "storage class for GCS offload objects, e.g. NEARLINE (requires -offload-gcs-bucket; or CORKSCREWDB_OFFLOAD_GCS_STORAGE_CLASS)")
		offloadPruneRemote   = flag.Bool("offload-prune-remote", parseEnvBool("CORKSCREWDB_OFFLOAD_PRUNE_REMOTE"), "delete superseded remote offload objects after each successful push (requires an offload backend; or CORKSCREWDB_OFFLOAD_PRUNE_REMOTE)")
		offloadRestore       = flag.Bool("offload-restore", parseEnvBool("CORKSCREWDB_OFFLOAD_RESTORE"), "restore data from the offload backend on boot when the data dir is empty (or CORKSCREWDB_OFFLOAD_RESTORE)")
		eosArtifact          = flag.String("eos-artifact", os.Getenv("CORKSCREWDB_EOS_ARTIFACT"), "Eos embedding artifact path for the provider (or CORKSCREWDB_EOS_ARTIFACT)")
		eosProviderID        = flag.String("eos-provider-id", os.Getenv("CORKSCREWDB_EOS_PROVIDER_ID"), "provider ID/alias override for Eos embedder (or CORKSCREWDB_EOS_PROVIDER_ID)")
		eosModel             = flag.String("eos-model", os.Getenv("CORKSCREWDB_EOS_MODEL"), "curated Eos catalog alias (e.g. eos-embed-omni-mini-3l-q8; or CORKSCREWDB_EOS_MODEL)")
		eosModelsDir         = flag.String("eos-models-dir", os.Getenv("CORKSCREWDB_EOS_MODELS_DIR"), "local Eos models directory (defaults to $EOS_MODELS_DIR / ~/.eos/models)")
		eosOutputDim         = flag.Int("eos-output-dim", parseEnvInt("CORKSCREWDB_EOS_OUTPUT_DIM", 0), "Matryoshka output dimension truncation for Eos embedder (0 = full model dim)")
		eosMaxLength         = flag.Int("eos-max-length", parseEnvInt("CORKSCREWDB_EOS_MAX_LENGTH", 0), "max sequence length override for tokenized Eos embedders")
		eosBatchSize         = flag.Int("eos-batch-size", parseEnvInt("CORKSCREWDB_EOS_BATCH_SIZE", 0), "internal batch chunk size override for Eos embedders")
		eosHostOnly          = flag.Bool("eos-host-only", parseEnvBool("CORKSCREWDB_EOS_HOST_ONLY"), "force CPU host execution for Eos embedders")
		eosDecoderArtifact   = flag.String("eos-decoder-artifact", os.Getenv("CORKSCREWDB_EOS_DECODER_ARTIFACT"), "sealed Eos causal decoder LM .mll path (e.g. Qwen3 embedder)")
		eosQueryInstruction  = flag.String("eos-query-instruction", os.Getenv("CORKSCREWDB_EOS_QUERY_INSTRUCTION"), "retrieval query instruction for Eos decoder embedders")
		eosReranker          = flag.String("eos-reranker", os.Getenv("CORKSCREWDB_EOS_RERANKER"), "sealed Eos BERT cross-encoder reranker .mll path")
		replicateFrom        = flag.String("replicate-from", "", "gRPC address of a primary to follow (empty = primary mode)")
		replicateCollections = flag.String("replicate-collections", "", "comma-separated collection names to replicate (required with -replicate-from)")
		walSyncMode          = flag.String("wal-sync-mode", os.Getenv("CORKSCREWDB_WAL_SYNC_MODE"), "WAL fsync mode: every (default) or on-rotate (or CORKSCREWDB_WAL_SYNC_MODE)")
		checkpointInterval   = flag.Duration("checkpoint-interval", parseEnvDuration("CORKSCREWDB_CHECKPOINT_INTERVAL", 0), "background auto-checkpoint interval (0 = disabled; or CORKSCREWDB_CHECKPOINT_INTERVAL)")
		replicaMaxEntries    = flag.Int("replica-max-entries", parseEnvInt("CORKSCREWDB_REPLICA_MAX_ENTRIES", 0), "max replication entries retained per collection (0 = unlimited; or CORKSCREWDB_REPLICA_MAX_ENTRIES)")
	)
	flag.Parse()

	if err := validateReplicationFlags(*replicateFrom, *replicateCollections); err != nil {
		log.Fatalf("corkscrewdb: %v", err)
	}
	if err := validateOffloadFlags(serverOpts{
		OffloadDir:             *offloadDir,
		OffloadS3Bucket:        *offloadS3Bucket,
		OffloadS3Region:        *offloadS3Region,
		OffloadS3Endpoint:      *offloadS3Endpoint,
		OffloadS3Prefix:        *offloadS3Prefix,
		OffloadS3PathStyle:     *offloadS3PathStyle,
		OffloadS3SSE:           *offloadS3SSE,
		OffloadS3KMSKeyID:      *offloadS3KMSKeyID,
		OffloadS3StorageClass:  *offloadS3Storage,
		OffloadGCSBucket:       *offloadGCSBucket,
		OffloadGCSPrefix:       *offloadGCSPrefix,
		OffloadGCSCredentials:  *offloadGCSCreds,
		OffloadGCSMetadataAuth: *offloadGCSMetadata,
		OffloadGCSEndpoint:     *offloadGCSEndpoint,
		OffloadGCSKMSKey:       *offloadGCSKMSKey,
		OffloadGCSStorageClass: *offloadGCSStorage,
		OffloadPruneRemote:     *offloadPruneRemote,
		OffloadRestore:         *offloadRestore,
	}); err != nil {
		log.Fatalf("corkscrewdb: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("corkscrewdb: shutting down on %s", sig)
		cancel()
	}()

	opts := serverOpts{
		DataDir:                *dataDir,
		Addr:                   *addr,
		Token:                  *token,
		Peers:                  *peers,
		BitWidth:               *bitWidth,
		OffloadDir:             *offloadDir,
		OffloadS3Bucket:        *offloadS3Bucket,
		OffloadS3Region:        *offloadS3Region,
		OffloadS3Endpoint:      *offloadS3Endpoint,
		OffloadS3Prefix:        *offloadS3Prefix,
		OffloadS3PathStyle:     *offloadS3PathStyle,
		OffloadGCSBucket:       *offloadGCSBucket,
		OffloadGCSPrefix:       *offloadGCSPrefix,
		OffloadGCSCredentials:  *offloadGCSCreds,
		OffloadGCSMetadataAuth: *offloadGCSMetadata,
		OffloadGCSEndpoint:     *offloadGCSEndpoint,
		OffloadS3SSE:           *offloadS3SSE,
		OffloadS3KMSKeyID:      *offloadS3KMSKeyID,
		OffloadS3StorageClass:  *offloadS3Storage,
		OffloadGCSKMSKey:       *offloadGCSKMSKey,
		OffloadGCSStorageClass: *offloadGCSStorage,
		OffloadPruneRemote:     *offloadPruneRemote,
		OffloadRestore:         *offloadRestore,
		WALSyncMode:            *walSyncMode,
		CheckpointInterval:     *checkpointInterval,
		ReplicaMaxEntries:      *replicaMaxEntries,
		EosArtifact:            *eosArtifact,
		EosProviderID:          *eosProviderID,
		EosModel:               *eosModel,
		EosModelsDir:           *eosModelsDir,
		EosOutputDim:           *eosOutputDim,
		EosMaxLength:           *eosMaxLength,
		EosBatchSize:           *eosBatchSize,
		EosHostOnly:            *eosHostOnly,
		EosDecoderArtifact:     *eosDecoderArtifact,
		EosQueryInstruction:    *eosQueryInstruction,
		EosReranker:            *eosReranker,
		ReplicateFrom:          *replicateFrom,
		ReplicateCollections:   *replicateCollections,
	}
	if err := runServer(ctx, opts); err != nil {
		log.Fatalf("corkscrewdb: %v", err)
	}
}

// closeDBAndPushOffload stops the periodic offload loop, closes the DB,
// and only then runs a final offload push. The push must come after
// Close: closing the DB persists the final snapshot and seals the
// active WAL segment, and the final shutdown snapshot is uploaded to
// the offload backend only if it exists at push time. It returns the
// DB close error (if any).
func closeDBAndPushOffload(mgr *offload.Manager, db *corkscrewdb.DB) error {
	if mgr != nil {
		mgr.Stop()
	}
	err := db.Close()
	if mgr != nil {
		if pushErr := mgr.PushNow(); pushErr != nil {
			log.Printf("corkscrewdb: final offload: %v", pushErr)
		}
	}
	return err
}

// runServer boots the corkscrewdb server with the given options and blocks
// until ctx is canceled or the underlying db.Serve call returns. It handles
// offload startup, optional replication-follower wiring, and clean teardown.
func runServer(ctx context.Context, opts serverOpts) error {
	if err := validateReplicationFlags(opts.ReplicateFrom, opts.ReplicateCollections); err != nil {
		return err
	}
	if err := validateOffloadFlags(opts); err != nil {
		return err
	}
	if opts.CheckpointInterval < 0 {
		return fmt.Errorf("-checkpoint-interval must not be negative: %s", opts.CheckpointInterval)
	}
	if opts.ReplicaMaxEntries < 0 {
		return fmt.Errorf("-replica-max-entries must not be negative: %d", opts.ReplicaMaxEntries)
	}
	walSyncMode, err := parseWALSyncMode(opts.WALSyncMode)
	if err != nil {
		return err
	}
	// Build (but do not start) the offload backend up front: restore runs
	// before Open below, while the periodic Manager starts after it.
	offloadBackend, err := buildOffloadBackend(opts)
	if err != nil {
		return err
	}

	dbOpts := []corkscrewdb.Option{
		corkscrewdb.WithWALSegmentSize(8 << 20),
		corkscrewdb.WithWALSyncMode(walSyncMode),
	}
	if opts.CheckpointInterval > 0 {
		dbOpts = append(dbOpts, corkscrewdb.WithCheckpointInterval(opts.CheckpointInterval))
	}
	if opts.ReplicaMaxEntries > 0 {
		dbOpts = append(dbOpts, corkscrewdb.WithReplicationMaxEntries(opts.ReplicaMaxEntries))
	}
	if opts.BitWidth > 0 {
		dbOpts = append(dbOpts, corkscrewdb.WithDefaultBitWidth(opts.BitWidth))
	}
	provider, err := loadServerProvider(opts)
	if err != nil {
		return err
	}
	if provider != nil {
		dbOpts = append(dbOpts, corkscrewdb.WithProvider(provider))
	}
	var reranker *corkscrewdb.EosCrossEncoderReranker
	if rPath := strings.TrimSpace(opts.EosReranker); rPath != "" {
		reranker, err = corkscrewdb.OpenEosCrossEncoderReranker(rPath)
		if err != nil {
			if provider != nil {
				_ = provider.Close()
			}
			return fmt.Errorf("load Eos reranker %q: %w", rPath, err)
		}
		dbOpts = append(dbOpts, corkscrewdb.WithReranker(reranker))
	}
	if opts.Token != "" {
		dbOpts = append(dbOpts, corkscrewdb.WithToken(opts.Token))
	}
	if cleaned := splitAndTrim(opts.Peers, ","); len(cleaned) > 0 {
		dbOpts = append(dbOpts, corkscrewdb.WithPeers(cleaned...))
	}

	// Restore-on-empty must precede Open so the restored files are the
	// database Open replays.
	if err := restoreOffloadIfEmpty(ctx, opts, offloadBackend); err != nil {
		if reranker != nil {
			_ = reranker.Close()
		}
		if provider != nil {
			_ = provider.Close()
		}
		return err
	}

	db, err := corkscrewdb.Open(opts.DataDir, dbOpts...)
	if err != nil {
		if reranker != nil {
			_ = reranker.Close()
		}
		if provider != nil {
			_ = provider.Close()
		}
		return fmt.Errorf("open: %w", err)
	}
	if reranker != nil {
		defer func() { _ = reranker.Close() }()
	}

	var offloadMgr *offload.Manager
	if offloadBackend != nil {
		offloadMgr, err = offload.NewManager(offload.Config{
			Backend:     offloadBackend,
			DBPath:      opts.DataDir,
			PruneRemote: opts.OffloadPruneRemote,
		})
		if err != nil {
			_ = db.Close()
			if provider != nil {
				_ = provider.Close()
			}
			return fmt.Errorf("offload: %w", err)
		}
		offloadMgr.Start()
		log.Printf("corkscrewdb: offload enabled → %s", offloadBackendDescription(opts))
	}

	var (
		remote    *corkscrewdb.DB
		followers []*replica.Follower
	)
	if opts.ReplicateFrom != "" {
		remote, followers, err = startReplicationFollowers(ctx, db, opts)
		if err != nil {
			_ = closeDBAndPushOffload(offloadMgr, db)
			return err
		}
	}

	listener, err := net.Listen("tcp", opts.Addr)
	if err != nil {
		for _, f := range followers {
			f.Stop()
		}
		if remote != nil {
			_ = remote.Close()
		}
		_ = closeDBAndPushOffload(offloadMgr, db)
		return fmt.Errorf("listen: %w", err)
	}

	if opts.ReadyCh != nil {
		select {
		case opts.ReadyCh <- listener.Addr():
		case <-ctx.Done():
			_ = listener.Close()
			for _, f := range followers {
				f.Stop()
			}
			if remote != nil {
				_ = remote.Close()
			}
			_ = closeDBAndPushOffload(offloadMgr, db)
			return ctx.Err()
		}
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- db.ServeContext(ctx, listener)
	}()

	info, _ := db.RemoteInfo()
	fmt.Fprintf(os.Stderr, "corkscrewdb %s listening on %s (data=%s, embedder=%s/%d, default-bit-width=%d)\n",
		corkscrewdb.PackageVersion, listener.Addr(), opts.DataDir, info.Embedding.ID, info.Embedding.Dim, db.DefaultBitWidth())

	var serveErr error
	select {
	case <-ctx.Done():
		serveErr = <-doneCh
		_ = listener.Close()
	case serveErr = <-doneCh:
		_ = listener.Close()
	}

	for _, f := range followers {
		f.Stop()
	}
	if remote != nil {
		if err := remote.Close(); err != nil {
			log.Printf("corkscrewdb: close replication client: %v", err)
		}
	}

	var errs []error
	if serveErr != nil {
		errs = append(errs, fmt.Errorf("serve: %w", serveErr))
	}
	// Final offload push runs inside closeDBAndPushOffload AFTER
	// db.Close(), so the shutdown snapshot sealed by Close is uploaded.
	if err := closeDBAndPushOffload(offloadMgr, db); err != nil {
		errs = append(errs, fmt.Errorf("close: %w", err))
	}
	return errors.Join(errs...)
}

const defaultEosProviderAlias = "corkscrewdb-default-embedder"

func loadServerProvider(opts serverOpts) (corkscrewdb.EmbeddingProvider, error) {
	artifact := strings.TrimSpace(opts.EosArtifact)
	model := strings.TrimSpace(opts.EosModel)
	decoder := strings.TrimSpace(opts.EosDecoderArtifact)

	sources := 0
	for _, s := range []string{artifact, model, decoder} {
		if s != "" {
			sources++
		}
	}
	if sources == 0 {
		if strings.TrimSpace(opts.EosModelsDir) != "" {
			return nil, fmt.Errorf("-eos-models-dir requires -eos-model")
		}
		if strings.TrimSpace(opts.EosQueryInstruction) != "" {
			return nil, fmt.Errorf("-eos-query-instruction requires -eos-decoder-artifact")
		}
		if strings.TrimSpace(opts.EosProviderID) != "" || opts.EosOutputDim != 0 || opts.EosMaxLength != 0 || opts.EosBatchSize != 0 || opts.EosHostOnly {
			return nil, fmt.Errorf("-eos-provider-id/-eos-output-dim/-eos-max-length/-eos-batch-size/-eos-host-only require -eos-artifact, -eos-model, or -eos-decoder-artifact")
		}
		return nil, nil
	}
	if sources > 1 {
		return nil, fmt.Errorf("specify at most one of -eos-artifact, -eos-model, or -eos-decoder-artifact")
	}
	if decoder == "" && strings.TrimSpace(opts.EosQueryInstruction) != "" {
		return nil, fmt.Errorf("-eos-query-instruction is only supported with -eos-decoder-artifact")
	}
	if model == "" && strings.TrimSpace(opts.EosModelsDir) != "" {
		return nil, fmt.Errorf("-eos-models-dir is only supported with -eos-model")
	}

	eosOpts := make([]corkscrewdb.EosEmbedderOption, 0, 6)
	if providerID := strings.TrimSpace(opts.EosProviderID); providerID != "" {
		eosOpts = append(eosOpts, corkscrewdb.WithEosProviderID(providerID))
	}
	if opts.EosOutputDim != 0 {
		eosOpts = append(eosOpts, corkscrewdb.WithOutputDim(opts.EosOutputDim))
	}
	if opts.EosMaxLength != 0 {
		eosOpts = append(eosOpts, corkscrewdb.WithEosMaxLength(opts.EosMaxLength))
	}
	if opts.EosBatchSize != 0 {
		eosOpts = append(eosOpts, corkscrewdb.WithEosBatchSize(opts.EosBatchSize))
	}
	if opts.EosHostOnly {
		eosOpts = append(eosOpts, corkscrewdb.WithEosHostOnly())
	}

	if decoder != "" {
		if instr := strings.TrimSpace(opts.EosQueryInstruction); instr != "" {
			eosOpts = append(eosOpts, corkscrewdb.WithEosDecoderQueryInstruction(instr))
		}
		provider, err := corkscrewdb.OpenEosDecoderEmbedderProvider(decoder, eosOpts...)
		if err != nil {
			return nil, fmt.Errorf("load Eos decoder provider %q: %w", decoder, err)
		}
		return provider, nil
	}
	if model != "" {
		provider, err := corkscrewdb.OpenEosCatalogProvider(model, strings.TrimSpace(opts.EosModelsDir), eosOpts...)
		if err != nil {
			return nil, fmt.Errorf("load Eos catalog model %q: %w", model, err)
		}
		return provider, nil
	}

	if strings.HasSuffix(strings.ToLower(artifact), ".omni") {
		provider, err := corkscrewdb.OpenEosOmniProvider(artifact, eosOpts...)
		if err != nil {
			return nil, fmt.Errorf("load Eos omni provider %q: %w", artifact, err)
		}
		return provider, nil
	}
	if corkscrewdb.IsUnifiedEosEmbedderMLL(artifact) {
		provider, err := corkscrewdb.OpenEosEmbedderProvider(artifact, eosOpts...)
		if err != nil {
			return nil, fmt.Errorf("load Eos provider %q: %w", artifact, err)
		}
		return provider, nil
	}
	if opts.EosOutputDim != 0 || opts.EosMaxLength != 0 || opts.EosBatchSize != 0 || opts.EosHostOnly {
		return nil, fmt.Errorf("-eos-output-dim/-eos-max-length/-eos-batch-size/-eos-host-only are only supported with unified Eos .mll packages (-eos-model, -eos-decoder-artifact, or unified -eos-artifact)")
	}
	providerID := strings.TrimSpace(opts.EosProviderID)
	if providerID == "" {
		providerID = defaultEosProviderAlias
	}
	provider, err := corkscrewdb.LoadEosProviderWithID(providerID, artifact)
	if err != nil {
		return nil, fmt.Errorf("load Eos provider %q: %w", artifact, err)
	}
	return provider, nil
}

// replicationStartupTimeout bounds how long the connect + catch-up phase
// is allowed to take before startReplicationFollowers gives up. The
// parent context can still cancel earlier; this is just a ceiling so
// startup does not hang if the primary is wedged.
const replicationStartupTimeout = 30 * time.Second

// dedupeCollections returns the slice unchanged iff every entry is unique,
// otherwise an error naming the first duplicate. Duplicates would otherwise
// silently create two followers for the same collection and double the
// primary's replication load.
func dedupeCollections(names []string) ([]string, error) {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			return nil, fmt.Errorf("duplicate replicate collection %q", name)
		}
		seen[name] = struct{}{}
	}
	return names, nil
}

// startReplicationFollowers connects to the configured primary, builds one
// Follower per replicated collection backed by a shared DBApplier, catches
// each one up, and starts its streaming loop. Connect + catch-up are
// bounded by replicationStartupTimeout and honor ctx cancellation so a
// wedged primary does not block shutdown indefinitely.
func startReplicationFollowers(ctx context.Context, db *corkscrewdb.DB, opts serverOpts) (*corkscrewdb.DB, []*replica.Follower, error) {
	collections, err := dedupeCollections(splitAndTrim(opts.ReplicateCollections, ","))
	if err != nil {
		return nil, nil, err
	}

	startupCtx, cancel := context.WithTimeout(ctx, replicationStartupTimeout)
	defer cancel()

	remote, err := connectPrimary(startupCtx, opts)
	if err != nil {
		return nil, nil, err
	}

	puller, err := corkscrewdb.NewRPCPuller(remote)
	if err != nil {
		_ = remote.Close()
		return nil, nil, fmt.Errorf("rpc puller: %w", err)
	}

	// One applier is shared across every per-collection Follower.
	// DBApplier is stateless (it routes through db.Collection, which
	// locks per collection) and the RPC puller rides a single gRPC
	// ClientConn (safe for concurrent calls), so distinct collections
	// (deduped above) can safely catch up in parallel below.
	applier, err := corkscrewdb.NewDBApplier(db)
	if err != nil {
		_ = remote.Close()
		return nil, nil, fmt.Errorf("db applier: %w", err)
	}

	// Preallocate so followers[i] lines up with collections[i] for the
	// parallel catch-up; slots stay nil until constructed.
	followers := make([]*replica.Follower, len(collections))
	cleanup := func() {
		for _, prev := range followers {
			if prev != nil {
				prev.Stop() // no-op for followers never Started
			}
		}
		_ = remote.Close()
	}

	for i, name := range collections {
		if err := startupCtx.Err(); err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("replication startup canceled: %w", err)
		}
		f, err := replica.NewFollower(replica.FollowerConfig{
			Collection: name,
			Applier:    applier,
			Puller:     puller,
			Interval:   500 * time.Millisecond,
		})
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("new follower %q: %w", name, err)
		}
		followers[i] = f
	}

	// Catch up all collections concurrently instead of serially: with N
	// collections the startup latency is the slowest snapshot pull, not
	// the sum of them. Errors are indexed by collection so the first
	// failure (in flag order, deterministic) is reported.
	catchErrs := make([]error, len(collections))
	var wg sync.WaitGroup
	for i, f := range followers {
		wg.Add(1)
		go func(i int, f *replica.Follower) {
			defer wg.Done()
			if err := catchUpWithContext(startupCtx, f, opts.Token); err != nil {
				catchErrs[i] = fmt.Errorf("catchup %q: %w", collections[i], err)
			}
		}(i, f)
	}
	wg.Wait()
	for _, err := range catchErrs {
		if err != nil {
			cleanup()
			return nil, nil, err
		}
	}

	// Start only after every catch-up succeeded, preserving the
	// original all-or-nothing startup invariant.
	for _, f := range followers {
		f.Start()
	}
	return remote, followers, nil
}

// connectPrimary dials the configured primary with ctx-aware cancellation.
// corkscrewdb.Connect does not currently accept a context, so we drive the
// dial from a goroutine and race its completion against ctx.Done.
func connectPrimary(ctx context.Context, opts serverOpts) (*corkscrewdb.DB, error) {
	remoteOpts := []corkscrewdb.Option{}
	if opts.Token != "" {
		remoteOpts = append(remoteOpts, corkscrewdb.WithToken(opts.Token))
	}
	type result struct {
		db  *corkscrewdb.DB
		err error
	}
	doneCh := make(chan result, 1)
	go func() {
		db, err := corkscrewdb.Connect(opts.ReplicateFrom, remoteOpts...)
		doneCh <- result{db: db, err: err}
	}()
	select {
	case r := <-doneCh:
		if r.err != nil {
			return nil, fmt.Errorf("connect primary: %w", r.err)
		}
		// Re-check ctx: Connect may have returned after cancellation.
		if err := ctx.Err(); err != nil {
			_ = r.db.Close()
			return nil, fmt.Errorf("connect primary canceled: %w", err)
		}
		return r.db, nil
	case <-ctx.Done():
		// Let the orphan Connect goroutine finish in the background and
		// close whatever connection it eventually produces so we do not
		// leak a gRPC conn.
		go func() {
			r := <-doneCh
			if r.db != nil {
				_ = r.db.Close()
			}
		}()
		return nil, fmt.Errorf("connect primary canceled: %w", ctx.Err())
	}
}

// catchUpWithContext runs Follower.CatchUp in a goroutine so it can be
// canceled via ctx. Follower.CatchUp does not accept a context itself, so
// the caller can abandon the wait while CatchUp continues in the
// background; the caller stops the follower on cleanup.
func catchUpWithContext(ctx context.Context, f *replica.Follower, token string) error {
	doneCh := make(chan error, 1)
	go func() { doneCh <- f.CatchUp(token) }()
	select {
	case err := <-doneCh:
		return err
	case <-ctx.Done():
		// Let the orphan CatchUp goroutine finish in the background; the
		// caller will Stop() the follower on cleanup, which drains its
		// own loop state.
		go func() { <-doneCh }()
		return ctx.Err()
	}
}
