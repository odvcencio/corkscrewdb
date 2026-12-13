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
	"syscall"
	"time"

	"m31labs.dev/corkscrewdb"
	"m31labs.dev/corkscrewdb/offload"
	"m31labs.dev/corkscrewdb/replica"
)

// serverOpts bundles every configuration knob the corkscrewdb binary exposes.
// It lets runServer be called directly from tests without shelling out.
type serverOpts struct {
	DataDir              string
	Addr                 string
	Token                string
	Peers                string
	BitWidth             int
	OffloadDir           string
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

func main() {
	var (
		dataDir              = flag.String("data", "./corkscrewdb-data", "database directory")
		addr                 = flag.String("addr", "0.0.0.0:4040", "listen address")
		token                = flag.String("token", "", "auth token (empty = no auth)")
		peers                = flag.String("peers", "", "comma-separated peer addresses")
		bitWidth             = flag.Int("bit-width", 2, "default quantization bit width")
		offloadDir           = flag.String("offload-dir", "", "local directory for cold storage offload (empty = disabled)")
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
	)
	flag.Parse()

	if err := validateReplicationFlags(*replicateFrom, *replicateCollections); err != nil {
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
		DataDir:              *dataDir,
		Addr:                 *addr,
		Token:                *token,
		Peers:                *peers,
		BitWidth:             *bitWidth,
		OffloadDir:           *offloadDir,
		EosArtifact:          *eosArtifact,
		EosProviderID:        *eosProviderID,
		EosModel:             *eosModel,
		EosModelsDir:         *eosModelsDir,
		EosOutputDim:         *eosOutputDim,
		EosMaxLength:         *eosMaxLength,
		EosBatchSize:         *eosBatchSize,
		EosHostOnly:          *eosHostOnly,
		EosDecoderArtifact:   *eosDecoderArtifact,
		EosQueryInstruction:  *eosQueryInstruction,
		EosReranker:          *eosReranker,
		ReplicateFrom:        *replicateFrom,
		ReplicateCollections: *replicateCollections,
	}
	if err := runServer(ctx, opts); err != nil {
		log.Fatalf("corkscrewdb: %v", err)
	}
}

// runServer boots the corkscrewdb server with the given options and blocks
// until ctx is canceled or the underlying db.Serve call returns. It handles
// offload startup, optional replication-follower wiring, and clean teardown.
func runServer(ctx context.Context, opts serverOpts) error {
	if err := validateReplicationFlags(opts.ReplicateFrom, opts.ReplicateCollections); err != nil {
		return err
	}

	dbOpts := []corkscrewdb.Option{
		corkscrewdb.WithWALSegmentSize(8 << 20),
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
	if opts.OffloadDir != "" {
		offloadMgr, err = offload.NewManager(offload.Config{
			Backend: offload.NewFSBackend(opts.OffloadDir),
			DBPath:  opts.DataDir,
		})
		if err != nil {
			_ = db.Close()
			return fmt.Errorf("offload: %w", err)
		}
		offloadMgr.Start()
		log.Printf("corkscrewdb: offload enabled → %s", opts.OffloadDir)
	}

	var (
		remote    *corkscrewdb.DB
		followers []*replica.Follower
	)
	if opts.ReplicateFrom != "" {
		remote, followers, err = startReplicationFollowers(ctx, db, opts)
		if err != nil {
			if offloadMgr != nil {
				offloadMgr.Stop()
			}
			_ = db.Close()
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
		if offloadMgr != nil {
			offloadMgr.Stop()
		}
		_ = db.Close()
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
			if offloadMgr != nil {
				offloadMgr.Stop()
			}
			_ = db.Close()
			return ctx.Err()
		}
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- db.Serve(listener)
	}()

	info, _ := db.RemoteInfo()
	fmt.Fprintf(os.Stderr, "corkscrewdb %s listening on %s (data=%s, embedder=%s/%d, default-bit-width=%d)\n",
		corkscrewdb.PackageVersion, listener.Addr(), opts.DataDir, info.Embedding.ID, info.Embedding.Dim, db.DefaultBitWidth())

	var serveErr error
	select {
	case <-ctx.Done():
		_ = listener.Close()
		serveErr = <-doneCh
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

	if offloadMgr != nil {
		offloadMgr.Stop()
		if err := offloadMgr.PushNow(); err != nil {
			log.Printf("corkscrewdb: final offload: %v", err)
		}
	}

	var errs []error
	if serveErr != nil {
		errs = append(errs, fmt.Errorf("serve: %w", serveErr))
	}
	if err := db.Close(); err != nil {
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
	applier, err := corkscrewdb.NewDBApplier(db)
	if err != nil {
		_ = remote.Close()
		return nil, nil, fmt.Errorf("db applier: %w", err)
	}

	followers := make([]*replica.Follower, 0, len(collections))
	cleanup := func() {
		for _, prev := range followers {
			prev.Stop()
		}
		_ = remote.Close()
	}

	for _, name := range collections {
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
		if err := catchUpWithContext(startupCtx, f, opts.Token); err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("catchup %q: %w", name, err)
		}
		f.Start()
		followers = append(followers, f)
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
// we race its completion against ctx.Done. If ctx fires first the caller
// must still clean up the Follower.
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
