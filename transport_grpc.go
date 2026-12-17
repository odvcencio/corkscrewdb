package corkscrewdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"time"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	grpcapi "m31labs.dev/corkscrewdb/grpc"
	"m31labs.dev/corkscrewdb/rawstore"
	"m31labs.dev/corkscrewdb/replica"
	walpkg "m31labs.dev/corkscrewdb/wal"
)

const (
	defaultGRPCDialTimeout        = 5 * time.Second
	defaultGRPCUnaryTimeout       = 30 * time.Second
	defaultGRPCMaxMessage         = 256 << 20
	defaultReplicaStreamHeartbeat = 2 * time.Second
	// HTTP/2 flow-control windows: larger than the gRPC defaults
	// (64 KiB stream / 64 KiB connection) so bulk Put/PullSnapshot and
	// replication streams do not stall on window updates, without
	// letting a single connection buffer unboundedly.
	grpcInitialWindowSize     = 2 << 20 // 2 MiB per stream
	grpcInitialConnWindowSize = 4 << 20 // 4 MiB per connection
	// Keepalive ping cadence shared by client and server below.
	grpcKeepaliveTime    = 30 * time.Second
	grpcKeepaliveTimeout = 10 * time.Second
	// Bound on GracefulStop draining in-flight RPCs during shutdown;
	// after this the server is force-stopped (see serveGRPC).
	defaultGRPCGracefulStopTimeout = 5 * time.Second
)

func unaryCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), defaultGRPCUnaryTimeout)
}

type grpcClient struct {
	conn   *grpcgo.ClientConn
	client grpcapi.CorkScrewDBClient
	token  string
}

func newGRPCClient(addr, token string) (*grpcClient, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultGRPCDialTimeout)
	defer cancel()

	conn, err := grpcgo.DialContext(
		ctx,
		addr,
		grpcgo.WithBlock(),
		grpcgo.WithTransportCredentials(insecure.NewCredentials()),
		grpcgo.WithInitialWindowSize(grpcInitialWindowSize),
		grpcgo.WithInitialConnWindowSize(grpcInitialConnWindowSize),
		grpcgo.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                grpcKeepaliveTime,
			Timeout:             grpcKeepaliveTimeout,
			PermitWithoutStream: true,
		}),
		grpcgo.WithDefaultCallOptions(
			grpcgo.MaxCallRecvMsgSize(defaultGRPCMaxMessage),
			grpcgo.MaxCallSendMsgSize(defaultGRPCMaxMessage),
		),
	)
	if err != nil {
		return nil, err
	}
	return &grpcClient{
		conn:   conn,
		client: grpcapi.NewCorkScrewDBClient(conn),
		token:  token,
	}, nil
}

func (c *grpcClient) Close() error {
	return c.conn.Close()
}

// tokenFor returns the caller-supplied token when non-empty, falling back
// to the connection's default token. Used by replication calls so that a
// per-request token on RPCPuller overrides the Connect-time token.
func (c *grpcClient) tokenFor(reqToken string) string {
	if reqToken != "" {
		return reqToken
	}
	return c.token
}

func (c *grpcClient) Info() (RPCInfoResponse, error) {
	resp, err := c.client.Info(context.Background(), &grpcapi.InfoRequest{Token: c.token})
	if err != nil {
		return RPCInfoResponse{}, normalizeTransportError(err)
	}
	return fromProtoInfoResponse(resp), nil
}

func (c *grpcClient) EnsureCollection(req RPCEnsureCollectionRequest) error {
	bits, err := int32FromInt(req.BitWidth, "bit width")
	if err != nil {
		return err
	}
	bandDims := make([]int32, len(req.MatryoshkaBandDims))
	for i, d := range req.MatryoshkaBandDims {
		bandDims[i] = int32(d)
	}
	bandBits := make([]int32, len(req.MatryoshkaBandBits))
	for i, b := range req.MatryoshkaBandBits {
		bandBits[i] = int32(b)
	}
	_, err = c.client.EnsureCollection(context.Background(), &grpcapi.EnsureCollectionRequest{
		Token:                     c.token,
		Name:                      req.Name,
		BitWidth:                  bits,
		Seed:                      req.Seed,
		AutoBm25:                  req.AutoBM25,
		SparseEnabled:             req.SparseEnabled,
		IndexType:                 req.IndexType,
		WithoutRawStore:           req.WithoutRawStore,
		RecomputeRawFromText:      req.RecomputeRawFromText,
		RerankDepth:               int32(req.RerankDepth),
		AutoMatryoshka:            req.AutoMatryoshka,
		MatryoshkaShortlistFactor: int32(req.MatryoshkaShortlist),
		MatryoshkaBandDims:        bandDims,
		MatryoshkaBandBits:        bandBits,
		MatryoshkaUniformBits:     int32(req.MatryoshkaUniformBits),
		MatryoshkaRounds:          int32(req.MatryoshkaRounds),
		HnswM:                     int32(req.HNSWM),
		HnswEfConstruction:        int32(req.HNSWEfConstruction),
		HnswEfSearch:              int32(req.HNSWEfSearch),
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) PutBatch(collection string, entries []BatchEntry, internal bool) error {
	pbEntries := make([]*grpcapi.BatchEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &grpcapi.BatchEntry{
			Id: e.ID,
			Entry: toProtoEntry(Entry{
				Text:     e.Text,
				Vector:   e.Vector,
				Metadata: e.Metadata,
				Sparse:   e.Sparse,
			}),
		}
	}
	_, err := c.client.PutBatch(context.Background(), &grpcapi.PutBatchRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Entries:    pbEntries,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) DropCollection(name string) error {
	_, err := c.client.DropCollection(context.Background(), &grpcapi.DropCollectionRequest{
		Token: c.token,
		Name:  name,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) Put(collection, id string, entry Entry, internal bool) error {
	_, err := c.client.Put(context.Background(), &grpcapi.PutRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Id:         id,
		Entry:      toProtoEntry(entry),
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) PutVector(collection, id string, vector []float32, text string, metadata map[string]string, internal bool) error {
	_, err := c.client.PutVector(context.Background(), &grpcapi.PutVectorRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Id:         id,
		// Read-only marshal: the RPC encodes synchronously and retains
		// neither slice nor map after the call, so no defensive copy.
		Vector:   vector,
		Text:     text,
		Metadata: metadata,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) Search(collection, query string, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error) {
	limit, err := int32FromInt(k, "search k")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Search(context.Background(), &grpcapi.SearchRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Query:      query,
		K:          limit,
		Filters:    toProtoRPCFilters(toRPCFilters(filters)),
		UseAt:      useAt,
		AtLamport:  atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func (c *grpcClient) SearchVector(collection string, query []float32, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error) {
	limit, err := int32FromInt(k, "search k")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.SearchVector(context.Background(), &grpcapi.SearchVectorRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Query:      query, // read-only marshal; see PutVector
		K:          limit,
		Filters:    toProtoRPCFilters(toRPCFilters(filters)),
		UseAt:      useAt,
		AtLamport:  atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func (c *grpcClient) SearchPrefix(collection, query string, prefixDim, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error) {
	limit, err := int32FromInt(k, "search k")
	if err != nil {
		return nil, err
	}
	pDim, err := int32FromInt(prefixDim, "prefix dim")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.SearchPrefix(context.Background(), &grpcapi.SearchPrefixRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Query:      query,
		PrefixDim:  pDim,
		K:          limit,
		Filters:    toProtoRPCFilters(toRPCFilters(filters)),
		UseAt:      useAt,
		AtLamport:  atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func (c *grpcClient) SearchPrefixVector(collection string, queryPrefix []float32, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error) {
	limit, err := int32FromInt(k, "search k")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.SearchPrefixVector(context.Background(), &grpcapi.SearchPrefixVectorRequest{
		Token:       c.token,
		Internal:    internal,
		Collection:  collection,
		QueryPrefix: queryPrefix, // read-only marshal; see PutVector
		K:           limit,
		Filters:     toProtoRPCFilters(toRPCFilters(filters)),
		UseAt:       useAt,
		AtLamport:   atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func (c *grpcClient) SearchMulti(req RPCSearchMultiRequest) ([]SearchResult, error) {
	limit, err := int32FromInt(req.K, "search k")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.SearchMulti(context.Background(), &grpcapi.SearchMultiRequest{
		Token:             c.token,
		Internal:          req.Internal,
		Collection:        req.Collection,
		Text:              req.Text,
		Dense:             req.Dense, // read-only marshal; see PutVector
		Sparse:            toProtoSparseBlock(toWALSparse(req.Sparse)),
		Filters:           toProtoRPCFilters(req.Filters),
		Fusion:            toProtoFusionConfig(req.Fusion),
		K:                 limit,
		UseAt:             req.UseAt,
		AtLamport:         req.AtLamport,
		UseServerReranker: req.UseServerReranker,
		RerankCandidates:  int32(req.RerankCandidates),
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func (c *grpcClient) SearchBM25(collection, query string, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error) {
	limit, err := int32FromInt(k, "search k")
	if err != nil {
		return nil, err
	}
	resp, err := c.client.SearchBM25(context.Background(), &grpcapi.SearchBM25Request{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Query:      query,
		K:          limit,
		Filters:    toProtoRPCFilters(toRPCFilters(filters)),
		UseAt:      useAt,
		AtLamport:  atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoSearchResults(resp.GetResults()), nil
}

func ttlMillis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms == 0 {
		return 1
	}
	return ms
}

func (c *grpcClient) AcquireEntityLock(req EntityLockRequest) (EntityLease, error) {
	resp, err := c.client.AcquireEntityLock(context.Background(), &grpcapi.AcquireEntityLockRequest{
		Token:     c.token,
		FilePath:  req.FilePath,
		Entity:    req.Entity,
		Source:    req.Source,
		StartByte: req.StartByte,
		EndByte:   req.EndByte,
		Owner:     req.Owner,
		TtlMs:     ttlMillis(req.TTL),
	})
	if err != nil {
		return EntityLease{}, normalizeTransportError(err)
	}
	if resp.GetConflict() {
		return EntityLease{}, &EntityLockConflictError{
			RequestedFile:   resp.GetRequestedFile(),
			RequestedEntity: resp.GetRequestedEntity(),
			Holder:          fromProtoEntityLease(resp.GetHolder()),
		}
	}
	return fromProtoEntityLease(resp.GetLease()), nil
}

func (c *grpcClient) RenewEntityLock(leaseID, owner string, ttl time.Duration) (EntityLease, error) {
	resp, err := c.client.RenewEntityLock(context.Background(), &grpcapi.RenewEntityLockRequest{
		Token:   c.token,
		LeaseId: leaseID,
		Owner:   owner,
		TtlMs:   ttlMillis(ttl),
	})
	if err != nil {
		return EntityLease{}, normalizeTransportError(err)
	}
	if resp.GetConflict() {
		return EntityLease{}, &EntityLockConflictError{
			RequestedFile:   resp.GetRequestedFile(),
			RequestedEntity: resp.GetRequestedEntity(),
			Holder:          fromProtoEntityLease(resp.GetHolder()),
		}
	}
	return fromProtoEntityLease(resp.GetLease()), nil
}

func (c *grpcClient) ReleaseEntityLock(leaseID, owner string) error {
	resp, err := c.client.ReleaseEntityLock(context.Background(), &grpcapi.ReleaseEntityLockRequest{
		Token:   c.token,
		LeaseId: leaseID,
		Owner:   owner,
	})
	if err != nil {
		return normalizeTransportError(err)
	}
	if resp.GetConflict() {
		return &EntityLockConflictError{
			RequestedFile:   resp.GetRequestedFile(),
			RequestedEntity: resp.GetRequestedEntity(),
			Holder:          fromProtoEntityLease(resp.GetHolder()),
		}
	}
	return nil
}

func (c *grpcClient) ListEntityLocks(filePath string) ([]EntityLease, error) {
	resp, err := c.client.ListEntityLocks(context.Background(), &grpcapi.ListEntityLocksRequest{
		Token:    c.token,
		FilePath: filePath,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	pbLeases := resp.GetLeases()
	out := make([]EntityLease, len(pbLeases))
	for i, l := range pbLeases {
		out[i] = fromProtoEntityLease(l)
	}
	return out, nil
}

func (c *grpcClient) History(collection, id string, useAt bool, atLamport uint64, internal bool) ([]Version, error) {
	resp, err := c.client.History(context.Background(), &grpcapi.HistoryRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Id:         id,
		UseAt:      useAt,
		AtLamport:  atLamport,
	})
	if err != nil {
		return nil, normalizeTransportError(err)
	}
	return fromProtoVersions(resp.GetVersions())
}

func (c *grpcClient) Delete(collection, id string, internal bool) error {
	_, err := c.client.Delete(context.Background(), &grpcapi.DeleteRequest{
		Token:      c.token,
		Internal:   internal,
		Collection: collection,
		Id:         id,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) PullEntries(req RPCPullEntriesRequest) (RPCPullEntriesResponse, error) {
	maxEntries, err := int32FromInt(req.MaxEntries, "max entries")
	if err != nil {
		return RPCPullEntriesResponse{}, err
	}
	resp, err := c.client.PullEntries(context.Background(), &grpcapi.PullEntriesRequest{
		Token:      c.tokenFor(req.Token),
		Collection: req.Collection,
		SinceClock: req.SinceClock,
		MaxEntries: maxEntries,
	})
	if err != nil {
		return RPCPullEntriesResponse{}, normalizeTransportError(err)
	}
	return fromProtoPullEntriesResponse(resp)
}

func (c *grpcClient) StreamEntries(ctx context.Context, req RPCPullEntriesRequest, onResponse func(RPCPullEntriesResponse) error) error {
	maxEntries, err := int32FromInt(req.MaxEntries, "max entries")
	if err != nil {
		return err
	}
	stream, err := c.client.StreamEntries(ctx, &grpcapi.PullEntriesRequest{
		Token:      c.tokenFor(req.Token),
		Collection: req.Collection,
		SinceClock: req.SinceClock,
		MaxEntries: maxEntries,
	})
	if err != nil {
		return normalizeTransportError(err)
	}
	for {
		resp, err := stream.Recv()
		if err == nil {
			if onResponse == nil {
				continue
			}
			converted, convErr := fromProtoPullEntriesResponse(resp)
			if convErr != nil {
				return convErr
			}
			if callErr := onResponse(converted); callErr != nil {
				return callErr
			}
			continue
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		return normalizeTransportError(err)
	}
}

func (c *grpcClient) PullSnapshot(req RPCPullSnapshotRequest) (RPCPullSnapshotResponse, error) {
	resp, err := c.client.PullSnapshot(context.Background(), &grpcapi.PullSnapshotRequest{
		Token:      c.tokenFor(req.Token),
		Collection: req.Collection,
	})
	if err != nil {
		return RPCPullSnapshotResponse{}, normalizeTransportError(err)
	}
	return fromProtoPullSnapshotResponse(resp)
}

func (c *grpcClient) PrepareRebalance(shards []ShardAssignment, epoch uint64, coordinator string) error {
	_, err := c.client.PrepareRebalance(context.Background(), &grpcapi.RebalanceRequest{
		Token:       c.token,
		Shards:      toProtoShardAssignments(shards),
		Epoch:       epoch,
		Coordinator: coordinator,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) CommitRebalance(shards []ShardAssignment, epoch uint64) error {
	_, err := c.client.CommitRebalance(context.Background(), &grpcapi.RebalanceRequest{
		Token:  c.token,
		Shards: toProtoShardAssignments(shards),
		Epoch:  epoch,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) PruneRebalance(shards []ShardAssignment, epoch uint64) error {
	_, err := c.client.PruneRebalance(context.Background(), &grpcapi.RebalanceRequest{
		Token:  c.token,
		Shards: toProtoShardAssignments(shards),
		Epoch:  epoch,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) GetRaw(collection string, hash []byte) ([]byte, error) {
	// No defensive copies (either direction): the request is encoded
	// synchronously by the RPC and the response is a fresh per-call
	// object nobody else retains, so returning its slice directly is
	// safe — the caller now exclusively owns the returned bytes.
	resp, err := c.client.GetRaw(context.Background(), &grpcapi.GetRawRequest{
		Token:      c.token,
		Collection: collection,
		Hash:       hash,
	})
	if err != nil {
		return nil, classifyGetRawError(err)
	}
	return resp.GetRaw(), nil
}

// classifyGetRawError maps the GetRaw gRPC status code back to a retry policy:
// NotFound -> terminal ErrRawUnavailable (the blob is gone; no retry helps);
// DataLoss / Unavailable -> retriable (a re-read or another replica may serve
// clean bytes), surfaced wrapped so callers can errors.Is them but NOT
// ErrRawUnavailable.
func classifyGetRawError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", ErrRawUnavailable, st.Message())
	case codes.Unauthenticated:
		return ErrUnauthorized
	case codes.DataLoss, codes.Unavailable:
		return fmt.Errorf("corkscrewdb: raw fetch retriable: %s", st.Message())
	default:
		return errors.New(st.Message())
	}
}

func (c *grpcClient) FreezeRebalance(shards []ShardAssignment, epoch uint64, coordinator string) error {
	_, err := c.client.FreezeRebalance(context.Background(), &grpcapi.FreezeRebalanceRequest{
		Token:       c.token,
		Shards:      toProtoShardAssignments(shards),
		Epoch:       epoch,
		Coordinator: coordinator,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) AbortRebalance(epoch uint64) error {
	_, err := c.client.AbortRebalance(context.Background(), &grpcapi.AbortRebalanceRequest{
		Token: c.token,
		Epoch: epoch,
	})
	return normalizeTransportError(err)
}

func (c *grpcClient) ResolveRebalance(epoch uint64) (RPCResolveRebalanceResponse, error) {
	resp, err := c.client.ResolveRebalance(context.Background(), &grpcapi.ResolveRebalanceRequest{
		Token: c.token,
		Epoch: epoch,
	})
	if err != nil {
		return RPCResolveRebalanceResponse{}, normalizeTransportError(err)
	}
	return RPCResolveRebalanceResponse{
		Decision:       fromProtoDecision(resp.GetDecision()),
		CommittedEpoch: resp.GetCommittedEpoch(),
	}, nil
}

func toProtoDecision(d rebalanceDecision) grpcapi.Decision {
	switch d {
	case decisionCommit:
		return grpcapi.Decision_DECISION_COMMIT
	case decisionAbort:
		return grpcapi.Decision_DECISION_ABORT
	default:
		return grpcapi.Decision_DECISION_UNKNOWN
	}
}

func fromProtoDecision(d grpcapi.Decision) rebalanceDecision {
	switch d {
	case grpcapi.Decision_DECISION_COMMIT:
		return decisionCommit
	case grpcapi.Decision_DECISION_ABORT:
		return decisionAbort
	default:
		return decisionUnknown
	}
}

type grpcServer struct {
	handler *transportServer
}

func serveGRPC(db *DB, listener net.Listener) error {
	return serveGRPCContext(context.Background(), db, listener)
}

func serveGRPCContext(ctx context.Context, db *DB, listener net.Listener) error {
	server := grpcgo.NewServer(
		grpcgo.MaxRecvMsgSize(defaultGRPCMaxMessage),
		grpcgo.MaxSendMsgSize(defaultGRPCMaxMessage),
		grpcgo.InitialWindowSize(grpcInitialWindowSize),
		grpcgo.InitialConnWindowSize(grpcInitialConnWindowSize),
		grpcgo.KeepaliveParams(keepalive.ServerParameters{
			Time:    grpcKeepaliveTime,
			Timeout: grpcKeepaliveTimeout,
		}),
	)

	// Differentiate orderly context shutdown from direct listener.Close():
	// closing the listener directly (including test failure injection like
	// TestHealthHandlers_ReadyzRespectsTimeout) must stop active connections
	// immediately, whereas context cancellation drains in-flight RPCs with a
	// bounded timeout before force-stopping.
	serveDone := make(chan struct{})
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				gracefulStopGRPCServer(server, defaultGRPCGracefulStopTimeout)
			case <-serveDone:
			}
		}()
	}
	defer func() {
		close(serveDone)
		server.Stop()
	}()

	grpcapi.RegisterCorkScrewDBServer(server, &grpcServer{
		handler: &transportServer{db: db},
	})

	err := server.Serve(listener)
	if errors.Is(err, grpcgo.ErrServerStopped) || isClosedListenerError(err) {
		return nil
	}
	return err
}

// gracefulStopGRPCServer drains in-flight RPCs via GracefulStop, falling
// back to an immediate Stop if draining takes longer than timeout (plus a
// short grace for Stop itself to unblock GracefulStop). It never blocks
// indefinitely.
func gracefulStopGRPCServer(server *grpcgo.Server, timeout time.Duration) {
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	if timeout <= 0 {
		timeout = defaultGRPCGracefulStopTimeout
	}
	select {
	case <-stopped:
		return
	case <-time.After(timeout):
	}
	server.Stop()
	select {
	case <-stopped:
	case <-time.After(time.Second):
	}
}

func (s *grpcServer) Info(_ context.Context, req *grpcapi.InfoRequest) (*grpcapi.InfoResponse, error) {
	var resp RPCInfoResponse
	if err := s.handler.Info(RPCInfoRequest{Token: req.GetToken()}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoInfoResponse(resp), nil
}

func (s *grpcServer) EnsureCollection(_ context.Context, req *grpcapi.EnsureCollectionRequest) (*grpcapi.Empty, error) {
	bandDims := make([]int, len(req.GetMatryoshkaBandDims()))
	for i, d := range req.GetMatryoshkaBandDims() {
		bandDims[i] = int(d)
	}
	bandBits := make([]int, len(req.GetMatryoshkaBandBits()))
	for i, b := range req.GetMatryoshkaBandBits() {
		bandBits[i] = int(b)
	}
	if err := s.handler.EnsureCollection(RPCEnsureCollectionRequest{
		Token:                 req.GetToken(),
		Name:                  req.GetName(),
		BitWidth:              int(req.GetBitWidth()),
		Seed:                  req.GetSeed(),
		AutoBM25:              req.GetAutoBm25(),
		SparseEnabled:         req.GetSparseEnabled(),
		IndexType:             req.GetIndexType(),
		WithoutRawStore:       req.GetWithoutRawStore(),
		RecomputeRawFromText:  req.GetRecomputeRawFromText(),
		RerankDepth:           int(req.GetRerankDepth()),
		AutoMatryoshka:        req.GetAutoMatryoshka(),
		MatryoshkaShortlist:   int(req.GetMatryoshkaShortlistFactor()),
		MatryoshkaBandDims:    bandDims,
		MatryoshkaBandBits:    bandBits,
		MatryoshkaUniformBits: int(req.GetMatryoshkaUniformBits()),
		MatryoshkaRounds:      int(req.GetMatryoshkaRounds()),
		HNSWM:                 int(req.GetHnswM()),
		HNSWEfConstruction:    int(req.GetHnswEfConstruction()),
		HNSWEfSearch:          int(req.GetHnswEfSearch()),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) PutBatch(_ context.Context, req *grpcapi.PutBatchRequest) (*grpcapi.Empty, error) {
	entries := make([]BatchEntry, len(req.GetEntries()))
	for i, pb := range req.GetEntries() {
		// No defensive clone of Vector/Metadata: the proto request is
		// unmarshaled fresh for this call and owned exclusively by
		// this handler, so the entries may borrow its slices/map
		// directly (fromProtoEntry's clones would be redundant here).
		protoEntry := pb.GetEntry()
		entries[i] = BatchEntry{
			ID:       pb.GetId(),
			Text:     protoEntry.GetText(),
			Vector:   protoEntry.GetVector(),
			Metadata: protoEntry.GetMetadata(),
			Sparse:   fromWALSparse(fromProtoSparseBlock(protoEntry.GetSparse())),
		}
	}
	if err := s.handler.PutBatch(RPCPutBatchRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		Entries:    entries,
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) DropCollection(_ context.Context, req *grpcapi.DropCollectionRequest) (*grpcapi.Empty, error) {
	if err := s.handler.DropCollection(RPCEnsureCollectionRequest{
		Token: req.GetToken(),
		Name:  req.GetName(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) Put(_ context.Context, req *grpcapi.PutRequest) (*grpcapi.Empty, error) {
	if err := s.handler.Put(RPCPutRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
		Entry:      fromProtoEntry(req.GetEntry()),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) PutVector(_ context.Context, req *grpcapi.PutVectorRequest) (*grpcapi.Empty, error) {
	if err := s.handler.PutVector(RPCPutVectorRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
		// req is owned by this RPC and discarded on return, and the
		// downstream put path clones vector/metadata before retaining
		// them, so passing them through uncloned is safe.
		Vector:   req.GetVector(),
		Text:     req.GetText(),
		Metadata: req.GetMetadata(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) Search(_ context.Context, req *grpcapi.SearchRequest) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.Search(RPCSearchRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		Query:      req.GetQuery(),
		K:          int(req.GetK()),
		Filters:    fromProtoRPCFilters(req.GetFilters()),
		UseAt:      req.GetUseAt(),
		AtLamport:  req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) SearchVector(_ context.Context, req *grpcapi.SearchVectorRequest) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.SearchVector(RPCSearchVectorRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		Query:      req.GetQuery(), // read-only during the search; see PutVector
		K:          int(req.GetK()),
		Filters:    fromProtoRPCFilters(req.GetFilters()),
		UseAt:      req.GetUseAt(),
		AtLamport:  req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) SearchPrefix(_ context.Context, req *grpcapi.SearchPrefixRequest) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.SearchPrefix(RPCSearchPrefixRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		Query:      req.GetQuery(),
		PrefixDim:  int(req.GetPrefixDim()),
		K:          int(req.GetK()),
		Filters:    fromProtoRPCFilters(req.GetFilters()),
		UseAt:      req.GetUseAt(),
		AtLamport:  req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) SearchPrefixVector(_ context.Context, req *grpcapi.SearchPrefixVectorRequest) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.SearchPrefixVector(RPCSearchPrefixVectorRequest{
		Token:       req.GetToken(),
		Internal:    req.GetInternal(),
		Collection:  req.GetCollection(),
		QueryPrefix: req.GetQueryPrefix(), // read-only during the search; see PutVector
		K:           int(req.GetK()),
		Filters:     fromProtoRPCFilters(req.GetFilters()),
		UseAt:       req.GetUseAt(),
		AtLamport:   req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) SearchMulti(_ context.Context, req *grpcapi.SearchMultiRequest) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.SearchMulti(RPCSearchMultiRequest{
		Token:             req.GetToken(),
		Internal:          req.GetInternal(),
		Collection:        req.GetCollection(),
		Text:              req.GetText(),
		Dense:             req.GetDense(), // read-only during the search; see PutVector
		Sparse:            fromWALSparse(fromProtoSparseBlock(req.GetSparse())),
		Filters:           fromProtoRPCFilters(req.GetFilters()),
		Fusion:            fromProtoFusionConfig(req.GetFusion()),
		K:                 int(req.GetK()),
		UseAt:             req.GetUseAt(),
		AtLamport:         req.GetAtLamport(),
		UseServerReranker: req.GetUseServerReranker(),
		RerankCandidates:  int(req.GetRerankCandidates()),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) SearchBM25(_ context.Context, req *grpcapi.SearchBM25Request) (*grpcapi.SearchResponse, error) {
	var resp RPCSearchResponse
	if err := s.handler.SearchBM25(RPCSearchBM25Request{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		Query:      req.GetQuery(),
		K:          int(req.GetK()),
		Filters:    fromProtoRPCFilters(req.GetFilters()),
		UseAt:      req.GetUseAt(),
		AtLamport:  req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.SearchResponse{Results: toProtoSearchResults(resp.Results)}, nil
}

func (s *grpcServer) AcquireEntityLock(_ context.Context, req *grpcapi.AcquireEntityLockRequest) (*grpcapi.EntityLockResponse, error) {
	var resp RPCEntityLockResponse
	if err := s.handler.AcquireEntityLock(RPCAcquireEntityLockRequest{
		Token:     req.GetToken(),
		FilePath:  req.GetFilePath(),
		Entity:    req.GetEntity(),
		Source:    req.GetSource(),
		StartByte: req.GetStartByte(),
		EndByte:   req.GetEndByte(),
		Owner:     req.GetOwner(),
		TTL:       time.Duration(req.GetTtlMs()) * time.Millisecond,
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoEntityLockResponse(resp), nil
}

func (s *grpcServer) RenewEntityLock(_ context.Context, req *grpcapi.RenewEntityLockRequest) (*grpcapi.EntityLockResponse, error) {
	var resp RPCEntityLockResponse
	if err := s.handler.RenewEntityLock(RPCRenewEntityLockRequest{
		Token:   req.GetToken(),
		LeaseID: req.GetLeaseId(),
		Owner:   req.GetOwner(),
		TTL:     time.Duration(req.GetTtlMs()) * time.Millisecond,
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoEntityLockResponse(resp), nil
}

func (s *grpcServer) ReleaseEntityLock(_ context.Context, req *grpcapi.ReleaseEntityLockRequest) (*grpcapi.EntityLockResponse, error) {
	var resp RPCEntityLockResponse
	if err := s.handler.ReleaseEntityLock(RPCReleaseEntityLockRequest{
		Token:   req.GetToken(),
		LeaseID: req.GetLeaseId(),
		Owner:   req.GetOwner(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoEntityLockResponse(resp), nil
}

func (s *grpcServer) ListEntityLocks(_ context.Context, req *grpcapi.ListEntityLocksRequest) (*grpcapi.ListEntityLocksResponse, error) {
	var resp RPCListEntityLocksResponse
	if err := s.handler.ListEntityLocks(RPCListEntityLocksRequest{
		Token:    req.GetToken(),
		FilePath: req.GetFilePath(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	out := make([]*grpcapi.EntityLease, len(resp.Leases))
	for i, l := range resp.Leases {
		out[i] = toProtoEntityLease(l)
	}
	return &grpcapi.ListEntityLocksResponse{Leases: out}, nil
}

func (s *grpcServer) History(_ context.Context, req *grpcapi.HistoryRequest) (*grpcapi.HistoryResponse, error) {
	var resp RPCHistoryResponse
	if err := s.handler.History(RPCHistoryRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
		UseAt:      req.GetUseAt(),
		AtLamport:  req.GetAtLamport(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.HistoryResponse{Versions: toProtoVersions(resp.Versions)}, nil
}

func (s *grpcServer) Delete(_ context.Context, req *grpcapi.DeleteRequest) (*grpcapi.Empty, error) {
	if err := s.handler.Delete(RPCDeleteRequest{
		Token:      req.GetToken(),
		Internal:   req.GetInternal(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) PullEntries(_ context.Context, req *grpcapi.PullEntriesRequest) (*grpcapi.PullEntriesResponse, error) {
	resp, err := s.handler.pullEntries(RPCPullEntriesRequest{
		Token:      req.GetToken(),
		Collection: req.GetCollection(),
		SinceClock: req.GetSinceClock(),
		MaxEntries: int(req.GetMaxEntries()),
	})
	if err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoPullEntriesResponse(resp), nil
}

func (s *grpcServer) StreamEntries(req *grpcapi.PullEntriesRequest, stream grpcapi.CorkScrewDB_StreamEntriesServer) error {
	current := req.GetSinceClock()
	for {
		resp, err := s.handler.pullEntriesBlocking(stream.Context(), RPCPullEntriesRequest{
			Token:      req.GetToken(),
			Collection: req.GetCollection(),
			SinceClock: current,
			MaxEntries: int(req.GetMaxEntries()),
		}, defaultReplicaStreamHeartbeat)
		if err != nil {
			return grpcStatusError(err)
		}
		if err := stream.Send(toProtoPullEntriesResponse(resp)); err != nil {
			return err
		}
		if resp.LatestClock > current {
			current = resp.LatestClock
		}
		if err := stream.Context().Err(); err != nil {
			return err
		}
	}
}

func (s *grpcServer) PullSnapshot(_ context.Context, req *grpcapi.PullSnapshotRequest) (*grpcapi.PullSnapshotResponse, error) {
	var resp RPCPullSnapshotResponse
	if err := s.handler.PullSnapshot(RPCPullSnapshotRequest{
		Token:      req.GetToken(),
		Collection: req.GetCollection(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return toProtoPullSnapshotResponse(resp), nil
}

func (s *grpcServer) PrepareRebalance(_ context.Context, req *grpcapi.RebalanceRequest) (*grpcapi.Empty, error) {
	if err := s.handler.PrepareRebalance(RPCRebalanceRequest{
		Token:       req.GetToken(),
		Shards:      fromProtoShardAssignments(req.GetShards()),
		Epoch:       req.GetEpoch(),
		Coordinator: req.GetCoordinator(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) CommitRebalance(_ context.Context, req *grpcapi.RebalanceRequest) (*grpcapi.Empty, error) {
	if err := s.handler.CommitRebalance(RPCRebalanceRequest{
		Token:  req.GetToken(),
		Shards: fromProtoShardAssignments(req.GetShards()),
		Epoch:  req.GetEpoch(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) PruneRebalance(_ context.Context, req *grpcapi.RebalanceRequest) (*grpcapi.Empty, error) {
	if err := s.handler.PruneRebalance(RPCRebalanceRequest{
		Token:  req.GetToken(),
		Shards: fromProtoShardAssignments(req.GetShards()),
		Epoch:  req.GetEpoch(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) GetRaw(_ context.Context, req *grpcapi.GetRawRequest) (*grpcapi.GetRawResponse, error) {
	// No defensive copies (either direction): the raw store hashes the
	// key into an array and does not retain the request slice, its Get
	// returns a freshly-read buffer, and the response is only marshaled
	// (a read-only operation) before being discarded.
	var resp RPCGetRawResponse
	if err := s.handler.GetRaw(RPCGetRawRequest{
		Token:      req.GetToken(),
		Collection: req.GetCollection(),
		Hash:       req.GetHash(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.GetRawResponse{Raw: resp.Raw}, nil
}

func (s *grpcServer) FreezeRebalance(_ context.Context, req *grpcapi.FreezeRebalanceRequest) (*grpcapi.Empty, error) {
	if err := s.handler.FreezeRebalance(RPCFreezeRebalanceRequest{
		Token:       req.GetToken(),
		Shards:      fromProtoShardAssignments(req.GetShards()),
		Epoch:       req.GetEpoch(),
		Coordinator: req.GetCoordinator(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) AbortRebalance(_ context.Context, req *grpcapi.AbortRebalanceRequest) (*grpcapi.Empty, error) {
	if err := s.handler.AbortRebalance(RPCAbortRebalanceRequest{
		Token: req.GetToken(),
		Epoch: req.GetEpoch(),
	}, &RPCEmpty{}); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.Empty{}, nil
}

func (s *grpcServer) ResolveRebalance(_ context.Context, req *grpcapi.ResolveRebalanceRequest) (*grpcapi.ResolveRebalanceResponse, error) {
	var resp RPCResolveRebalanceResponse
	if err := s.handler.ResolveRebalance(RPCResolveRebalanceRequest{
		Token: req.GetToken(),
		Epoch: req.GetEpoch(),
	}, &resp); err != nil {
		return nil, grpcStatusError(err)
	}
	return &grpcapi.ResolveRebalanceResponse{
		Decision:       toProtoDecision(resp.Decision),
		CommittedEpoch: resp.CommittedEpoch,
	}, nil
}

func int32FromInt(v int, label string) (int32, error) {
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, errors.New("corkscrewdb: " + label + " out of range")
	}
	return int32(v), nil
}

func grpcStatusError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrUnauthorized) {
		return status.Error(codes.Unauthenticated, ErrUnauthorized.Error())
	}
	if errors.Is(err, replica.ErrPullTooOld) {
		return status.Error(codes.OutOfRange, replica.ErrPullTooOld.Error())
	}
	// Raw-store failure modes carry distinct retry semantics for the follower:
	// not-found is terminal (codes.NotFound), integrity-mismatch is retriable
	// (codes.DataLoss).
	if errors.Is(err, rawstore.ErrNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	if errors.Is(err, rawstore.ErrIntegrity) {
		return status.Error(codes.DataLoss, err.Error())
	}
	if errors.Is(err, ErrRawStoreRequired) {
		return status.Error(codes.NotFound, err.Error())
	}
	// Rebalance 2PC control-plane errors carry distinct codes so the coordinator
	// can errors.Is them across the wire (a stale-epoch Commit rejection means a
	// force-abort superseded this rebalance).
	if errors.Is(err, ErrStaleEpoch) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, ErrAlreadyCommitted) {
		return status.Error(codes.AlreadyExists, err.Error())
	}
	if errors.Is(err, ErrRebalanceInProgress) {
		return status.Error(codes.Aborted, err.Error())
	}
	if errors.Is(err, ErrLegacyRebalanceUnsafe) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, ErrWrongOwner) {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	return status.Error(codes.Unknown, err.Error())
}

func normalizeTransportError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.OK:
		return nil
	case codes.Unauthenticated:
		return ErrUnauthorized
	case codes.OutOfRange:
		if strings.Contains(strings.ToLower(st.Message()), "pull too old") {
			return replica.ErrPullTooOld
		}
		return errors.New(st.Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", ErrStaleEpoch, st.Message())
	case codes.AlreadyExists:
		return fmt.Errorf("%w: %s", ErrAlreadyCommitted, st.Message())
	case codes.Aborted:
		return fmt.Errorf("%w: %s", ErrRebalanceInProgress, st.Message())
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", ErrLegacyRebalanceUnsafe, st.Message())
	case codes.PermissionDenied:
		return fmt.Errorf("%w: %s", ErrWrongOwner, st.Message())
	default:
		if st.Message() == ErrReadOnly.Error() {
			return ErrReadOnly
		}
		return errors.New(st.Message())
	}
}

func isClosedListenerError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, net.ErrClosed) || strings.Contains(err.Error(), "use of closed network connection")
}

func toProtoEntry(entry Entry) *grpcapi.Entry {
	// Vector/Metadata are aliased, not cloned: every caller marshals
	// the returned Entry synchronously as part of an RPC and retains
	// nothing of the proto afterwards, so the marshal's read-only
	// access cannot race the caller's later reuse of its own slices.
	return &grpcapi.Entry{
		Text:     entry.Text,
		Vector:   entry.Vector,
		Metadata: entry.Metadata,
		Sparse:   toProtoSparseBlock(toWALSparse(entry.Sparse)),
	}
}

func fromProtoEntry(entry *grpcapi.Entry) Entry {
	if entry == nil {
		return Entry{}
	}
	return Entry{
		Text:     entry.GetText(),
		Vector:   cloneVector(entry.GetVector()),
		Metadata: cloneMetadata(entry.GetMetadata()),
		Sparse:   fromWALSparse(fromProtoSparseBlock(entry.GetSparse())),
	}
}

func toProtoInfoResponse(resp RPCInfoResponse) *grpcapi.InfoResponse {
	return &grpcapi.InfoResponse{
		PackageVersion: resp.PackageVersion,
		Embedding: &grpcapi.EmbeddingConfig{
			Id:                 resp.Embedding.ID,
			Dim:                int32(resp.Embedding.Dim),
			BackendFingerprint: resp.Embedding.BackendFingerprint,
		},
		Peers:       append([]string(nil), resp.Peers...),
		Collections: toProtoCollectionInfo(resp.Collections),
		Shards:      toProtoShardAssignments(resp.Shards),
	}
}

func fromProtoInfoResponse(resp *grpcapi.InfoResponse) RPCInfoResponse {
	if resp == nil {
		return RPCInfoResponse{}
	}
	info := RPCInfoResponse{
		PackageVersion: resp.GetPackageVersion(),
		Peers:          append([]string(nil), resp.GetPeers()...),
		Collections:    fromProtoCollectionInfo(resp.GetCollections()),
		Shards:         fromProtoShardAssignments(resp.GetShards()),
	}
	if embedding := resp.GetEmbedding(); embedding != nil {
		info.Embedding = embeddingConfig{
			ID:                 embedding.GetId(),
			Dim:                int(embedding.GetDim()),
			BackendFingerprint: embedding.GetBackendFingerprint(),
		}
	}
	return info
}

func toProtoCollectionInfo(infos []RPCCollectionInfo) []*grpcapi.CollectionInfo {
	if len(infos) == 0 {
		return nil
	}
	out := make([]*grpcapi.CollectionInfo, len(infos))
	for i, info := range infos {
		out[i] = &grpcapi.CollectionInfo{
			Name:     info.Name,
			BitWidth: int32(info.BitWidth),
		}
	}
	return out
}

func fromProtoCollectionInfo(infos []*grpcapi.CollectionInfo) []RPCCollectionInfo {
	if len(infos) == 0 {
		return nil
	}
	out := make([]RPCCollectionInfo, len(infos))
	for i, info := range infos {
		out[i] = RPCCollectionInfo{
			Name:     info.GetName(),
			BitWidth: int(info.GetBitWidth()),
		}
	}
	return out
}

func toProtoShardAssignments(shards []ShardAssignment) []*grpcapi.ShardAssignment {
	if len(shards) == 0 {
		return nil
	}
	out := make([]*grpcapi.ShardAssignment, len(shards))
	for i, shard := range shards {
		out[i] = &grpcapi.ShardAssignment{
			Id:    shard.ID,
			Owner: shard.Owner,
			Start: shard.Start,
			End:   shard.End,
		}
	}
	return out
}

func fromProtoShardAssignments(shards []*grpcapi.ShardAssignment) []ShardAssignment {
	if len(shards) == 0 {
		return nil
	}
	out := make([]ShardAssignment, len(shards))
	for i, shard := range shards {
		out[i] = ShardAssignment{
			ID:    shard.GetId(),
			Owner: shard.GetOwner(),
			Start: shard.GetStart(),
			End:   shard.GetEnd(),
		}
	}
	return out
}

func toProtoRPCFilters(filters []RPCFilter) []*grpcapi.Filter {
	if len(filters) == 0 {
		return nil
	}
	out := make([]*grpcapi.Filter, len(filters))
	for i, filter := range filters {
		out[i] = &grpcapi.Filter{
			Op:       uint32(filter.Op),
			Key:      filter.Key,
			Value:    filter.Value,
			Values:   append([]string(nil), filter.Values...),
			MaxValue: filter.MaxVal,
			HasMin:   filter.HasMin,
			HasMax:   filter.HasMax,
		}
	}
	return out
}

func fromProtoRPCFilters(filters []*grpcapi.Filter) []RPCFilter {
	if len(filters) == 0 {
		return nil
	}
	out := make([]RPCFilter, len(filters))
	for i, filter := range filters {
		out[i] = RPCFilter{
			Op:     uint8(filter.GetOp()),
			Key:    filter.GetKey(),
			Value:  filter.GetValue(),
			Values: append([]string(nil), filter.GetValues()...),
			MaxVal: filter.GetMaxValue(),
			HasMin: filter.GetHasMin(),
			HasMax: filter.GetHasMax(),
		}
	}
	return out
}

func toProtoFusionConfig(cfg *RPCFusionConfig) *grpcapi.FusionConfig {
	if cfg == nil {
		return nil
	}
	return &grpcapi.FusionConfig{
		Kind:         cfg.Kind,
		RrfK:         int32(cfg.RRFK),
		DenseWeight:  cfg.DenseWeight,
		SparseWeight: cfg.SparseWeight,
		Bm25Weight:   cfg.BM25Weight,
	}
}

func fromProtoFusionConfig(cfg *grpcapi.FusionConfig) *RPCFusionConfig {
	if cfg == nil {
		return nil
	}
	return &RPCFusionConfig{
		Kind:         cfg.GetKind(),
		RRFK:         int(cfg.GetRrfK()),
		DenseWeight:  cfg.GetDenseWeight(),
		SparseWeight: cfg.GetSparseWeight(),
		BM25Weight:   cfg.GetBm25Weight(),
	}
}

func toProtoEntityLease(l EntityLease) *grpcapi.EntityLease {
	return &grpcapi.EntityLease{
		LeaseId:    l.LeaseID,
		FilePath:   l.FilePath,
		Entity:     l.Entity,
		Kind:       l.Kind,
		Language:   l.Language,
		StartByte:  l.StartByte,
		EndByte:    l.EndByte,
		StartLine:  l.StartLine,
		EndLine:    l.EndLine,
		Owner:      l.Owner,
		AcquiredAt: toProtoTimestamp(l.AcquiredAt),
		ExpiresAt:  toProtoTimestamp(l.ExpiresAt),
	}
}

func fromProtoEntityLease(l *grpcapi.EntityLease) EntityLease {
	if l == nil {
		return EntityLease{}
	}
	return EntityLease{
		LeaseID:    l.GetLeaseId(),
		FilePath:   l.GetFilePath(),
		Entity:     l.GetEntity(),
		Kind:       l.GetKind(),
		Language:   l.GetLanguage(),
		StartByte:  l.GetStartByte(),
		EndByte:    l.GetEndByte(),
		StartLine:  l.GetStartLine(),
		EndLine:    l.GetEndLine(),
		Owner:      l.GetOwner(),
		AcquiredAt: fromProtoTimestamp(l.GetAcquiredAt()),
		ExpiresAt:  fromProtoTimestamp(l.GetExpiresAt()),
	}
}

func toProtoEntityLockResponse(resp RPCEntityLockResponse) *grpcapi.EntityLockResponse {
	out := &grpcapi.EntityLockResponse{
		Conflict:        resp.Conflict,
		RequestedFile:   resp.RequestedFile,
		RequestedEntity: resp.RequestedEntity,
	}
	if resp.Lease.LeaseID != "" || resp.Lease.FilePath != "" {
		out.Lease = toProtoEntityLease(resp.Lease)
	}
	if resp.Conflict {
		out.Holder = toProtoEntityLease(resp.Holder)
	}
	return out
}

func toProtoSearchResults(results []SearchResult) []*grpcapi.SearchResult {
	if len(results) == 0 {
		return nil
	}
	out := make([]*grpcapi.SearchResult, len(results))
	for i, result := range results {
		// Metadata is aliased, not cloned: the proto response is only
		// marshaled (read-only) by gRPC and then discarded, while the
		// SearchResults were freshly built for this call.
		out[i] = &grpcapi.SearchResult{
			Id:       result.ID,
			Score:    result.Score,
			Text:     result.Text,
			Metadata: result.Metadata,
			Version:  result.Version,
		}
	}
	return out
}

func fromProtoSearchResults(results []*grpcapi.SearchResult) []SearchResult {
	if len(results) == 0 {
		return nil
	}
	out := make([]SearchResult, len(results))
	for i, result := range results {
		// Metadata is aliased, not cloned: results come from a fresh
		// per-call response that is discarded after conversion, so the
		// returned SearchResult exclusively owns the map (callers may
		// mutate it without corrupting any shared state). A nil/empty
		// wire map stays nil/empty exactly as cloneMetadata produced.
		out[i] = SearchResult{
			ID:       result.GetId(),
			Score:    result.GetScore(),
			Text:     result.GetText(),
			Metadata: result.GetMetadata(),
			Version:  result.GetVersion(),
		}
	}
	return out
}

// toProtoQuantized maps a wal.QuantizedVector onto the wire message. Norm is
// always sent as a present pointer (B1): the field is `optional float` so a
// genuine zero vector transmits presence=true, value 0, distinguishable on
// the wire from an old peer that predates this field entirely.
func toProtoQuantized(qv *walpkg.QuantizedVector) *grpcapi.QuantizedVector {
	if qv == nil {
		return nil
	}
	norm := qv.Norm
	return &grpcapi.QuantizedVector{
		Mse:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    &norm,
	}
}

// fromProtoQuantized maps the wire message onto a wal.QuantizedVector.
//
// Norm is presence-aware (B1): a nil pointer means the peer predates the
// norm field entirely (a rolling upgrade from an old binary), and defaults
// to 1 (unit-space), matching every at-rest reader's legacy default. A
// present value is validated (m1): NaN, Inf, or negative is rejected,
// mirroring turboquant's own wire codec (wire.go:144) — a negative norm
// silently inverts ScoreUpperBound into a lower bound and drops real top-k
// members, so this must never be constructed from untrusted wire input.
func fromProtoQuantized(qv *grpcapi.QuantizedVector) (*walpkg.QuantizedVector, error) {
	if qv == nil {
		return nil, nil
	}
	norm := float32(1) // absent: peer predates norm presence, default to unit-space
	if qv.Norm != nil {
		norm = *qv.Norm
		if math.IsNaN(float64(norm)) || math.IsInf(float64(norm), 0) || norm < 0 {
			return nil, fmt.Errorf("corkscrewdb: invalid quantized vector norm %v", norm)
		}
	}
	return &walpkg.QuantizedVector{
		MSE:     append([]byte(nil), qv.GetMse()...),
		Signs:   append([]byte(nil), qv.GetSigns()...),
		ResNorm: qv.GetResNorm(),
		Norm:    norm,
	}, nil
}

func toProtoSparseBlock(sb *walpkg.SparseBlock) *grpcapi.SparseBlock {
	if sb == nil {
		return nil
	}
	return &grpcapi.SparseBlock{
		Indices: append([]uint32(nil), sb.Indices...),
		Values:  append([]float32(nil), sb.Values...),
	}
}

func fromProtoSparseBlock(sb *grpcapi.SparseBlock) *walpkg.SparseBlock {
	if sb == nil {
		return nil
	}
	return &walpkg.SparseBlock{
		Indices: append([]uint32(nil), sb.GetIndices()...),
		Values:  append([]float32(nil), sb.GetValues()...),
	}
}

func toProtoChildVectors(children []walpkg.ChildVector) []*grpcapi.ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]*grpcapi.ChildVector, len(children))
	for i, child := range children {
		out[i] = &grpcapi.ChildVector{
			Id:        child.ID,
			Quantized: toProtoQuantized(child.Quantized),
			Dim:       uint32(child.Dim),
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
		}
	}
	return out
}

func fromProtoChildVectors(children []*grpcapi.ChildVector) ([]walpkg.ChildVector, error) {
	if len(children) == 0 {
		return nil, nil
	}
	out := make([]walpkg.ChildVector, len(children))
	for i, child := range children {
		qv, err := fromProtoQuantized(child.GetQuantized())
		if err != nil {
			return nil, fmt.Errorf("corkscrewdb: child %q: %w", child.GetId(), err)
		}
		out[i] = walpkg.ChildVector{
			ID:        child.GetId(),
			Quantized: qv,
			Dim:       int(child.GetDim()),
			Text:      child.GetText(),
			Metadata:  cloneMetadata(child.GetMetadata()),
		}
	}
	return out, nil
}

func toProtoVersions(versions []Version) []*grpcapi.Version {
	if len(versions) == 0 {
		return nil
	}
	out := make([]*grpcapi.Version, len(versions))
	for i, version := range versions {
		out[i] = &grpcapi.Version{
			Quantized:    toProtoQuantized(toWALQuantized(version.Quantized)),
			RawHash:      append([]byte(nil), version.RawHash...),
			Sparse:       toProtoSparseBlock(toWALSparse(version.Sparse)),
			Children:     toProtoChildVectors(toWALChildren(version.Children)),
			Text:         version.Text,
			Metadata:     cloneMetadata(version.Metadata),
			LamportClock: version.LamportClock,
			ActorId:      version.ActorID,
			WallClock:    toProtoTimestamp(version.WallClock),
			Tombstone:    version.Tombstone,
		}
	}
	return out
}

func fromProtoVersions(versions []*grpcapi.Version) ([]Version, error) {
	if len(versions) == 0 {
		return nil, nil
	}
	out := make([]Version, len(versions))
	for i, version := range versions {
		qv, err := fromProtoQuantized(version.GetQuantized())
		if err != nil {
			return nil, err
		}
		children, err := fromProtoChildVectors(version.GetChildren())
		if err != nil {
			return nil, err
		}
		out[i] = Version{
			Quantized:    fromWALQuantized(qv),
			RawHash:      append([]byte(nil), version.GetRawHash()...),
			Sparse:       fromWALSparse(fromProtoSparseBlock(version.GetSparse())),
			Children:     fromWALChildren(children),
			Text:         version.GetText(),
			Metadata:     cloneMetadata(version.GetMetadata()),
			LamportClock: version.GetLamportClock(),
			ActorID:      version.GetActorId(),
			WallClock:    fromProtoTimestamp(version.GetWallClock()),
			Tombstone:    version.GetTombstone(),
		}
	}
	return out, nil
}

func toProtoPullEntriesResponse(resp RPCPullEntriesResponse) *grpcapi.PullEntriesResponse {
	out := &grpcapi.PullEntriesResponse{
		LatestClock: resp.LatestClock,
		HasMore:     resp.HasMore,
	}
	if len(resp.Entries) == 0 {
		return out
	}
	out.Entries = make([]*grpcapi.ReplicaEntry, len(resp.Entries))
	for i, entry := range resp.Entries {
		out.Entries[i] = &grpcapi.ReplicaEntry{
			Kind:         uint32(entry.Kind),
			CollectionId: entry.CollectionID,
			VectorId:     entry.VectorID,
			Quantized:    toProtoQuantized(entry.Quantized),
			Dim:          uint32(entry.Dim),
			RawHash:      append([]byte(nil), entry.RawHash...),
			Sparse:       toProtoSparseBlock(entry.Sparse),
			Children:     toProtoChildVectors(entry.Children),
			Text:         entry.Text,
			Metadata:     cloneMetadata(entry.Metadata),
			LamportClock: entry.LamportClock,
			ActorId:      entry.ActorID,
			WallClock:    toProtoTimestamp(entry.WallClock),
		}
	}
	return out
}

func fromProtoPullEntriesResponse(resp *grpcapi.PullEntriesResponse) (RPCPullEntriesResponse, error) {
	if resp == nil {
		return RPCPullEntriesResponse{}, nil
	}
	out := RPCPullEntriesResponse{
		LatestClock: resp.GetLatestClock(),
		HasMore:     resp.GetHasMore(),
	}
	if len(resp.GetEntries()) == 0 {
		return out, nil
	}
	out.Entries = make([]RPCReplicaEntry, len(resp.GetEntries()))
	for i, entry := range resp.GetEntries() {
		qv, err := fromProtoQuantized(entry.GetQuantized())
		if err != nil {
			return RPCPullEntriesResponse{}, err
		}
		children, err := fromProtoChildVectors(entry.GetChildren())
		if err != nil {
			return RPCPullEntriesResponse{}, err
		}
		out.Entries[i] = RPCReplicaEntry{
			Kind:         uint8(entry.GetKind()),
			CollectionID: entry.GetCollectionId(),
			VectorID:     entry.GetVectorId(),
			Quantized:    qv,
			Dim:          int(entry.GetDim()),
			RawHash:      append([]byte(nil), entry.GetRawHash()...),
			Sparse:       fromProtoSparseBlock(entry.GetSparse()),
			Children:     children,
			Text:         entry.GetText(),
			Metadata:     cloneMetadata(entry.GetMetadata()),
			LamportClock: entry.GetLamportClock(),
			ActorID:      entry.GetActorId(),
			WallClock:    fromProtoTimestamp(entry.GetWallClock()),
		}
	}
	return out, nil
}

func toProtoPullSnapshotResponse(resp RPCPullSnapshotResponse) *grpcapi.PullSnapshotResponse {
	out := &grpcapi.PullSnapshotResponse{
		Collection:    resp.Collection,
		BitWidth:      int32(resp.BitWidth),
		Seed:          resp.Seed,
		Dim:           int32(resp.Dim),
		MaxLamport:    resp.MaxLamport,
		RawStore:      resp.RawStore,
		SparseEnabled: resp.SparseEnabled,
	}
	if len(resp.Records) == 0 {
		return out
	}
	out.Records = make([]*grpcapi.SnapshotRecord, len(resp.Records))
	for i, record := range resp.Records {
		item := &grpcapi.SnapshotRecord{
			Id:       record.ID,
			Versions: make([]*grpcapi.SnapshotVersion, len(record.Versions)),
		}
		for j, version := range record.Versions {
			item.Versions[j] = &grpcapi.SnapshotVersion{
				Quantized:    toProtoQuantized(version.Quantized),
				RawHash:      append([]byte(nil), version.RawHash...),
				Sparse:       toProtoSparseBlock(version.Sparse),
				Children:     toProtoChildVectors(version.Children),
				Text:         version.Text,
				Metadata:     cloneMetadata(version.Metadata),
				LamportClock: version.LamportClock,
				ActorId:      version.ActorID,
				WallClock:    toProtoTimestamp(version.WallClock),
				Tombstone:    version.Tombstone,
			}
		}
		out.Records[i] = item
	}
	return out
}

func fromProtoPullSnapshotResponse(resp *grpcapi.PullSnapshotResponse) (RPCPullSnapshotResponse, error) {
	if resp == nil {
		return RPCPullSnapshotResponse{}, nil
	}
	out := RPCPullSnapshotResponse{
		Collection:    resp.GetCollection(),
		BitWidth:      int(resp.GetBitWidth()),
		Seed:          resp.GetSeed(),
		Dim:           int(resp.GetDim()),
		MaxLamport:    resp.GetMaxLamport(),
		RawStore:      resp.GetRawStore(),
		SparseEnabled: resp.GetSparseEnabled(),
	}
	if len(resp.GetRecords()) == 0 {
		return out, nil
	}
	out.Records = make([]RPCSnapshotRecord, len(resp.GetRecords()))
	for i, record := range resp.GetRecords() {
		item := RPCSnapshotRecord{
			ID:       record.GetId(),
			Versions: make([]RPCSnapshotVersion, len(record.GetVersions())),
		}
		for j, version := range record.GetVersions() {
			qv, err := fromProtoQuantized(version.GetQuantized())
			if err != nil {
				return RPCPullSnapshotResponse{}, err
			}
			children, err := fromProtoChildVectors(version.GetChildren())
			if err != nil {
				return RPCPullSnapshotResponse{}, err
			}
			item.Versions[j] = RPCSnapshotVersion{
				Quantized:    qv,
				Dim:          int(resp.GetDim()),
				RawHash:      append([]byte(nil), version.GetRawHash()...),
				Sparse:       fromProtoSparseBlock(version.GetSparse()),
				Children:     children,
				Text:         version.GetText(),
				Metadata:     cloneMetadata(version.GetMetadata()),
				LamportClock: version.GetLamportClock(),
				ActorID:      version.GetActorId(),
				WallClock:    fromProtoTimestamp(version.GetWallClock()),
				Tombstone:    version.GetTombstone(),
			}
		}
		out.Records[i] = item
	}
	return out, nil
}

func toProtoTimestamp(ts time.Time) *timestamppb.Timestamp {
	if ts.IsZero() {
		return nil
	}
	return timestamppb.New(ts)
}

func fromProtoTimestamp(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime().UTC()
}

var _ remoteClient = (*grpcClient)(nil)
