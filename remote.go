package corkscrewdb

import (
	"context"
	"time"
)

// remoteClient abstracts the transport layer for remote DB operations.
// Implemented by *grpcClient over gRPC.
type remoteClient interface {
	Info() (RPCInfoResponse, error)
	EnsureCollection(req RPCEnsureCollectionRequest) error
	DropCollection(name string) error
	Put(collection, id string, entry Entry, internal bool) error
	PutBatch(collection string, entries []BatchEntry, internal bool) error
	PutVector(collection, id string, vector []float32, text string, metadata map[string]string, internal bool) error
	Delete(collection, id string, internal bool) error
	Search(collection, query string, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error)
	SearchVector(collection string, query []float32, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error)
	SearchPrefix(collection, query string, prefixDim, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error)
	SearchPrefixVector(collection string, queryPrefix []float32, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error)
	SearchMulti(req RPCSearchMultiRequest) ([]SearchResult, error)
	SearchBM25(collection, query string, k int, filters []FilterOption, useAt bool, atLamport uint64, internal bool) ([]SearchResult, error)
	History(collection, id string, useAt bool, atLamport uint64, internal bool) ([]Version, error)
	PullEntries(req RPCPullEntriesRequest) (RPCPullEntriesResponse, error)
	StreamEntries(ctx context.Context, req RPCPullEntriesRequest, onResponse func(RPCPullEntriesResponse) error) error
	PullSnapshot(req RPCPullSnapshotRequest) (RPCPullSnapshotResponse, error)
	GetRaw(collection string, hash []byte) ([]byte, error)
	PrepareRebalance(shards []ShardAssignment, epoch uint64, coordinator string) error
	CommitRebalance(shards []ShardAssignment, epoch uint64) error
	PruneRebalance(shards []ShardAssignment, epoch uint64) error
	FreezeRebalance(shards []ShardAssignment, epoch uint64, coordinator string) error
	AbortRebalance(epoch uint64) error
	ResolveRebalance(epoch uint64) (RPCResolveRebalanceResponse, error)
	AcquireEntityLock(req EntityLockRequest) (EntityLease, error)
	RenewEntityLock(leaseID, owner string, ttl time.Duration) (EntityLease, error)
	ReleaseEntityLock(leaseID, owner string) error
	ListEntityLocks(filePath string) ([]EntityLease, error)
	Close() error
}
