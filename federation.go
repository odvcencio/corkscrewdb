package corkscrewdb

import (
	"errors"
	"io"
	"net"
	"sort"
	"strings"
)

// routingSnapshot is an immutable view of everything federation routing
// needs: the local member id, peers, resolved shard layouts (current and
// rebalance-pending), legacy hash-mod members, and the remote shard
// targets. It is rebuilt and swapped atomically under db.mu whenever
// serveAddr, peers, manifest.Shards, or the rebalance state mutates, so the
// hot paths (shouldFederate, remoteShardTargets, ownerFor, isLocalOwner,
// isFrozenKey) read it lock-free with no locking and no allocation. All
// slices and shard owners inside are fully resolved (LocalShardOwner has
// been replaced by the snapshot's localID) and layouts are sorted by Start
// range, enabling binary-search ownership lookup.
type routingSnapshot struct {
	localID           string
	peers             []string // immutable copy of db.peers at build time
	legacyMembers     []string // sorted unique [localID, peers...] (legacyShardMembers)
	shards            []ShardAssignment
	remoteTargets     []string
	rebalancePhase    rebalancePhase
	rebalancePending []ShardAssignment
}

func (db *DB) shouldFederate() bool {
	return db != nil && db.remote == nil && len(db.routeSnapshot().remoteTargets) > 0
}

func (db *DB) registerServeAddr(addr string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.serveAddr = addr
	db.refreshRoutingLocked()
}

// routeSnapshot returns the current routing snapshot lock-free. DBs built
// outside Open (Connect clients) have no stored snapshot; those are built
// on demand under a read lock from their (immutable) fields.
func (db *DB) routeSnapshot() *routingSnapshot {
	if snap := db.route.Load(); snap != nil {
		return snap
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.buildRoutingSnapshotLocked()
}

// refreshRoutingLocked rebuilds the routing snapshot from current fields
// and swaps it in atomically. Caller must hold db.mu (write).
func (db *DB) refreshRoutingLocked() {
	db.route.Store(db.buildRoutingSnapshotLocked())
}

// buildRoutingSnapshotLocked constructs a routingSnapshot from the DB's
// current serveAddr/peers/manifest/rebalance fields. Caller must hold db.mu
// (read or write) — or the DB must not yet be published (Open construction).
func (db *DB) buildRoutingSnapshotLocked() *routingSnapshot {
	localID := db.localMemberIDLocked()
	peers := append([]string(nil), db.peers...)

	members := make([]string, 0, len(peers)+1)
	members = append(members, localID)
	members = append(members, peers...)
	sort.Strings(members)
	legacyMembers := members[:0]
	var prev string
	for _, member := range members {
		if member == "" || member == prev {
			continue
		}
		legacyMembers = append(legacyMembers, member)
		prev = member
	}

	shards := resolveShardLayout(db.manifest.Shards, localID)

	var remoteTargets []string
	if len(shards) == 0 {
		seen := make(map[string]struct{}, len(peers))
		for _, peer := range peers {
			if peer == "" || peer == localID {
				continue
			}
			if _, ok := seen[peer]; ok {
				continue
			}
			seen[peer] = struct{}{}
			remoteTargets = append(remoteTargets, peer)
		}
	} else {
		seen := make(map[string]struct{}, len(shards))
		for _, shard := range shards {
			owner := shard.Owner
			if owner == "" || owner == localID {
				continue
			}
			if _, ok := seen[owner]; ok {
				continue
			}
			seen[owner] = struct{}{}
			remoteTargets = append(remoteTargets, owner)
		}
		sort.Strings(remoteTargets)
	}

	return &routingSnapshot{
		localID:          localID,
		peers:            peers,
		legacyMembers:    legacyMembers,
		shards:           shards,
		remoteTargets:    remoteTargets,
		rebalancePhase:   db.rebalance.phase,
		rebalancePending: resolveShardLayout(db.rebalance.pending, localID),
	}
}

// resolveShardLayout clones a layout with owners trimmed and LocalShardOwner
// resolved to localID, sorted by (Start, End, Owner, ID) — the same order
// normalizeShardAssignments produces — so ownership lookup can binary-search.
func resolveShardLayout(shards []ShardAssignment, localID string) []ShardAssignment {
	if len(shards) == 0 {
		return nil
	}
	out := cloneShardAssignments(shards)
	for i := range out {
		out[i].Owner = strings.TrimSpace(out[i].Owner)
		if out[i].Owner == LocalShardOwner {
			out[i].Owner = localID
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Start != out[j].Start {
			return out[i].Start < out[j].Start
		}
		if out[i].End != out[j].End {
			return out[i].End < out[j].End
		}
		if out[i].Owner != out[j].Owner {
			return out[i].Owner < out[j].Owner
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// explicitOwner binary-searches a sorted layout for the range containing
// key: O(log S), no allocation.
func explicitOwner(shards []ShardAssignment, key uint64) (string, bool) {
	lo, hi := 0, len(shards)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if shards[mid].Start <= key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	i := lo - 1
	if i < 0 || key > shards[i].End {
		return "", false
	}
	return shards[i].Owner, true
}

// ownerForLayoutKey resolves key against a snapshot layout, falling back to
// legacy hash-mod membership when no explicit range contains it. Mirrors
// ownerForLayout semantics for pre-resolved snapshot layouts.
func (s *routingSnapshot) ownerForLayoutKey(key uint64, shards []ShardAssignment) string {
	if owner, ok := explicitOwner(shards, key); ok {
		return owner
	}
	if len(s.legacyMembers) == 0 {
		return ""
	}
	return s.legacyMembers[key%uint64(len(s.legacyMembers))]
}

func (s *routingSnapshot) ownerForKey(key uint64) string {
	return s.ownerForLayoutKey(key, s.shards)
}

func (db *DB) localMemberID() string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.localMemberIDLocked()
}

// localMemberIDLocked is localMemberID without taking db.mu (caller holds it).
func (db *DB) localMemberIDLocked() string {
	if db.serveAddr != "" {
		return db.serveAddr
	}
	if db.manifest.ActorID != "" {
		return "local://" + db.manifest.ActorID
	}
	return "local://" + db.path
}

func (db *DB) legacyShardMembers() []string {
	return append([]string(nil), db.routeSnapshot().legacyMembers...)
}

// shardKey is FNV-1a 64 over collection || 0x00 || id, computed inline with
// no allocation. It is bit-identical to fnv.New64a() fed the same three\n// writes (offset basis 14695981039346656037, prime 1099511628211).
func shardKey(collection, id string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(collection); i++ {
		h ^= uint64(collection[i])
		h *= 1099511628211
	}
	h *= 1099511628211 // zero separator byte: h ^= 0 is a no-op, multiply stands
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= 1099511628211
	}
	return h
}

func (db *DB) shardAssignments() []ShardAssignment {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return cloneShardAssignments(db.manifest.Shards)
}

func (db *DB) resolveShardOwner(owner string) string {
	owner = strings.TrimSpace(owner)
	if owner == LocalShardOwner {
		return db.localMemberID()
	}
	return owner
}

func (db *DB) ownerFor(collection, id string) string {
	return db.routeSnapshot().ownerForKey(shardKey(collection, id))
}

func (db *DB) explicitOwnerForKey(key uint64) (string, bool) {
	return explicitOwner(db.routeSnapshot().shards, key)
}

func (db *DB) explicitOwnerForKeyFromAssignments(key uint64, shards []ShardAssignment) (string, bool) {
	if len(shards) == 0 {
		return "", false
	}
	// Layouts are sorted by Start (normalizeShardAssignments / resolveShardLayout),
	// so binary-search the owning range instead of scanning linearly.
	owner, ok := explicitOwner(shards, key)
	if !ok {
		return "", false
	}
	return db.resolveShardOwner(owner), true
}

func (db *DB) isLocalOwner(collection, id string) bool {
	snap := db.routeSnapshot()
	return snap.ownerForKey(shardKey(collection, id)) == snap.localID
}

func (db *DB) remoteShardTargets() []string {
	return append([]string(nil), db.routeSnapshot().remoteTargets...)
}

// peerDialCall is one in-flight cold dial to a peer address. The leader
// fills client/err and closes done; waiters read them after done closes
// (the close happens-after the writes, so no extra synchronization needed).
type peerDialCall struct {
	done   chan struct{}
	client remoteClient
	err    error
}

// peerClient returns a cached client for addr, dialing on a cold miss.
// Concurrent cold dials to the same address are deduplicated per-address
// (singleflight): exactly one goroutine dials (with no lock held) and the
// others wait for its result.
func (db *DB) peerClient(addr string) (remoteClient, error) {
	if addr == "" {
		return nil, errors.New("corkscrewdb: peer address is required")
	}

	db.mu.RLock()
	if client := db.peerClients[addr]; client != nil {
		db.mu.RUnlock()
		return client, nil
	}
	token := db.token
	localEmbedding := db.manifest.Embedding
	db.mu.RUnlock()

	// Singleflight election: join an in-flight dial for addr, or lead one.
	db.peerDialMu.Lock()
	if db.peerDial == nil {
		db.peerDial = make(map[string]*peerDialCall)
	}
	if call, ok := db.peerDial[addr]; ok {
		db.peerDialMu.Unlock()
		<-call.done
		return call.client, call.err
	}
	call := &peerDialCall{done: make(chan struct{})}
	db.peerDial[addr] = call
	db.peerDialMu.Unlock()

	client, err := db.dialPeer(addr, token, localEmbedding)

	// Publish before waking waiters: remove the in-flight entry first so a
	// caller arriving after publication takes the cache fast path (on
	// success) or starts a fresh dial (on failure), never joins a done call.
	db.peerDialMu.Lock()
	call.client, call.err = client, err
	if db.peerDial[addr] == call {
		delete(db.peerDial, addr)
	}
	db.peerDialMu.Unlock()
	close(call.done)
	return client, err
}

// dialPeer performs the actual cold dial + embedding validation for
// peerClient. It runs with no locks held.
func (db *DB) dialPeer(addr, token string, localEmbedding embeddingConfig) (remoteClient, error) {
	remote, err := Connect(addr, WithToken(token))
	if err != nil {
		return nil, err
	}
	client := remote.remote
	if client == nil {
		_ = remote.Close()
		return nil, errors.New("corkscrewdb: peer client unavailable")
	}
	if remote.manifest.Embedding != localEmbedding {
		_ = remote.Close()
		return nil, errors.New("corkscrewdb: peer embedding config mismatch")
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.peerClients == nil {
		db.peerClients = make(map[string]remoteClient)
	}
	if existing := db.peerClients[addr]; existing != nil {
		_ = client.Close()
		return existing, nil
	}
	db.peerClients[addr] = client
	return client, nil
}

// evictPeerClient drops addr's cached client after a transport failure that
// indicates the connection is closed or unhealthy, so the next peerClient call
// re-dials instead of reusing a dead client. The evicted client is closed.
// Errors that are not connection-level (e.g. application errors) are ignored.
func (db *DB) evictPeerClient(addr string, err error) {
	if err == nil || addr == "" || !isUnhealthyPeerErr(err) {
		return
	}
	db.mu.Lock()
	client := db.peerClients[addr]
	delete(db.peerClients, addr)
	db.mu.Unlock()
	if client != nil {
		_ = client.Close()
	}
}

// isUnhealthyPeerErr reports whether err means the peer connection itself is
// unusable (closed, reset, unavailable) rather than a rejected request.
func isUnhealthyPeerErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "transport is closing") ||
		strings.Contains(msg, "client connection is closing")
}

func (db *DB) closePeerClients() error {
	db.mu.Lock()
	clients := make([]remoteClient, 0, len(db.peerClients))
	for addr, client := range db.peerClients {
		if client != nil {
			clients = append(clients, client)
		}
		delete(db.peerClients, addr)
	}
	db.mu.Unlock()
	// Drop any in-flight dial bookkeeping; the leader still owns its call
	// record and closes done for its waiters.
	db.peerDialMu.Lock()
	db.peerDial = nil
	db.peerDialMu.Unlock()

	var errs []error
	for _, client := range clients {
		if err := client.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func mergeSearchResultSets(k int, sets ...[]SearchResult) []SearchResult {
	if k <= 0 {
		return nil
	}
	// Fast path: single shard, no merge needed.
	if len(sets) == 1 {
		if len(sets[0]) > k {
			return sets[0][:k]
		}
		return sets[0]
	}
	// Merge with dedup by ID, keeping the highest-scoring version.
	total := 0
	for _, set := range sets {
		total += len(set)
	}
	merged := make(map[string]SearchResult, total)
	for _, set := range sets {
		for _, result := range set {
			if current, ok := merged[result.ID]; ok {
				switch {
				case result.Score > current.Score:
					merged[result.ID] = result
				case result.Score == current.Score && result.Version > current.Version:
					merged[result.ID] = result
				}
				continue
			}
			merged[result.ID] = result
		}
	}
	results := make([]SearchResult, 0, len(merged))
	for _, result := range merged {
		results = append(results, result)
	}
	sortSearchResults(results)
	if len(results) > k {
		results = results[:k]
	}
	return results
}
