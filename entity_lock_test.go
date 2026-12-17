package corkscrewdb

import (
	"container/list"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const sampleGoLockSource = `package router

type Server struct {
	addr string
}

func (s *Server) HandleHealth() string {
	return "ok"
}

func ParseHTTPRequest(raw string) string {
	return raw
}
`

const samplePyLockSource = `class AuthService:
    def verify_token(self, token):
        return bool(token)

    def revoke_token(self, token):
        return True

def standalone_helper(x):
    return x + 1
`

func TestEntityLockConcurrentDisjointAndConflict(t *testing.T) {
	mgr := NewEntityLockManager()
	src := []byte(sampleGoLockSource)

	// Agent A locks HandleHealth while Agent B locks ParseHTTPRequest in the SAME file.
	leaseA, err := mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   "HandleHealth",
		Source:   src,
		Owner:    "agent-a",
		TTL:      10 * time.Second,
	})
	if err != nil {
		t.Fatalf("agent-a Acquire(HandleHealth): %v", err)
	}
	if leaseA.Entity != "method:HandleHealth" && leaseA.Entity != "function:HandleHealth" && !strings.Contains(leaseA.Entity, "HandleHealth") {
		t.Fatalf("unexpected leaseA entity: %q", leaseA.Entity)
	}

	leaseB, err := mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   "ParseHTTPRequest",
		Source:   src,
		Owner:    "agent-b",
		TTL:      10 * time.Second,
	})
	if err != nil {
		t.Fatalf("agent-b Acquire(ParseHTTPRequest) in same file should succeed: %v", err)
	}
	if leaseB.StartByte <= leaseA.EndByte {
		t.Fatalf("expected disjoint AST byte spans, got A=[%d,%d) B=[%d,%d)",
			leaseA.StartByte, leaseA.EndByte, leaseB.StartByte, leaseB.EndByte)
	}

	// Agent C trying to lock ParseHTTPRequest must conflict with ErrEntityLocked.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   "ParseHTTPRequest",
		Source:   src,
		Owner:    "agent-c",
	})
	if !errors.Is(err, ErrEntityLocked) {
		t.Fatalf("agent-c conflict err = %v, want ErrEntityLocked", err)
	}
	var conflict *EntityLockConflictError
	if !errors.As(err, &conflict) || conflict.Holder.Owner != "agent-b" {
		t.Fatalf("expected EntityLockConflictError pointing to agent-b, got %+v", err)
	}

	// Whole-file lock by agent-c must fail while agent-a/agent-b hold entity locks.
	_, err = mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   "*",
		Source:   src,
		Owner:    "agent-c",
	})
	if !errors.Is(err, ErrEntityLocked) {
		t.Fatalf("whole-file lock conflict err = %v, want ErrEntityLocked", err)
	}

	// Same owner renewing/re-acquiring the same entity succeeds.
	renewed, err := mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   leaseA.Entity,
		Source:   src,
		Owner:    "agent-a",
		TTL:      20 * time.Second,
	})
	if err != nil || renewed.LeaseID != leaseA.LeaseID {
		t.Fatalf("re-entrant acquire err=%v renewed=%+v want leaseID=%s", err, renewed, leaseA.LeaseID)
	}

	// Releasing agent-b allows agent-c to claim ParseHTTPRequest.
	if err := mgr.Release(leaseB.LeaseID, "agent-b"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := mgr.Acquire(EntityLockRequest{
		FilePath: "pkg/router.go",
		Entity:   "ParseHTTPRequest",
		Source:   src,
		Owner:    "agent-c",
	}); err != nil {
		t.Fatalf("agent-c Acquire after release: %v", err)
	}
}

func TestEntityLockNestedClassMethodOverlapAndTTLExpiry(t *testing.T) {
	mgr := NewEntityLockManager()
	now := time.Unix(1_700_000_000, 0).UTC()
	mgr.nowFn = func() time.Time { return now }

	pySrc := []byte(samplePyLockSource)

	// Agent A locks verify_token inside AuthService.
	leaseMethod, err := mgr.Acquire(EntityLockRequest{
		FilePath: "auth/service.py",
		Entity:   "AuthService.verify_token",
		Source:   pySrc,
		Owner:    "agent-a",
		TTL:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Acquire verify_token: %v", err)
	}

	// Agent B can lock sibling method revoke_token inside AuthService concurrently!
	if _, err := mgr.Acquire(EntityLockRequest{
		FilePath: "auth/service.py",
		Entity:   "AuthService.revoke_token",
		Source:   pySrc,
		Owner:    "agent-b",
		TTL:      5 * time.Second,
	}); err != nil {
		t.Fatalf("Acquire sibling method revoke_token: %v", err)
	}

	// Agent C trying to lock enclosing class AuthService must conflict due to byte-span overlap.
	if _, err := mgr.Acquire(EntityLockRequest{
		FilePath: "auth/service.py",
		Entity:   "AuthService",
		Source:   pySrc,
		Owner:    "agent-c",
		TTL:      5 * time.Second,
	}); !errors.Is(err, ErrEntityLocked) {
		t.Fatalf("expected enclosing class conflict with method lock, got %v", err)
	}

	// Renew verify_token, advance clock past initial TTL but before renewed TTL.
	if _, err := mgr.Renew(leaseMethod.LeaseID, "agent-a", 20*time.Second); err != nil {
		t.Fatalf("Renew: %v", err)
	}
	now = now.Add(6 * time.Second)
	// revoke_token expired, verify_token is still alive!
	active := mgr.List("auth/service.py")
	if len(active) != 1 || active[0].LeaseID != leaseMethod.LeaseID {
		t.Fatalf("active leases after 6s = %+v, want only renewed verify_token", active)
	}
}

func TestPutCodeFileAndHybridSearch(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "code.csdb"), WithProvider(&countingBatchProvider{dim: 32}))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	coll := db.Collection("repo", WithBitWidth(4), WithAutoBM25())
	entities, err := coll.PutCodeFile("pkg/router.go", []byte(sampleGoLockSource), map[string]string{"repo": "corkscrew"})
	if err != nil {
		t.Fatalf("PutCodeFile: %v", err)
	}
	if len(entities) < 3 {
		t.Fatalf("expected >= 3 extracted Go entities (Server, HandleHealth, ParseHTTPRequest), got %d: %+v", len(entities), entities)
	}

	hits, err := coll.SearchMulti(MultiQuery{
		Text:    "parse http request",
		Filters: []FilterOption{Filter("language", "go")},
	}, 3)
	if err != nil {
		t.Fatalf("SearchMulti: %v", err)
	}
	if len(hits) == 0 || !strings.Contains(hits[0].ID, "ParseHTTPRequest") {
		t.Fatalf("expected top hit for ParseHTTPRequest, got %+v", hits)
	}
}

func TestEntityLockFenceTokenMonotonic(t *testing.T) {
	mgr := NewEntityLockManager()
	var last uint64
	for i, name := range []string{"HandleHealth", "ParseHTTPRequest", "*"} {
		file := "pkg/fence.go"
		if name == "*" {
			file = "pkg/fence_whole.go"
		}
		lease, err := mgr.Acquire(EntityLockRequest{
			FilePath: file,
			Entity:   name,
			Source:   []byte(sampleGoLockSource),
			Owner:    "agent-" + string(rune('a'+i)),
			TTL:      time.Minute,
		})
		if err != nil {
			t.Fatalf("Acquire(%s): %v", name, err)
		}
		if lease.FenceToken <= last {
			t.Fatalf("FenceToken not monotonic: %d after %d", lease.FenceToken, last)
		}
		last = lease.FenceToken
	}
}

func TestExtractCodeEntitiesASTCacheHit(t *testing.T) {
	src := []byte(sampleGoLockSource)
	first, err := extractCodeEntities("pkg/cache_hit.go", src, true)
	if err != nil {
		t.Fatal(err)
	}
	key := astCacheKey("pkg/cache_hit.go", src)
	if _, ok := astCacheGet(key); !ok {
		t.Fatal("expected AST cache entry after first extraction")
	}
	second, err := extractCodeEntities("pkg/cache_hit.go", src, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) == 0 || len(first) != len(second) {
		t.Fatalf("cache hit mismatch: %d vs %d entities", len(first), len(second))
	}
	for i := range first {
		if first[i] != second[i] {
			t.Fatalf("entity %d differs on cache hit: %+v vs %+v", i, first[i], second[i])
		}
	}
	// Mutating a returned slice must not corrupt the cache.
	second[0].Name = "mutated"
	third, _ := extractCodeEntities("pkg/cache_hit.go", src, true)
	if third[0].Name == "mutated" {
		t.Fatal("cache returned shared slice to caller")
	}
}

func TestExtractCodeEntitiesASTCachePreservesSource(t *testing.T) {
	src := []byte(sampleGoLockSource)
	withoutSrc, err := extractCodeEntities("pkg/cache_source_order.go", src, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(withoutSrc) < 3 {
		t.Fatalf("expected >= 3 entities without source, got %d", len(withoutSrc))
	}
	for i, e := range withoutSrc {
		if e.Source != "" {
			t.Fatalf("expected empty Source when includeSource=false at %d, got %q", i, e.Source)
		}
	}
	withSrc, err := extractCodeEntities("pkg/cache_source_order.go", src, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(withSrc) < 3 {
		t.Fatalf("expected >= 3 entities with source, got %d", len(withSrc))
	}
	for i, e := range withSrc {
		if strings.TrimSpace(e.Source) == "" {
			t.Fatalf("expected non-empty Source when includeSource=true at %d", i)
		}
	}
}

func TestASTCacheByteBudgetEvictsLeastRecentlyUsed(t *testing.T) {
	astCache.Lock()
	oldList, oldItems, oldBytes := astCache.ll, astCache.items, astCache.bytes
	astCache.ll = list.New()
	astCache.items = make(map[[32]byte]*list.Element)
	astCache.bytes = 0
	astCache.Unlock()
	t.Cleanup(func() {
		astCache.Lock()
		astCache.ll, astCache.items, astCache.bytes = oldList, oldItems, oldBytes
		astCache.Unlock()
	})

	// Four near-limit entries fit; adding a fifth exceeds the byte budget.
	source := strings.Repeat("x", astCacheMaxBytes/4-256)
	var keys [5][32]byte
	for i := 0; i < 4; i++ {
		keys[i][0] = byte(i + 1)
		astCachePut(keys[i], []CodeEntity{{Source: source}})
	}
	if _, ok := astCacheGet(keys[0]); !ok {
		t.Fatal("expected oldest entry to exist before refreshing its LRU position")
	}
	keys[4][0] = 5
	astCachePut(keys[4], []CodeEntity{{Source: source}})
	if _, ok := astCacheGet(keys[0]); !ok {
		t.Fatal("recently used entry was evicted instead of the least-recently-used entry")
	}
	if _, ok := astCacheGet(keys[1]); ok {
		t.Fatal("least-recently-used entry survived byte-budget eviction")
	}
	astCache.Lock()
	defer astCache.Unlock()
	if astCache.bytes > astCacheMaxBytes {
		t.Fatalf("cache byte size = %d, exceeds budget %d", astCache.bytes, astCacheMaxBytes)
	}
}
