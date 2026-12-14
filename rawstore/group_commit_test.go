package rawstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

func TestGroupCommitCoalescesConcurrentPuts(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const writers, perWriter = 8, 20
	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				raw := floatBytes(float32(w), float32(i), 7)
				k, err := s.Put(raw)
				if err != nil {
					errs <- err
					continue
				}
				got, err := s.Get(k)
				if err != nil || !bytes.Equal(got, raw) {
					errs <- fmt.Errorf("get after put: %v", err)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	st := s.Stats()
	if st.Puts != writers*perWriter {
		t.Fatalf("Puts = %d, want %d", st.Puts, writers*perWriter)
	}
	if st.Fsyncs == 0 || st.Fsyncs > st.Puts {
		t.Fatalf("Fsyncs = %d (puts %d)", st.Fsyncs, st.Puts)
	}
	// Durability: reopen and every blob must be readable.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(s2.index) != writers*perWriter {
		t.Fatalf("reopen index size = %d, want %d", len(s2.index), writers*perWriter)
	}
}

func TestPutBatchDedupAndStats(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, b := floatBytes(1), floatBytes(2)
	keys, err := s.PutBatch([][]byte{a, b, a})
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || !bytes.Equal(keys[0], keys[2]) {
		t.Fatalf("keys = %x", keys)
	}
	if st := s.Stats(); st.Puts != 2 || st.Dedups != 1 {
		t.Fatalf("stats after batch = %+v", st)
	}
	if _, err := s.Put(a); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Dedups != 2 {
		t.Fatalf("dedup fast path not counted: %+v", st)
	}
	if empty, err := s.PutBatch(nil); err != nil || empty != nil {
		t.Fatalf("empty batch = %v, %v", empty, err)
	}
}

// TestGetNonBlockingDuringCommit verifies Get is not blocked by an in-flight
// fsync: the write lock is never held across Sync, so reads of already-indexed
// blobs keep completing while a large write batch is being committed.
func TestGetNonBlockingDuringCommit(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := floatBytes(42, 42)
	k, err := s.Put(base)
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var reads atomic.Int64
	var readErr atomic.Pointer[error]
	var rwg sync.WaitGroup
	for r := 0; r < 4; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, err := s.Get(k)
				if err != nil || !bytes.Equal(got, base) {
					e := fmt.Errorf("concurrent get: %v", err)
					readErr.Store(&e)
					return
				}
				reads.Add(1)
			}
		}()
	}

	var wwg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wwg.Add(1)
		go func(w int) {
			defer wwg.Done()
			for i := 0; i < 30; i++ {
				if _, err := s.Put(floatBytes(float32(w), float32(i), 1)); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wwg.Wait()
	close(stop)
	rwg.Wait()
	if e := readErr.Load(); e != nil {
		t.Fatal(*e)
	}
	if reads.Load() == 0 {
		t.Fatal("no reads completed during writes")
	}
}

// TestCleanCloseSkipsFsync: a store with no unsynced bytes closes without
// issuing a Sync on the active segment.
func TestCleanCloseSkipsFsync(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(floatBytes(5)); err != nil {
		t.Fatal(err)
	}
	if s.dirty {
		t.Fatal("expected dirty=false after Put's commit round")
	}
	before := s.Stats().Fsyncs
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if after := s.Stats().Fsyncs; after != before {
		t.Fatalf("clean Close issued %d fsync(s)", after-before)
	}
}

func TestColdFetcherServesEvictedSegment(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := floatBytes(3, 1, 4, 1, 5)
	k, err := s.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	// Force a second segment so segment 1 is sealed and evictable.
	s.mu.Lock()
	if err := s.rotateLocked(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()
	seg := s.index[[32]byte(k)].segment
	if seg == s.activeNum {
		t.Fatal("blob unexpectedly in active segment")
	}

	// Remote copy: the segment bytes as they exist on disk.
	remote, err := os.ReadFile(segmentPath(dir, seg))
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	s.SetColdFetcher(func(ctx context.Context, segment int, offset int64, length uint32) ([]byte, error) {
		calls.Add(1)
		if segment != seg {
			return nil, fmt.Errorf("unexpected segment %d", segment)
		}
		end := offset + int64(length)
		if end > int64(len(remote)) {
			return nil, errors.New("out of range")
		}
		return append([]byte(nil), remote[offset:end]...), nil
	})
	if err := s.EvictSegment(seg); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetInto(k, nil)
	if err != nil || !bytes.Equal(got, v) {
		t.Fatalf("cold get: %x err=%v", got, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("fetcher calls = %d, want 1", calls.Load())
	}
	if st := s.Stats(); st.RemoteFetches != 1 {
		t.Fatalf("RemoteFetches = %d", st.RemoteFetches)
	}
	// Active-segment eviction is refused.
	if err := s.EvictSegment(s.activeNum); err == nil {
		t.Fatal("evicting active segment should fail")
	}
	_ = s.Close()
}

func TestColdFetcherTamperDetected(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := floatBytes(9, 8, 7)
	k, err := s.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	if err := s.rotateLocked(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()
	seg := s.index[[32]byte(k)].segment

	s.SetColdFetcher(func(ctx context.Context, segment int, offset int64, length uint32) ([]byte, error) {
		bad := floatBytes(0, 0, 0) // same length, wrong content
		return bad, nil
	})
	if err := s.EvictSegment(seg); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(k); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("tampered remote bytes: err = %v, want ErrIntegrity", err)
	}
	// Short/long remote payloads are rejected too.
	s.SetColdFetcher(func(ctx context.Context, segment int, offset int64, length uint32) ([]byte, error) {
		return []byte{1}, nil
	})
	if _, err := s.Get(k); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("short remote bytes: err = %v, want ErrIntegrity", err)
	}
	_ = s.Close()
}

func TestGCSetReclaimsDeadBlobs(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	live, err := s.Put(floatBytes(1))
	if err != nil {
		t.Fatal(err)
	}
	dead, err := s.Put(floatBytes(2))
	if err != nil {
		t.Fatal(err)
	}
	var a [32]byte
	copy(a[:], live)
	if err := s.GCSet(map[[32]byte]struct{}{a: {}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(dead); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dead blob after GCSet: err = %v", err)
	}
	if got, err := s.Get(live); err != nil || !bytes.Equal(got, floatBytes(1)) {
		t.Fatalf("live blob after GCSet: %x %v", got, err)
	}
}
