package rawstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func putF32(b []byte, v float32) { binary.LittleEndian.PutUint32(b, math.Float32bits(v)) }

func floatBytes(vals ...float32) []byte {
	out := make([]byte, len(vals)*4)
	for i, v := range vals {
		putF32(out[i*4:], v)
	}
	return out
}

func TestPutGetDedupReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := floatBytes(1, 2, 3)
	k1, err := s.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := s.Put(v) // dedup: same key, no new blob
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(k1, k2) {
		t.Fatal("dedup must return identical key")
	}
	got, err := s.Get(k1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, v) {
		t.Fatalf("get mismatch: %x", got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen rebuilds the in-memory index from segment scan.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	got2, err := s2.Get(k1)
	if err != nil || !bytes.Equal(got2, v) {
		t.Fatalf("reopen get mismatch: %x err=%v", got2, err)
	}
}

func TestStoreTruncatesTornTrailingFrameOnReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	valueA := floatBytes(1, 2, 3)
	keyA, err := s.Put(valueA)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(segmentPath(dir, 1), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, keyLen+2)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	valueB := floatBytes(4, 5, 6)
	keyB, err := s.Put(valueB)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, item := range []struct{ key, value []byte }{{keyA, valueA}, {keyB, valueB}} {
		got, err := s.Get(item.key)
		if err != nil || !bytes.Equal(got, item.value) {
			t.Fatalf("Get(%x) = %x, %v; want %x", item.key, got, err, item.value)
		}
	}
}

func TestStorePutAfterCloseReturnsErrClosed(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(floatBytes(1, 2)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Put after Close err = %v, want os.ErrClosed", err)
	}
}

func TestGetDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	k, _ := s.Put(floatBytes(9, 8, 7))
	_ = s.Close()
	// Corrupt the only segment's value bytes (last 4 bytes of the frame).
	seg := filepath.Join(dir, "raw-000001.rvs")
	raw, _ := os.ReadFile(seg)
	raw[len(raw)-1] ^= 0xFF
	_ = os.WriteFile(seg, raw, 0o644)
	s2, _ := Open(dir)
	if _, err := s2.Get(k); err == nil {
		t.Fatal("expected corruption error from re-hash mismatch")
	}
}

func TestGC(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	kKeep, _ := s.Put(floatBytes(1, 1))
	kDrop, _ := s.Put(floatBytes(2, 2))
	reachable := map[string]struct{}{string(kKeep): {}}
	if err := s.GC(reachable); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(kKeep); err != nil {
		t.Fatalf("reachable blob was swept: %v", err)
	}
	if _, err := s.Get(kDrop); err == nil {
		t.Fatal("unreachable blob should be gone")
	}
}

// TestGCDurableCompactedSegmentReopen exercises the dir-fsync path in GC: it
// forces multiple segments, GCs into a single compacted segment, and asserts
// the live set round-trips after a reopen (index rebuilt from the segment scan).
func TestGCDurableCompactedSegmentReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Put several blobs so that, with a rotation forced, we have >1 segment for
	// GC to remove and compact.
	keep := make([][]byte, 0, 4)
	drop := make([][]byte, 0, 4)
	for i := 0; i < 4; i++ {
		k, err := s.Put(floatBytes(float32(i), float32(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		keep = append(keep, k)
		// Force a rotation between blobs so the live set spans multiple segments.
		if err := s.rotateLocked(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		k, err := s.Put(floatBytes(float32(100+i), float32(200+i)))
		if err != nil {
			t.Fatal(err)
		}
		drop = append(drop, k)
		if err := s.rotateLocked(); err != nil {
			t.Fatal(err)
		}
	}
	preSegs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(preSegs) < 2 {
		t.Fatalf("expected multiple segments before GC, got %d", len(preSegs))
	}
	reachable := make(map[string]struct{}, len(keep))
	for _, k := range keep {
		reachable[string(k)] = struct{}{}
	}
	if err := s.GC(reachable); err != nil {
		t.Fatal(err)
	}
	// After GC the old segments must be gone and a single compacted segment left.
	postSegs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(postSegs) != 1 {
		t.Fatalf("after GC want exactly 1 compacted segment, got %d: %v", len(postSegs), postSegs)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen and assert the live set survives (the compacted dirent is durable)
	// and the dropped set is gone.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for i, k := range keep {
		got, err := s2.Get(k)
		if err != nil {
			t.Fatalf("reachable blob %d lost after GC+reopen: %v", i, err)
		}
		if !bytes.Equal(got, floatBytes(float32(i), float32(i+1))) {
			t.Fatalf("reachable blob %d mismatch after GC+reopen: %x", i, got)
		}
	}
	for i, k := range drop {
		if _, err := s2.Get(k); err == nil {
			t.Fatalf("unreachable blob %d should be gone after GC, but Get succeeded", i)
		}
	}
}

// TestFsyncDir exercises the directory-fsync helper directly; on a normal
// filesystem it must succeed, and on filesystems without dir-fsync support it
// degrades to a non-fatal no-op (never returns EINVAL/ENOTSUP).
func TestFsyncDir(t *testing.T) {
	dir := t.TempDir()
	if err := fsyncDir(dir); err != nil {
		t.Fatalf("fsyncDir on a real directory failed: %v", err)
	}
	if err := fsyncDir(filepath.Join(dir, "does-not-exist")); err == nil {
		t.Fatal("fsyncDir on a missing directory should error")
	}
}

func TestGetNotFoundIsTyped(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	absent := make([]byte, 32)
	for i := range absent {
		absent[i] = byte(i)
	}
	_, err := s.Get(absent)
	if err == nil {
		t.Fatal("expected error for absent key")
	}
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want errors.Is ErrNotFound", err)
	}
	if errors.Is(err, ErrIntegrity) {
		t.Fatalf("not-found error wrongly classified as integrity: %v", err)
	}
}

func TestGetIntegrityIsTyped(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	k, _ := s.Put(floatBytes(9, 8, 7))
	_ = s.Close()
	// Corrupt the only segment's value bytes (last 4 bytes of the frame).
	seg := filepath.Join(dir, "raw-000001.rvs")
	raw, _ := os.ReadFile(seg)
	raw[len(raw)-1] ^= 0xFF
	_ = os.WriteFile(seg, raw, 0o644)
	s2, _ := Open(dir)
	defer s2.Close()
	_, err := s2.Get(k)
	if err == nil {
		t.Fatal("expected integrity error from re-hash mismatch")
	}
	if !errors.Is(err, ErrIntegrity) {
		t.Fatalf("err = %v, want errors.Is ErrIntegrity", err)
	}
	if errors.Is(err, ErrNotFound) {
		t.Fatalf("integrity error wrongly classified as not-found: %v", err)
	}
}

func TestOpenReadOnly(t *testing.T) {
	// 1. Non-existent directory: succeeds without creating it; reads return ErrNotFound; writes return ErrReadOnly.
	missing := filepath.Join(t.TempDir(), "missing-raw")
	roMissing, err := OpenReadOnly(missing)
	if err != nil {
		t.Fatalf("OpenReadOnly(missing): %v", err)
	}
	if _, statErr := os.Stat(missing); !os.IsNotExist(statErr) {
		t.Fatalf("OpenReadOnly created missing directory %q: statErr=%v", missing, statErr)
	}
	absent := make([]byte, 32)
	if _, err := roMissing.Get(absent); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on missing store err = %v, want ErrNotFound", err)
	}
	if _, err := roMissing.Put(floatBytes(1, 2)); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Put on read-only store err = %v, want ErrReadOnly", err)
	}
	if _, err := roMissing.PutBatch([][]byte{floatBytes(3, 4)}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("PutBatch on read-only store err = %v, want ErrReadOnly", err)
	}
	if _, err := roMissing.PutBatch(nil); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("PutBatch(nil) on read-only store err = %v, want ErrReadOnly", err)
	}
	if err := roMissing.GC(nil); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("GC on read-only store err = %v, want ErrReadOnly", err)
	}
	if err := roMissing.Close(); err != nil {
		t.Fatalf("Close on read-only missing store: %v", err)
	}

	// 2. Populated directory with read-only permissions (0444 files, 0555 dir).
	dir := filepath.Join(t.TempDir(), "populated-raw")
	rw, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	v := floatBytes(10, 20, 30, 40)
	k, err := rw.Put(v)
	if err != nil {
		t.Fatalf("rw.Put: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("rw.Close: %v", err)
	}

	if os.Geteuid() != 0 {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		var files []string
		for _, e := range entries {
			if !e.IsDir() {
				p := filepath.Join(dir, e.Name())
				if err := os.Chmod(p, 0o444); err != nil {
					t.Fatalf("Chmod file %s: %v", p, err)
				}
				files = append(files, p)
			}
		}
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatalf("Chmod dir: %v", err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(dir, 0o755)
			for _, p := range files {
				_ = os.Chmod(p, 0o644)
			}
		})
	}

	ro, err := OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("OpenReadOnly(populated): %v", err)
	}
	got, err := ro.Get(k)
	if err != nil {
		t.Fatalf("ro.Get: %v", err)
	}
	if !bytes.Equal(got, v) {
		t.Fatalf("ro.Get mismatch: got %x want %x", got, v)
	}
	if _, err := ro.Put(floatBytes(5, 6)); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.Put err = %v, want ErrReadOnly", err)
	}
	if _, err := ro.PutBatch([][]byte{floatBytes(7, 8)}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.PutBatch err = %v, want ErrReadOnly", err)
	}
	if err := ro.GC(map[string]struct{}{string(k): {}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.GC err = %v, want ErrReadOnly", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("ro.Close: %v", err)
	}
}

// TestGCNoOpWhenAllReachableSingleSegment asserts the GC fast path: with a
// single segment and every indexed key reachable there are zero dead blobs,
// so GC must not rewrite or renumber anything.
func TestGCNoOpWhenAllReachableSingleSegment(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	vals := [][]byte{floatBytes(1, 2), floatBytes(3, 4), floatBytes(5, 6)}
	keys, err := s.PutBatch(vals)
	if err != nil {
		t.Fatal(err)
	}
	segsBefore, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segsBefore) != 1 {
		t.Fatalf("precondition: 1 segment, got %v", segsBefore)
	}
	activeBefore := s.activeNum
	bytesBefore, err := os.ReadFile(segmentPath(dir, segsBefore[0]))
	if err != nil {
		t.Fatal(err)
	}
	reachable := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		reachable[string(k)] = struct{}{}
	}
	if err := s.GC(reachable); err != nil {
		t.Fatal(err)
	}
	segsAfter, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segsAfter) != len(segsBefore) || segsAfter[0] != segsBefore[0] {
		t.Fatalf("no-op GC changed segments: before=%v after=%v", segsBefore, segsAfter)
	}
	if s.activeNum != activeBefore {
		t.Fatalf("no-op GC changed active segment: before=%d after=%d", activeBefore, s.activeNum)
	}
	bytesAfter, err := os.ReadFile(segmentPath(dir, segsAfter[0]))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytesBefore, bytesAfter) {
		t.Fatal("no-op GC rewrote the segment file")
	}
	for i, k := range keys {
		got, err := s.Get(k)
		if err != nil || !bytes.Equal(got, vals[i]) {
			t.Fatalf("blob %d after no-op GC: got %x err=%v", i, got, err)
		}
	}
	// The store remains writable on the same active segment after a no-op GC.
	v := floatBytes(7, 8)
	k, err := s.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(k); err != nil || !bytes.Equal(got, v) {
		t.Fatalf("put after no-op GC: got %x err=%v", got, err)
	}
}

// TestGCMultiSegmentStreamingGC forces the live set to span many segments,
// then GCs: live blobs (including a 1 MiB blob streamed frame-by-frame) must
// survive into a fresh segment numbered past the old maximum, dead blobs
// must be gone, and the result must round-trip through a reopen.
func TestGCMultiSegmentStreamingGC(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var keepKeys, dropKeys [][]byte
	keepVals := map[string][]byte{}
	for i := 0; i < 6; i++ {
		v := floatBytes(float32(i), float32(i+1))
		k, err := s.Put(v)
		if err != nil {
			t.Fatal(err)
		}
		keepKeys = append(keepKeys, k)
		keepVals[string(k)] = v
		if err := s.rotateLocked(); err != nil {
			t.Fatal(err)
		}
		k, err = s.Put(floatBytes(float32(100+i), float32(200+i)))
		if err != nil {
			t.Fatal(err)
		}
		dropKeys = append(dropKeys, k)
		if err := s.rotateLocked(); err != nil {
			t.Fatal(err)
		}
	}
	large := make([]byte, 1<<20)
	for i := range large {
		large[i] = byte(i * 31)
	}
	lk, err := s.Put(large)
	if err != nil {
		t.Fatal(err)
	}
	keepKeys = append(keepKeys, lk)
	keepVals[string(lk)] = large

	preSegs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(preSegs) < 3 {
		t.Fatalf("precondition: multiple segments before GC, got %v", preSegs)
	}
	reachable := make(map[string]struct{}, len(keepKeys))
	for _, k := range keepKeys {
		reachable[string(k)] = struct{}{}
	}
	if err := s.GC(reachable); err != nil {
		t.Fatal(err)
	}
	postSegs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(postSegs) != 1 {
		t.Fatalf("after GC want exactly 1 compacted segment, got %v", postSegs)
	}
	if postSegs[0] <= preSegs[len(preSegs)-1] {
		t.Fatalf("compacted segment %d not numbered past old max %d", postSegs[0], preSegs[len(preSegs)-1])
	}
	for _, k := range keepKeys {
		got, err := s.Get(k)
		if err != nil {
			t.Fatalf("live blob lost in streaming GC: %v", err)
		}
		if !bytes.Equal(got, keepVals[string(k)]) {
			t.Fatalf("live blob corrupted in streaming GC: key %x", k)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for _, k := range keepKeys {
		got, err := s2.Get(k)
		if err != nil || !bytes.Equal(got, keepVals[string(k)]) {
			t.Fatalf("live blob after GC+reopen: got %d bytes err=%v", len(got), err)
		}
	}
	for _, k := range dropKeys {
		if _, err := s2.Get(k); !errors.Is(err, ErrNotFound) {
			t.Fatalf("dead blob after GC err=%v, want ErrNotFound", err)
		}
	}
}

func runConcurrentGets(t *testing.T, s *Store, keys, vals [][]byte) {
	t.Helper()
	const workers = 8
	const iters = 50
	absent := make([]byte, 32)
	absent[0] = 0xEE
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iters*2)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				idx := (w + i) % len(keys)
				got, err := s.Get(keys[idx])
				if err != nil {
					errCh <- err
					continue
				}
				if !bytes.Equal(got, vals[idx]) {
					errCh <- errors.New("concurrent Get mismatch")
				}
			}
			if _, err := s.Get(absent); !errors.Is(err, ErrNotFound) {
				errCh <- errors.New("absent key: want ErrNotFound")
			}
			if _, err := s.Get([]byte{1, 2, 3}); !errors.Is(err, ErrNotFound) {
				errCh <- errors.New("short key: want ErrNotFound")
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestConcurrentGet hammers Get from many goroutines sharing the cached
// read handles (pread, no seek), on both a read-write store and a
// read-only reopen. Run with -race this proves the RWMutex + FD cache
// hand-off is data-race free.
func TestConcurrentGet(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	vals := make([][]byte, 0, 16)
	for i := 0; i < 16; i++ {
		vals = append(vals, floatBytes(float32(i), float32(i+100), float32(i+200)))
	}
	keys, err := s.PutBatch(vals)
	if err != nil {
		t.Fatal(err)
	}
	runConcurrentGets(t, s, keys, vals)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	runConcurrentGets(t, ro, keys, vals)
}

// TestOpenReadOnlyCachesReadFDs asserts a read-only reopen populates the
// cached read handles during scan, serves repeated Gets through them,
// rejects every mutation with ErrReadOnly, creates nothing on disk, and
// releases the handles on Close.
func TestOpenReadOnlyCachesReadFDs(t *testing.T) {
	dir := t.TempDir()
	rw, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := floatBytes(11, 22, 33)
	k, err := rw.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := rw.rotateLocked(); err != nil {
		t.Fatal(err)
	}
	v2 := floatBytes(44, 55)
	k2, err := rw.Put(v2)
	if err != nil {
		t.Fatal(err)
	}
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}
	entriesBefore, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	ro, err := OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ro.readFDs) != len(entriesBefore) {
		t.Fatalf("readFDs after OpenReadOnly: got %d handles, want %d (one per segment)", len(ro.readFDs), len(entriesBefore))
	}
	for i := 0; i < 3; i++ {
		got, err := ro.Get(k)
		if err != nil || !bytes.Equal(got, v) {
			t.Fatalf("ro.Get iteration %d: got %x err=%v", i, got, err)
		}
		got2, err := ro.Get(k2)
		if err != nil || !bytes.Equal(got2, v2) {
			t.Fatalf("ro.Get(2) iteration %d: got %x err=%v", i, got2, err)
		}
	}
	if _, err := ro.Put(floatBytes(1)); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.Put err=%v, want ErrReadOnly", err)
	}
	if _, err := ro.PutBatch([][]byte{floatBytes(2)}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.PutBatch err=%v, want ErrReadOnly", err)
	}
	if err := ro.GC(map[string]struct{}{string(k): {}, string(k2): {}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ro.GC err=%v, want ErrReadOnly", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	if len(ro.readFDs) != 0 {
		t.Fatalf("Close left %d cached read FDs open", len(ro.readFDs))
	}
	entriesAfter, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entriesAfter) != len(entriesBefore) {
		t.Fatalf("OpenReadOnly changed directory: before %d entries, after %d", len(entriesBefore), len(entriesAfter))
	}
}

// TestScanIgnoresTruncatedTailFrame is a regression test for the seek-only
// scan: a trailing frame whose declared value runs past EOF (or whose
// header is plausible but incomplete payload) must terminate the scan
// without failing the open, and earlier blobs must remain readable via
// their scanned valLen.
func TestScanIgnoresTruncatedTailFrame(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := floatBytes(9, 9, 9)
	k, err := s.Put(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	seg := segmentPath(dir, 1)
	f, err := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Plausible header (64 KiB value) followed by only 3 payload bytes.
	if _, err := f.Write(make([]byte, keyLen)); err != nil {
		t.Fatal(err)
	}
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], 1<<16)
	if _, err := f.Write(lenBuf[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen with truncated tail frame: %v", err)
	}
	defer s2.Close()
	got, err := s2.Get(k)
	if err != nil || !bytes.Equal(got, v) {
		t.Fatalf("blob before truncated tail: got %x err=%v", got, err)
	}
}
