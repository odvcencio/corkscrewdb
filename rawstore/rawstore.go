package rawstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"lukechampine.com/blake3"
)

// ErrNotFound and ErrIntegrity are the two distinct Get failure modes. The
// follower's retry policy depends on telling them apart: not-found is terminal
// (the blob is gone; no retry helps), integrity-mismatch is retriable (a
// transient read/corruption, or another replica may serve clean bytes).
var (
	ErrNotFound  = errors.New("rawstore: key not found")
	ErrIntegrity = errors.New("rawstore: integrity check failed")
	ErrReadOnly  = errors.New("rawstore: store is open read-only")
)

type location struct {
	segment int
	offset  int64 // byte offset of the frame start within the segment
	valLen  uint32
}

// Stats is a snapshot of Store counters.
type Stats struct {
	Puts          uint64 // blobs newly written to the active segment
	Dedups        uint64 // Put requests satisfied by an existing blob
	Fsyncs        uint64 // Sync() calls on the active segment
	LocalHits     uint64 // Get/GetInto served from a local segment
	RemoteFetches uint64 // Get/GetInto served via the cold-blob fetcher
}

// ColdFetcher fetches the raw frame value for an evicted sealed segment.
// It must return exactly length bytes stored at (segment, offset) in the
// remote copy of the segment's value.
type ColdFetcher func(ctx context.Context, segment int, offset int64, length uint32) ([]byte, error)

// pendingPut is one caller's encoded frames waiting on the commit leader.
type pendingPut struct {
	buf     *[]byte        // pooled frame buffer (owned by caller until done)
	entries []pendingEntry // index entries to publish, offsets relative to buf
	done    chan struct{}
	err     error
	keys    [][32]byte
}

type pendingEntry struct {
	key [32]byte
	loc location // segment and offset are finalized by the leader
	rel int64    // frame offset relative to the start of the request buffer
}

// Store is a per-collection content-addressed blob store for raw float32 vectors.
//
// Locking: mu guards the in-memory index, segment handles and active-segment
// bookkeeping; it is held only briefly for index lookups and publication, never
// across fsync. writeMu serializes the commit leader's writes and fsyncs, so Get
// (which takes mu.RLock) is never blocked by disk I/O on the write path.
type Store struct {
	mu        sync.RWMutex
	writeMu   sync.Mutex // serializes active-segment writes/fsync and rotation
	dir       string
	index     map[[32]byte]location // blake3-256 key -> location (pointer-free)
	readFDs   map[int]*os.File      // segment num -> cached read-only handle (pread)
	active    *os.File
	activeNum int
	activeSz  int64
	readOnly  bool
	closed    bool
	dirty     bool // active segment has bytes not yet fsynced

	qmu     sync.Mutex
	queue   []*pendingPut
	leading bool

	coldFetch ColdFetcher
	evicted   map[int]struct{} // sealed segments served only via coldFetch

	puts          atomic.Uint64
	dedups        atomic.Uint64
	fsyncs        atomic.Uint64
	localHits     atomic.Uint64
	remoteFetches atomic.Uint64
}

// SetColdFetcher installs the hook used to serve evicted sealed segments.
// Passing nil removes the hook.
func (s *Store) SetColdFetcher(fn func(ctx context.Context, segment int, offset int64, length uint32) ([]byte, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.coldFetch = fn
}

// Stats returns a snapshot of the store counters.
func (s *Store) Stats() Stats {
	return Stats{
		Puts:          s.puts.Load(),
		Dedups:        s.dedups.Load(),
		Fsyncs:        s.fsyncs.Load(),
		LocalHits:     s.localHits.Load(),
		RemoteFetches: s.remoteFetches.Load(),
	}
}

const maxSegmentBytes = 64 << 20

const headerLen = 4 + 1 // magic(u32) + version(u8)

// Open opens or creates a raw store rooted at dir, rebuilding its index by
// scanning all segment headers + frames.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, index: make(map[[32]byte]location), readFDs: make(map[int]*os.File)}
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	var lastValidOffset int64
	for _, num := range segs {
		lastValidOffset, err = s.scanSegment(num)
		if err != nil {
			s.closeReadFDsLocked()
			return nil, err
		}
	}
	if err := s.openActive(segs, lastValidOffset); err != nil {
		s.closeReadFDsLocked()
		return nil, err
	}
	return s, nil
}

// OpenReadOnly opens an existing raw store rooted at dir without creating
// directories or segment files, scanning any existing segments into the index.
// Mutations on the returned Store fail with ErrReadOnly.
func OpenReadOnly(dir string) (*Store, error) {
	s := &Store{dir: dir, index: make(map[[32]byte]location), readFDs: make(map[int]*os.File), readOnly: true}
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	for _, num := range segs {
		if _, err := s.scanSegment(num); err != nil {
			s.closeReadFDsLocked()
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) openActive(segs []int, lastValidOffset int64) error {
	num := 1
	if len(segs) > 0 {
		num = segs[len(segs)-1]
	}
	path := segmentPath(s.dir, num)
	created := len(segs) == 0
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if len(segs) > 0 && lastValidOffset < info.Size() {
		if err := f.Truncate(lastValidOffset); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
		info, err = f.Stat()
		if err != nil {
			_ = f.Close()
			return err
		}
	}
	if info.Size() == 0 {
		if err := writeSegmentHeader(f); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
		info, _ = f.Stat()
	}
	if created {
		if err := fsyncDir(s.dir); err != nil {
			_ = f.Close()
			return err
		}
	}
	s.active = f
	s.activeNum = num
	s.activeSz = info.Size()
	return nil
}

func (s *Store) scanSegment(num int) (int64, error) {
	f, err := os.Open(segmentPath(s.dir, num))
	if err != nil {
		return 0, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return 0, err
	}
	fileSize := info.Size()
	var segHdr [headerLen]byte
	if _, err := f.ReadAt(segHdr[:], 0); err != nil {
		_ = f.Close()
		if errors.Is(err, io.EOF) {
			return 0, ErrRVSFormat
		}
		return 0, err
	}
	if err := checkSegmentHeader(segHdr[:]); err != nil {
		_ = f.Close()
		return 0, err
	}
	if s.index == nil {
		s.index = make(map[[32]byte]location)
	}
	if s.readFDs == nil {
		s.readFDs = make(map[int]*os.File)
	}
	// One reused frame-header buffer for the whole scan: ReadAt at an explicit
	// offset avoids a Seek per frame and keeps the buffer off the heap.
	validOffset := int64(headerLen)
	var hdr [frameHeaderLen]byte
	offset := int64(headerLen)
	for {
		if offset+frameHeaderLen > fileSize {
			break // clean EOF or truncated trailing frame header
		}
		if _, err := f.ReadAt(hdr[:], offset); err != nil {
			break // tail EOF or read failure: stop scanning
		}
		var key [32]byte
		copy(key[:], hdr[:keyLen])
		valLen := binary.LittleEndian.Uint32(hdr[keyLen:])
		if int64(valLen) > maxRVSValueBytes {
			break // inflated length prefix: corruption, stop scanning
		}
		if offset+frameHeaderLen+int64(valLen) > fileSize {
			break // truncated trailing frame: stop scanning
		}
		s.index[key] = location{segment: num, offset: offset, valLen: valLen}
		offset += frameHeaderLen + int64(valLen)
		validOffset = offset
	}
	// Retain this read-only handle as the cached pread FD for the segment;
	// ReadAt ignores any file position.
	if num == s.activeNum {
		s.activeSz = validOffset
	}
	s.readFDs[num] = f
	return validOffset, nil
}

func keyArray(key []byte) ([32]byte, bool) {
	var k [32]byte
	if len(key) != keyLen {
		return k, false
	}
	copy(k[:], key)
	return k, true
}

// readFDLocked returns the cached read-only handle for a segment, opening
// and caching one on miss. Caller must hold s.mu for writing (or have
// exclusive access during construction).
func (s *Store) readFDLocked(num int) (*os.File, error) {
	if s.readFDs == nil {
		s.readFDs = make(map[int]*os.File)
	}
	if f, ok := s.readFDs[num]; ok {
		return f, nil
	}
	f, err := os.Open(segmentPath(s.dir, num))
	if err != nil {
		return nil, err
	}
	s.readFDs[num] = f
	return f, nil
}

// ensureReadFD is readFDLocked without requiring the caller to hold the lock.
func (s *Store) ensureReadFD(num int) (*os.File, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readFDLocked(num)
}

// closeReadFDsLocked closes every cached read handle. Caller must hold s.mu
// for writing (or have exclusive access during construction).
func (s *Store) closeReadFDsLocked() {
	for num, f := range s.readFDs {
		_ = f.Close()
		delete(s.readFDs, num)
	}
}

// Put writes the raw bytes content-addressed by blake3-256, fsyncs, and
// returns the key. A duplicate key is a no-op (dedup).
func (s *Store) Put(raw []byte) ([]byte, error) {
	keys, err := s.commit([][]byte{raw})
	if err != nil {
		return nil, err
	}
	return keys[0], nil
}

// PutBatch writes multiple raw blobs content-addressed by blake3-256 with a
// single coalesced write and single fsync per touched segment, returning the
// content hashes in input order. Duplicate blobs are deduplicated cleanly.
func (s *Store) PutBatch(raws [][]byte) ([][]byte, error) {
	if len(raws) == 0 {
		if s.readOnly {
			return nil, ErrReadOnly
		}
		return nil, nil
	}
	return s.commit(raws)
}

// commit hashes raws lock-free, takes the RLock dedup fast path, then hands
// the remaining frames to the leader/follower commit queue. It returns the
// keys in input order once every frame is durable and published.
func (s *Store) commit(raws [][]byte) ([][]byte, error) {
	if s.readOnly {
		return nil, ErrReadOnly
	}
	sums := make([][32]byte, len(raws))
	for i, raw := range raws {
		sums[i] = blake3.Sum256(raw)
	}
	keys := make([][]byte, len(raws))
	for i := range sums {
		k := make([]byte, keyLen)
		copy(k, sums[i][:])
		keys[i] = k
	}

	// Dedup fast path under RLock: blobs already indexed cost no write.
	needed := make([]int, 0, len(raws))
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, os.ErrClosed
	}
	for i := range sums {
		if _, ok := s.index[sums[i]]; ok {
			s.dedups.Add(1)
			continue
		}
		needed = append(needed, i)
	}
	s.mu.RUnlock()
	if len(needed) == 0 {
		return keys, nil
	}

	// Encode the frames for not-yet-indexed, first-occurrence keys into one
	// pooled buffer, outside any store lock.
	bufp := getFrameBuf()
	pw := &pendingPut{buf: bufp, done: make(chan struct{})}
	seen := make(map[[32]byte]struct{}, len(needed))
	for _, i := range needed {
		sum := sums[i]
		if _, dup := seen[sum]; dup {
			s.dedups.Add(1)
			continue
		}
		seen[sum] = struct{}{}
		raw := raws[i]
		start := len(*bufp)
		*bufp = appendFrame(*bufp, sum[:], raw)
		pw.entries = append(pw.entries, pendingEntry{key: sum, rel: int64(start), loc: location{valLen: uint32(len(raw))}})
	}

	err := s.submitPut(pw)
	putFrameBuf(bufp)
	if err != nil {
		return nil, err
	}
	return keys, nil
}

// submitPut enqueues pw and either becomes the commit leader or waits for the
// current leader to durably commit it.
func (s *Store) submitPut(pw *pendingPut) error {
	s.qmu.Lock()
	s.queue = append(s.queue, pw)
	if s.leading {
		s.qmu.Unlock()
		<-pw.done
		return pw.err
	}
	s.leading = true
	s.qmu.Unlock()

	for {
		s.qmu.Lock()
		batch := s.queue
		s.queue = nil
		if len(batch) == 0 {
			s.leading = false
			s.qmu.Unlock()
			break
		}
		s.qmu.Unlock()
		s.commitBatch(batch)
		for _, p := range batch {
			close(p.done)
		}
	}
	return pw.err
}

// commitBatch writes every pending frame buffer in order, rotating segments as
// needed, fsyncs each touched segment once, then publishes the index entries.
// writeMu serializes writes against GC, Close and EvictSegment; mu is taken
// only briefly to swap the active segment and to publish the index, so Get
// (which takes mu.RLock) is never blocked by fsync.
func (s *Store) commitBatch(batch []*pendingPut) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		s.failAll(batch, os.ErrClosed)
		return
	}

	type published struct {
		key [32]byte
		loc location
	}
	var pubs []published
	failedFrom := -1
	var failErr error

	for bi, pw := range batch {
		data := *pw.buf
		runLen := int64(len(data))
		// Only the leader mutates activeSz/active, and it holds writeMu, so
		// these reads need no lock; mu is still taken for the rotation swap.
		s.mu.RLock()
		activeSz, segNum := s.activeSz, s.activeNum
		s.mu.RUnlock()
		if activeSz > headerLen && activeSz+runLen > maxSegmentBytes {
			if err := s.rotateWrite(); err != nil {
				failedFrom, failErr = bi, err
				break
			}
			s.mu.RLock()
			activeSz, segNum = s.activeSz, s.activeNum
			s.mu.RUnlock()
		}
		if _, err := s.active.Write(data); err != nil {
			failedFrom, failErr = bi, err
			break
		}
		s.mu.Lock()
		s.activeSz += runLen
		s.dirty = true
		s.mu.Unlock()
		for _, e := range pw.entries {
			pubs = append(pubs, published{key: e.key, loc: location{segment: segNum, offset: activeSz + e.rel, valLen: e.loc.valLen}})
		}
	}

	// One fsync per touched segment for the whole round, before any caller is
	// told its blob is durable. Only the segment currently active can be dirty.
	s.mu.RLock()
	dirty := s.dirty
	s.mu.RUnlock()
	if dirty {
		if err := s.active.Sync(); err != nil {
			s.failAll(batch, err)
			return
		}
		s.fsyncs.Add(1)
		s.mu.Lock()
		s.dirty = false
		s.mu.Unlock()
	}

	// Publish the index only for bytes that are durable, then settle results.
	s.mu.Lock()
	for _, p := range pubs {
		if _, ok := s.index[p.key]; ok {
			s.dedups.Add(1)
			continue
		}
		s.index[p.key] = p.loc
		s.puts.Add(1)
	}
	s.mu.Unlock()
	if failedFrom >= 0 {
		for _, pw := range batch[failedFrom:] {
			pw.err = failErr
		}
	}
}

// failAll marks every request in batch failed with err.
func (s *Store) failAll(batch []*pendingPut, err error) {
	for _, pw := range batch {
		pw.err = err
	}
}

// rotateWrite seals the active segment and opens the next one. Caller holds
// writeMu (so no concurrent writes), and mu is taken for the swap.
func (s *Store) rotateWrite() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rotateLocked()
}

// --- pooled frame buffers ----------------------------------------------------

const maxPooledFrameBuf = 1 << 20

var frameBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64<<10)
		return &b
	},
}

func getFrameBuf() *[]byte {
	b := frameBufPool.Get().(*[]byte)
	*b = (*b)[:0]
	return b
}

func putFrameBuf(b *[]byte) {
	if cap(*b) > maxPooledFrameBuf {
		return
	}
	*b = (*b)[:0]
	frameBufPool.Put(b)
}

// Get returns the raw bytes for key, verifying integrity by re-hashing.
// The frame is fetched with a single pread (ReadAt) on the cached read-only
// segment handle while holding the read lock, so concurrent Gets proceed in
// parallel and GC/Close cannot close the handle mid-read.
func (s *Store) Get(key []byte) ([]byte, error) {
	return s.GetInto(key, nil)
}

// GetInto is Get that reuses dst's backing array when it has enough capacity
// (the returned slice aliases dst in that case). A nil or short dst allocates.
// Evicted sealed segments are served through the cold-blob fetcher installed
// with SetColdFetcher, and the fetched bytes are verified exactly like local
// reads (frame key/length check plus blake3 re-hash).
func (s *Store) GetInto(key []byte, dst []byte) ([]byte, error) {
	k, okKey := keyArray(key)
	if !okKey {
		return nil, fmt.Errorf("%w: %x", ErrNotFound, key)
	}
	for {
		s.mu.RLock()
		loc, ok := s.index[k]
		if !ok {
			s.mu.RUnlock()
			return nil, fmt.Errorf("%w: %x", ErrNotFound, key)
		}
		if int64(loc.valLen) > maxRVSValueBytes {
			s.mu.RUnlock()
			return nil, fmt.Errorf("%w: frame value length too large %d (max %d)", ErrRVSFormat, loc.valLen, maxRVSValueBytes)
		}
		if _, isEvicted := s.evicted[loc.segment]; isEvicted {
			fetch := s.coldFetch
			s.mu.RUnlock()
			if fetch == nil {
				return nil, fmt.Errorf("%w: segment %d evicted and no cold fetcher installed", ErrNotFound, loc.segment)
			}
			val, err := fetch(context.Background(), loc.segment, loc.offset+frameHeaderLen, loc.valLen)
			if err != nil {
				return nil, err
			}
			if uint32(len(val)) != loc.valLen || blake3.Sum256(val) != k {
				return nil, fmt.Errorf("%w: %x", ErrIntegrity, key)
			}
			s.remoteFetches.Add(1)
			return append(dst[:0], val...), nil
		}
		f := s.readFDs[loc.segment]
		if f == nil {
			s.mu.RUnlock()
			if _, err := s.ensureReadFD(loc.segment); err != nil {
				return nil, err
			}
			continue // re-validate index/FD under a fresh read lock
		}
		frameLen := frameHeaderLen + int(loc.valLen)
		var buf []byte
		if cap(dst) >= frameLen {
			buf = dst[:frameLen]
		} else {
			buf = make([]byte, frameLen)
		}
		_, err := f.ReadAt(buf, loc.offset)
		s.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		var storedKey [32]byte
		copy(storedKey[:], buf[:keyLen])
		if storedKey != k || binary.LittleEndian.Uint32(buf[keyLen:frameHeaderLen]) != loc.valLen {
			return nil, fmt.Errorf("%w: %x", ErrIntegrity, key)
		}
		val := buf[frameHeaderLen:]
		if blake3.Sum256(val) != k {
			return nil, fmt.Errorf("%w: %x", ErrIntegrity, key)
		}
		s.localHits.Add(1)
		return val, nil
	}
}

// EvictSegment drops the local read handle for a sealed segment and marks it
// evicted, so subsequent reads of its blobs go through the cold-blob fetcher.
// The active segment cannot be evicted. The segment file itself is left in
// place (it can be dropped by the tiering layer once remote copies exist).
func (s *Store) EvictSegment(segment int) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if segment == s.activeNum && s.active != nil {
		return fmt.Errorf("rawstore: cannot evict active segment %d", segment)
	}
	found := false
	for _, loc := range s.index {
		if loc.segment == segment {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("rawstore: segment %d has no indexed blobs", segment)
	}
	if f, ok := s.readFDs[segment]; ok {
		_ = f.Close()
		delete(s.readFDs, segment)
	}
	if s.evicted == nil {
		s.evicted = make(map[int]struct{})
	}
	s.evicted[segment] = struct{}{}
	return nil
}

// GC reclaims every blob whose key is not in reachable. Callers MUST invoke GC
// only after the new snapshot is durably renamed. Live blobs are streamed, in
// (segment, offset) order, from one open reader per old segment into fresh
// segment(s) numbered after the old maximum, rotating at maxSegmentBytes; the
// old segments are removed only after the compacted segments are durable.
func (s *Store) GC(reachable map[string]struct{}) error {
	set := make(map[[32]byte]struct{}, len(reachable))
	for k := range reachable {
		if len(k) == keyLen {
			var a [32]byte
			copy(a[:], k)
			set[a] = struct{}{}
		}
	}
	return s.GCSet(set)
}

// GCSet is GC keyed by fixed-size blake3 keys, avoiding string-keyed lookups.
func (s *Store) GCSet(reachable map[[32]byte]struct{}) error {
	if s.readOnly {
		return ErrReadOnly
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	oldSegs, err := listSegments(s.dir)
	if err != nil {
		return err
	}
	// Fast path: with at most one segment and every indexed key reachable
	// there are zero dead blobs to reclaim, so GC is a no-op (no rewrite,
	// no segment churn).
	if len(oldSegs) <= 1 {
		allLive := true
		for k := range s.index {
			if _, ok := reachable[k]; !ok {
				allLive = false
				break
			}
		}
		if allLive {
			return nil
		}
	}
	// Collect live locations and sort them by (segment, offset) so each old
	// segment is read sequentially through a single open reader.
	type liveLoc struct {
		key [32]byte
		loc location
	}
	live := make([]liveLoc, 0, len(s.index))
	for k, loc := range s.index {
		if _, ok := reachable[k]; !ok {
			continue
		}
		live = append(live, liveLoc{key: k, loc: loc})
	}
	sort.Slice(live, func(i, j int) bool {
		if live[i].loc.segment != live[j].loc.segment {
			return live[i].loc.segment < live[j].loc.segment
		}
		return live[i].loc.offset < live[j].loc.offset
	})

	curNum := 1
	if len(oldSegs) > 0 {
		curNum = oldSegs[len(oldSegs)-1] + 1
	}
	newIndex := make(map[[32]byte]location, len(live))
	var created []int
	var outFile *os.File
	var outW *bufio.Writer
	var curOff int64 // offset of the next frame within the current output segment
	var copyBuf []byte

	var reader *os.File
	readerSeg := 0
	closeReader := func() {
		if reader != nil {
			_ = reader.Close()
			reader = nil
		}
	}
	// fail abandons the compaction before the index swap: close the output
	// and reader, drop cached FDs and files for every segment created so
	// far, and leave the old segments (and index/active) untouched.
	fail := func(err error) error {
		closeReader()
		if outFile != nil {
			_ = outFile.Close()
			outFile = nil
			outW = nil
		}
		for _, num := range created {
			if f, ok := s.readFDs[num]; ok {
				_ = f.Close()
				delete(s.readFDs, num)
			}
			_ = os.Remove(segmentPath(s.dir, num))
		}
		_ = fsyncDir(s.dir) // best-effort: make the cleanup removals durable
		return err
	}
	startOut := func() error {
		f, err := os.OpenFile(segmentPath(s.dir, curNum), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		created = append(created, curNum)
		if err := writeSegmentHeader(f); err != nil {
			_ = f.Close()
			return err
		}
		outFile = f
		outW = bufio.NewWriterSize(f, 256<<10)
		curOff = int64(headerLen)
		return nil
	}
	finishOut := func() error {
		if err := outW.Flush(); err != nil {
			return err
		}
		if err := outFile.Sync(); err != nil {
			return err
		}
		// Best-effort cache of the sealed segment's read handle; Get
		// reopens lazily if this fails.
		_, _ = s.readFDLocked(curNum)
		if err := outFile.Close(); err != nil {
			return err
		}
		outFile = nil
		outW = nil
		return nil
	}
	if err := startOut(); err != nil {
		return fail(err)
	}

	var hdr [frameHeaderLen]byte
	hasher := blake3.New(32, nil)
	var sum [32]byte
	if len(copyBuf) < 64<<10 {
		copyBuf = make([]byte, 64<<10)
	}
	for _, e := range live {
		frameLen := int64(frameHeaderLen) + int64(e.loc.valLen)
		if curOff > headerLen && curOff+frameLen > maxSegmentBytes {
			if err := finishOut(); err != nil {
				return fail(err)
			}
			curNum++
			if err := startOut(); err != nil {
				return fail(err)
			}
		}
		if reader == nil || readerSeg != e.loc.segment {
			closeReader()
			r, err := os.Open(segmentPath(s.dir, e.loc.segment))
			if err != nil {
				return fail(err)
			}
			reader = r
			readerSeg = e.loc.segment
		}
		if _, err := reader.Seek(e.loc.offset, io.SeekStart); err != nil {
			return fail(err)
		}
		storedKey, storedValLen, err := readFrameHeader(reader)
		if err != nil {
			return fail(err)
		}
		if int64(storedValLen) > maxRVSValueBytes {
			return fail(fmt.Errorf("%w: frame value length too large %d (max %d)", ErrRVSFormat, storedValLen, maxRVSValueBytes))
		}
		if storedKey != e.key || storedValLen != e.loc.valLen {
			return fail(fmt.Errorf("%w: %x", ErrIntegrity, e.key[:]))
		}
		copy(hdr[:], storedKey[:])
		binary.LittleEndian.PutUint32(hdr[keyLen:], storedValLen)
		newIndex[e.key] = location{segment: curNum, offset: curOff, valLen: storedValLen}
		if _, err := outW.Write(hdr[:]); err != nil {
			return fail(err)
		}
		hasher.Reset()
		if _, err := io.CopyBuffer(outW, io.TeeReader(io.LimitReader(reader, int64(storedValLen)), hasher), copyBuf); err != nil {
			return fail(err)
		}
		hasher.Sum(sum[:0])
		if !bytes.Equal(sum[:], e.key[:]) {
			return fail(fmt.Errorf("%w: %x", ErrIntegrity, e.key[:]))
		}
		curOff += frameLen
	}
	closeReader()

	// Durability order (preserved verbatim): sync the compacted segment(s),
	// fsync the parent directory so their dirents are durable, only then
	// remove the old segments, then fsync the directory again so the
	// unlinks are durable.
	if err := outW.Flush(); err != nil {
		return fail(err)
	}
	if err := outFile.Sync(); err != nil {
		return fail(err)
	}
	if err := fsyncDir(s.dir); err != nil {
		return fail(err)
	}
	// Swap to the compacted segments: close the old active handle and the
	// cached read handles for the old segments being removed.
	if s.active != nil {
		_ = s.active.Close()
		s.active = nil
	}
	for _, num := range oldSegs {
		if f, ok := s.readFDs[num]; ok {
			_ = f.Close()
			delete(s.readFDs, num)
		}
	}
	s.active = outFile
	outFile = nil
	outW = nil
	s.activeNum = curNum
	s.activeSz = curOff
	s.index = newIndex
	_, _ = s.readFDLocked(curNum) // best-effort; Get reopens lazily on a miss
	for _, num := range oldSegs {
		if err := os.Remove(segmentPath(s.dir, num)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := fsyncDir(s.dir); err != nil {
		return err
	}
	return nil
}

func (s *Store) rotateLocked() error {
	if s.active != nil {
		if s.dirty {
			if err := s.active.Sync(); err != nil {
				return err
			}
			s.fsyncs.Add(1)
			s.dirty = false
		}
		_ = s.active.Close()
	}
	s.activeNum++
	f, err := os.OpenFile(segmentPath(s.dir, s.activeNum), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if err := writeSegmentHeader(f); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	// fsync the parent directory so the rotated segment's dirent is durable
	// before any blob is appended to it (one dir-fsync per rotation).
	if err := fsyncDir(s.dir); err != nil {
		_ = f.Close()
		return err
	}
	s.active = f
	s.activeSz = headerLen
	// Best-effort: cache the new segment's read handle; Get reopens lazily
	// if this fails.
	_, _ = s.readFDLocked(s.activeNum)
	return nil
}

// fsyncDir fsyncs a directory so that newly created or removed directory
// entries (filenames) are durable. This mirrors the snapshot/manifest writers'
// temp->fsync(file)->rename->fsync(parent dir) pattern. On filesystems that do
// not support directory fsync the syscall may return EINVAL/ENOTSUP; that is
// treated as a non-fatal no-op since such filesystems provide no stronger
// guarantee anyway.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) {
			return nil
		}
		return err
	}
	return d.Close()
}

// Close fsyncs (only when the active segment has unsynced bytes) and closes
// the active segment and every cached read handle.
func (s *Store) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	var firstErr error
	if s.active != nil {
		if s.dirty {
			if err := s.active.Sync(); err != nil {
				firstErr = err
			} else {
				s.fsyncs.Add(1)
				s.dirty = false
			}
		}
		if err := s.active.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.active = nil
	}
	for num, f := range s.readFDs {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(s.readFDs, num)
	}
	return firstErr
}

func segmentPath(dir string, num int) string {
	return filepath.Join(dir, fmt.Sprintf("raw-%06d.rvs", num))
}

func listSegments(dir string) ([]int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var nums []int
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "raw-") || !strings.HasSuffix(e.Name(), ".rvs") {
			continue
		}
		stem := strings.TrimSuffix(strings.TrimPrefix(e.Name(), "raw-"), ".rvs")
		n, err := strconv.Atoi(stem)
		if err != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Ints(nums)
	return nums, nil
}
