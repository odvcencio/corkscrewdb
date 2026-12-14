package rawstore

import (
	"bufio"
	"bytes"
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

// Store is a per-collection content-addressed blob store for raw float32 vectors.
type Store struct {
	mu        sync.RWMutex
	dir       string
	index     map[[32]byte]location // blake3-256 key -> location (pointer-free)
	readFDs   map[int]*os.File      // segment num -> cached read-only handle (pread)
	active    *os.File
	activeNum int
	activeSz  int64
	readOnly  bool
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
	for _, num := range segs {
		if err := s.scanSegment(num); err != nil {
			s.closeReadFDsLocked()
			return nil, err
		}
	}
	if err := s.openActive(segs); err != nil {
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
		if err := s.scanSegment(num); err != nil {
			s.closeReadFDsLocked()
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) openActive(segs []int) error {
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
	// A brand-new segment's directory entry must be fsynced so the filename
	// survives a crash; one dir-fsync per creation, never per append.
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

func (s *Store) scanSegment(num int) error {
	f, err := os.Open(segmentPath(s.dir, num))
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	fileSize := info.Size()
	if err := readSegmentHeader(f); err != nil {
		_ = f.Close()
		return err
	}
	if s.index == nil {
		s.index = make(map[[32]byte]location)
	}
	if s.readFDs == nil {
		s.readFDs = make(map[int]*os.File)
	}
	offset := int64(headerLen)
	for {
		if offset+frameHeaderLen > fileSize {
			break // clean EOF or truncated trailing frame header
		}
		key, valLen, err := readFrameHeader(f)
		if err != nil {
			break // tail EOF or truncated trailing frame: stop scanning
		}
		if int64(valLen) > maxRVSValueBytes {
			break // inflated length prefix: corruption, stop scanning
		}
		if offset+frameHeaderLen+int64(valLen) > fileSize {
			break // truncated trailing frame: stop scanning
		}
		s.index[key] = location{segment: num, offset: offset, valLen: valLen}
		if _, err := f.Seek(int64(valLen), io.SeekCurrent); err != nil {
			break
		}
		offset += frameHeaderLen + int64(valLen)
	}
	// Retain this read-only handle as the cached pread FD for the segment;
	// ReadAt ignores the file position left by the scan.
	s.readFDs[num] = f
	return nil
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
	if s.readOnly {
		return nil, ErrReadOnly
	}
	sum := blake3.Sum256(raw)
	key := sum[:]
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.index[sum]; ok {
		return append([]byte(nil), key...), nil // dedup
	}
	if s.activeSz > headerLen && s.activeSz+int64(frameHeaderLen+len(raw)) > maxSegmentBytes {
		if err := s.rotateLocked(); err != nil {
			return nil, err
		}
	}
	offset := s.activeSz
	var frame bytes.Buffer
	if err := writeFrame(&frame, key, raw); err != nil {
		return nil, err
	}
	if _, err := s.active.Write(frame.Bytes()); err != nil {
		return nil, err
	}
	if err := s.active.Sync(); err != nil { // fsync blob BEFORE caller appends WAL
		return nil, err
	}
	s.activeSz += int64(frame.Len())
	s.index[sum] = location{segment: s.activeNum, offset: offset, valLen: uint32(len(raw))}
	return append([]byte(nil), key...), nil
}

// PutBatch writes multiple raw blobs content-addressed by blake3-256 with a
// single coalesced write and single fsync per touched segment, returning the
// content hashes in input order. Duplicate blobs are deduplicated cleanly.
func (s *Store) PutBatch(raws [][]byte) ([][]byte, error) {
	if s.readOnly {
		return nil, ErrReadOnly
	}
	if len(raws) == 0 {
		return nil, nil
	}
	sums := make([][32]byte, len(raws))
	for i, raw := range raws {
		sums[i] = blake3.Sum256(raw)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	type pendingLoc struct {
		key [32]byte
		loc location
	}
	var buf bytes.Buffer
	var pending []pendingLoc
	flush := func() error {
		if buf.Len() == 0 {
			return nil
		}
		if _, err := s.active.Write(buf.Bytes()); err != nil {
			return err
		}
		if err := s.active.Sync(); err != nil {
			return err
		}
		s.activeSz += int64(buf.Len())
		for _, p := range pending {
			s.index[p.key] = p.loc
		}
		buf.Reset()
		pending = pending[:0]
		return nil
	}

	inBatch := make(map[[32]byte]struct{}, len(raws))
	for i, raw := range raws {
		sum := sums[i]
		key := sum[:]
		if _, ok := s.index[sum]; ok {
			continue
		}
		if _, dup := inBatch[sum]; dup {
			continue
		}
		frameLen := int64(frameHeaderLen + len(raw))
		if s.activeSz+int64(buf.Len()) > headerLen && s.activeSz+int64(buf.Len())+frameLen > maxSegmentBytes {
			if err := flush(); err != nil {
				return nil, err
			}
			if err := s.rotateLocked(); err != nil {
				return nil, err
			}
		}
		offset := s.activeSz + int64(buf.Len())
		if err := writeFrame(&buf, key, raw); err != nil {
			return nil, err
		}
		pending = append(pending, pendingLoc{
			key: sum,
			loc: location{segment: s.activeNum, offset: offset, valLen: uint32(len(raw))},
		})
		inBatch[sum] = struct{}{}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	keys := make([][]byte, len(raws))
	for i := range sums {
		k := make([]byte, keyLen)
		copy(k, sums[i][:])
		keys[i] = k
	}
	return keys, nil
}

// Get returns the raw bytes for key, verifying integrity by re-hashing.
// The frame is fetched with a single pread (ReadAt) on the cached read-only
// segment handle while holding the read lock, so concurrent Gets proceed in
// parallel and GC/Close cannot close the handle mid-read.
func (s *Store) Get(key []byte) ([]byte, error) {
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
		f := s.readFDs[loc.segment]
		if f == nil {
			s.mu.RUnlock()
			if _, err := s.ensureReadFD(loc.segment); err != nil {
				return nil, err
			}
			continue // re-validate index/FD under a fresh read lock
		}
		buf := make([]byte, frameHeaderLen+int(loc.valLen))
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
		return val, nil
	}
}

// GC reclaims every blob whose key is not in reachable. Callers MUST invoke GC
// only after the new snapshot is durably renamed. It rewrites live blobs into a
// fresh segment, then removes the old ones.
// GC reclaims every blob whose key is not in reachable. Callers MUST invoke GC
// only after the new snapshot is durably renamed. Live blobs are streamed, in
// (segment, offset) order, from one open reader per old segment into fresh
// segment(s) numbered after the old maximum, rotating at maxSegmentBytes; the
// old segments are removed only after the compacted segments are durable.
func (s *Store) GC(reachable map[string]struct{}) error {
	if s.readOnly {
		return ErrReadOnly
	}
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
			if _, ok := reachable[string(k[:])]; !ok {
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
		if _, ok := reachable[string(k[:])]; !ok {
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
		h := blake3.New(32, nil)
		if _, err := io.CopyN(outW, io.TeeReader(reader, h), int64(storedValLen)); err != nil {
			return fail(err)
		}
		if !bytes.Equal(h.Sum(nil), e.key[:]) {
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
		if err := s.active.Sync(); err != nil {
			return err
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

// Close fsyncs and closes the active segment and every cached read handle.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	if s.active != nil {
		if err := s.active.Sync(); err != nil {
			firstErr = err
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
