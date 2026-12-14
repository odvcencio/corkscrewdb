package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const defaultSegmentBytes int64 = 8 << 20

// maxPooledEncodeBuf caps the size of encode buffers retained in the pools.
const maxPooledEncodeBuf = 1 << 20

var encodePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64<<10)
		return &b
	},
}

var sizesPool = sync.Pool{
	New: func() any {
		s := make([]int, 0, 16)
		return &s
	},
}

func getEncodeBuf() *[]byte {
	b := encodePool.Get().(*[]byte)
	*b = (*b)[:0]
	return b
}

func putEncodeBuf(b *[]byte) {
	if cap(*b) > maxPooledEncodeBuf {
		return
	}
	*b = (*b)[:0]
	encodePool.Put(b)
}

func getSizesBuf() *[]int {
	s := sizesPool.Get().(*[]int)
	*s = (*s)[:0]
	return s
}

func putSizesBuf(s *[]int) {
	*s = (*s)[:0]
	sizesPool.Put(s)
}

// Stats is a snapshot of Manager commit counters.
type Stats struct {
	Appends      uint64 // entries committed durably
	Batches      uint64 // leader commit rounds (coalesced write groups)
	Fsyncs       uint64 // file.Sync() calls on segments
	BytesWritten uint64 // encoded bytes written to segments
}

// commitReq is one caller's pre-encoded entries waiting for a leader.
type commitReq struct {
	data  []byte // encoded bytes; owned by the request until done is closed
	sizes []int  // per-entry encoded sizes within data
	err   error  // commit outcome; written by the leader before close(done)
	done  chan struct{}
}

// Manager owns the active WAL segment and rotates when it grows too large.
//
// Appends use leader/follower group commit. Callers pre-encode their entries
// outside any lock and enqueue a commitReq. The first caller to find no leader
// active becomes the leader: it repeatedly drains the queue and commits each
// drained group with one coalesced write per touched segment plus one fsync
// per touched segment (under SyncEvery). Followers block until their request
// has been committed; no caller returns before its bytes are fsynced.
type Manager struct {
	mu              sync.Mutex // guards segment state below and the writer
	dir             string
	maxSegmentBytes int64
	syncMode        SyncMode
	activeNumber    int
	activePath      string
	activeSize      int64
	writer          *Writer
	closed          bool

	qmu     sync.Mutex
	queue   []*commitReq
	leading bool

	appends      atomic.Uint64
	batches      atomic.Uint64
	fsyncs       atomic.Uint64
	bytesWritten atomic.Uint64
}

// ManagerConfig configures WAL segment management.
type ManagerConfig struct {
	Dir             string
	MaxSegmentBytes int64
	SyncMode        SyncMode
}

func NewManager(dir string, maxSegmentBytes int64) (*Manager, error) {
	return NewManagerWithConfig(ManagerConfig{
		Dir:             dir,
		MaxSegmentBytes: maxSegmentBytes,
	})
}

// NewManagerWithConfig opens the manager. The active segment file is opened
// lazily on first append, so Open+Close with no appends creates no .wal file.
// A trailing 0-byte segment is reused as the active segment.
func NewManagerWithConfig(cfg ManagerConfig) (*Manager, error) {
	if cfg.MaxSegmentBytes <= 0 {
		cfg.MaxSegmentBytes = defaultSegmentBytes
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	segments, err := ListSegments(cfg.Dir)
	if err != nil {
		return nil, err
	}
	next := nextSegmentNumber(segments)
	if n := len(segments); n > 0 {
		if info, err := os.Stat(segments[n-1]); err == nil && info.Size() == 0 {
			next = segmentNumberOf(segments[n-1])
		}
	}
	path := segmentPath(cfg.Dir, next)
	writer, err := NewWriterWithSync(path, cfg.SyncMode)
	if err != nil {
		return nil, err
	}
	return &Manager{
		dir:             cfg.Dir,
		maxSegmentBytes: cfg.MaxSegmentBytes,
		syncMode:        cfg.SyncMode,
		activeNumber:    next,
		activePath:      path,
		writer:          writer,
	}, nil
}

// Stats returns a snapshot of the commit counters.
func (m *Manager) Stats() Stats {
	return Stats{
		Appends:      m.appends.Load(),
		Batches:      m.batches.Load(),
		Fsyncs:       m.fsyncs.Load(),
		BytesWritten: m.bytesWritten.Load(),
	}
}

// Append durably commits one entry (group-committed with concurrent callers).
func (m *Manager) Append(entry Entry) error {
	buf := getEncodeBuf()
	data, err := entry.appendBinary(*buf)
	if err != nil {
		putEncodeBuf(buf)
		return err
	}
	sizes := getSizesBuf()
	*sizes = append(*sizes, len(data))
	err = m.submit(&commitReq{data: data, sizes: *sizes})
	*buf = data
	putEncodeBuf(buf)
	putSizesBuf(sizes)
	return err
}

// AppendBatch durably commits a batch of entries. All entries are encoded into
// one shared buffer outside the lock; the batch is committed with one write
// per touched segment and one fsync per touched segment.
func (m *Manager) AppendBatch(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	buf := getEncodeBuf()
	sizes := getSizesBuf()
	data := *buf
	for i := range entries {
		start := len(data)
		encoded, err := entries[i].appendBinary(data)
		if err != nil {
			*buf = data
			putEncodeBuf(buf)
			putSizesBuf(sizes)
			return err
		}
		data = encoded
		*sizes = append(*sizes, len(data)-start)
	}
	err := m.submit(&commitReq{data: data, sizes: *sizes})
	*buf = data
	putEncodeBuf(buf)
	putSizesBuf(sizes)
	return err
}

// submit enqueues req and either waits for the current leader to commit it or
// becomes the leader itself. It returns req.err once req is durable.
func (m *Manager) submit(req *commitReq) error {
	req.done = make(chan struct{})
	m.qmu.Lock()
	m.queue = append(m.queue, req)
	if m.leading {
		m.qmu.Unlock()
		<-req.done
		return req.err
	}
	m.leading = true
	m.qmu.Unlock()

	// Leader: keep draining until the queue is empty, so requests that arrive
	// while a round is writing are coalesced into the next round.
	for {
		m.qmu.Lock()
		batch := m.queue
		m.queue = nil
		if len(batch) == 0 {
			m.leading = false
			m.qmu.Unlock()
			break
		}
		m.qmu.Unlock()
		m.commitBatch(batch)
		for _, r := range batch {
			close(r.done)
		}
	}
	return req.err
}

// commitBatch writes every request in batch to the WAL under m.mu, in queue
// order, rotating segments as needed. Contiguous bytes destined for the same
// segment are coalesced into one write, and each segment touched by the batch
// is fsynced once (SyncEvery) before its requests are marked successful. Once
// any write or sync fails, that error is recorded on the failing request and
// every later request in the batch.
func (m *Manager) commitBatch(batch []*commitReq) {
	m.batches.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer == nil || m.closed {
		for _, r := range batch {
			r.err = os.ErrClosed
		}
		return
	}

	var failed error
	var run []byte           // pending bytes for the active segment, not yet written
	var runReqs []*commitReq // requests whose bytes are in run

	// flush writes and fsyncs the pending run to the active segment and
	// settles the requests it covers.
	flush := func() {
		if len(run) > 0 && failed == nil {
			if err := m.writer.appendEncodedLocked(run); err != nil {
				failed = err
			} else {
				m.bytesWritten.Add(uint64(len(run)))
				m.activeSize += int64(len(run))
				if m.syncMode == SyncEvery {
					m.fsyncs.Add(1)
				}
			}
		}
		for _, r := range runReqs {
			if failed != nil {
				r.err = failed
			} else {
				m.appends.Add(uint64(len(r.sizes)))
			}
		}
		run = run[:0]
		runReqs = runReqs[:0]
	}

	for _, r := range batch {
		if failed != nil {
			r.err = failed
			continue
		}
		off := 0
		for _, sz := range r.sizes {
			entry := r.data[off : off+sz]
			off += sz
			effective := m.activeSize + int64(len(run))
			if effective > 0 && effective+int64(sz) > m.maxSegmentBytes {
				// Current run belongs to the old segment: commit it, then rotate.
				flush()
				if failed != nil {
					break
				}
				if err := m.rotateLocked(); err != nil {
					failed = err
					break
				}
			}
			run = append(run, entry...)
		}
		if failed == nil {
			runReqs = append(runReqs, r)
		} else {
			r.err = failed
		}
	}
	flush()
}

// Sync fsyncs the active segment if it has unsynced bytes.
func (m *Manager) Sync() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer == nil {
		return nil
	}
	return m.writer.syncLocked()
}

// Close fsyncs (only if dirty) and closes the active segment.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer == nil {
		return nil
	}
	err := m.writer.closeLocked()
	m.writer = nil
	m.closed = true
	return err
}

// PruneAndReset removes all existing WAL segments and opens a fresh segment.
func (m *Manager) PruneAndReset() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer != nil {
		if err := m.writer.closeLocked(); err != nil {
			return err
		}
		m.writer = nil
	}
	segments, err := ListSegments(m.dir)
	if err != nil {
		return err
	}
	for _, segment := range segments {
		if err := os.Remove(segment); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	m.activeNumber = 1
	m.activePath = segmentPath(m.dir, m.activeNumber)
	writer, err := NewWriterWithSync(m.activePath, m.syncMode)
	if err != nil {
		return err
	}
	m.writer = writer
	m.activeSize = 0
	m.closed = false
	return nil
}

func (m *Manager) ActivePath() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activePath
}

func ListSegments(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	segments := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		segments = append(segments, filepath.Join(dir, entry.Name()))
	}
	sort.Strings(segments)
	return segments, nil
}

// rotateLocked closes the active segment (fsyncing it only if it has unsynced
// bytes) and switches to the next segment number. The new segment's file is
// opened lazily on its first write. Caller must hold m.mu.
func (m *Manager) rotateLocked() error {
	if err := m.writer.closeLocked(); err != nil {
		return err
	}
	m.activeNumber++
	m.activePath = segmentPath(m.dir, m.activeNumber)
	writer, err := NewWriterWithSync(m.activePath, m.syncMode)
	if err != nil {
		return err
	}
	m.writer = writer
	m.activeSize = 0
	return nil
}

// nextSegmentNumber returns the number for a fresh segment after the last
// listed one (1 when there are none).
func nextSegmentNumber(paths []string) int {
	if len(paths) == 0 {
		return 1
	}
	n := segmentNumberOf(paths[len(paths)-1])
	if n == 0 {
		return len(paths) + 1
	}
	return n + 1
}

// segmentNumberOf parses the numeric stem of a segment path. Unparseable names
// yield 0 (nextSegmentNumber falls back to the segment count in that case).
func segmentNumberOf(path string) int {
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	n, err := strconv.Atoi(stem)
	if err != nil {
		return 0
	}
	return n
}

func segmentPath(dir string, number int) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.wal", number))
}
