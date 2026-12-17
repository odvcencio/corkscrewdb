package wal

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// SyncMode controls when the WAL writer calls fsync.
type SyncMode int

const (
	// SyncEvery fsyncs after every append. Safe but slower.
	SyncEvery SyncMode = iota
	// SyncOnRotate fsyncs only on segment rotation and close. Faster but
	// the last few entries can be lost on crash.
	SyncOnRotate
)

// Writer appends WAL entries to a single segment.
//
// The underlying file is opened lazily on the first write, so a Writer that
// is opened and closed without ever appending creates no file at all (and
// performs no directory fsync). A trailing 0-byte segment is reused as-is.
type Writer struct {
	mu         sync.Mutex
	path       string
	file       *os.File
	syncMode   SyncMode
	closed     bool
	dirtyBytes int64 // bytes written since the last successful fsync
	needsSync  bool  // true when written bytes have not been fsynced
}

func NewWriter(path string) (*Writer, error) {
	return NewWriterWithSync(path, SyncEvery)
}

// NewWriterWithSync returns a Writer for path. No file is created or opened
// until the first write (see ensureOpenLocked).
func NewWriterWithSync(path string, mode SyncMode) (*Writer, error) {
	return &Writer{path: path, syncMode: mode}, nil
}

// ensureOpenLocked opens (creating if needed) the segment file on first use.
// A brand-new segment's directory entry is fsynced once so the dirent is
// durable; reopening an existing segment (including a 0-byte one) does not
// dir-fsync. Caller must hold w.mu or the owning Manager's mutex.
func (w *Writer) ensureOpenLocked() error {
	if w.file != nil {
		return nil
	}
	dir := filepath.Dir(w.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	created := false
	if _, err := os.Stat(w.path); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		created = true
	}
	if info, statErr := os.Stat(w.path); statErr == nil && info.Size() > 0 {
		r, err := NewReader(w.path)
		if err != nil {
			return err
		}
		for r.Next() {
		}
		validOffset := r.Offset()
		scanErr := r.Err()
		closeErr := r.Close()
		if scanErr != nil {
			return scanErr
		}
		if closeErr != nil {
			return closeErr
		}
		if validOffset < info.Size() {
			if err := os.Truncate(w.path, validOffset); err != nil {
				return err
			}
			f, err := os.OpenFile(w.path, os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			err = f.Sync()
			_ = f.Close()
			if err != nil {
				return err
			}
		}
	}
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if created {
		if err := fsyncDir(dir); err != nil {
			_ = file.Close()
			return err
		}
	}
	w.file = file
	return nil
}

// fsyncDir fsyncs a directory so that a newly created segment's directory entry
// (filename) is durable, mirroring the snapshot/manifest writers' dir-fsync.
// On filesystems lacking directory fsync support the syscall may return
// EINVAL/ENOTSUP; that is treated as a non-fatal no-op.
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

func (w *Writer) Append(entry Entry) error {
	data, err := entry.appendBinary(nil)
	if err != nil {
		return err
	}
	return w.appendEncoded(data)
}

func (w *Writer) appendEncoded(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendEncodedLocked(data)
}

// appendEncodedLocked writes data and fsyncs (in SyncEvery mode) without
// taking w.mu. The caller must hold w.mu, or hold the owning Manager's mutex,
// which serializes all Manager-mediated access to this writer (a Manager's
// writer never escapes the Manager).
func (w *Writer) appendEncodedLocked(data []byte) error {
	if w.closed {
		return os.ErrClosed
	}
	if len(data) == 0 {
		return nil
	}
	if err := w.ensureOpenLocked(); err != nil {
		return err
	}
	if _, err := w.file.Write(data); err != nil {
		w.needsSync = true
		w.dirtyBytes += int64(len(data))
		return err
	}
	w.dirtyBytes += int64(len(data))
	w.needsSync = true
	if w.syncMode == SyncEvery {
		return w.syncFileLocked()
	}
	return nil
}

// syncFileLocked fsyncs the open file if there are unsynced bytes.
func (w *Writer) syncFileLocked() error {
	if !w.needsSync || w.file == nil {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.needsSync = false
	w.dirtyBytes = 0
	return nil
}

func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

// syncLocked is Sync without taking w.mu; see appendEncodedLocked for the
// locking contract.
func (w *Writer) syncLocked() error {
	if w.closed {
		return nil
	}
	return w.syncFileLocked()
}

func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closeLocked()
}

// closeLocked is Close without taking w.mu; see appendEncodedLocked for the
// locking contract. A clean writer (nothing unsynced) skips the fsync.
func (w *Writer) closeLocked() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file == nil {
		return nil
	}
	if err := w.syncFileLocked(); err != nil {
		_ = w.file.Close()
		w.file = nil
		return err
	}
	err := w.file.Close()
	w.file = nil
	return err
}
