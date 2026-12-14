//go:build windows

package corkscrewdb

import (
	"errors"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/windows"
)

type fileLock struct {
	mu     sync.Mutex
	file   *os.File
	key    string
	isRead bool
	closed bool
}

func acquireFileLock(dir string) (*fileLock, error) {
	key := canonicalLockKey(dir)
	if !claimInProcessLock(key) {
		return nil, ErrDatabaseLocked
	}
	lockPath := filepath.Join(dir, "LOCK")
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		releaseInProcessLock(key)
		return nil, err
	}
	var ol windows.Overlapped
	err = windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&ol,
	)
	if err != nil {
		_ = f.Close()
		releaseInProcessLock(key)
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, ErrDatabaseLocked
		}
		return nil, err
	}
	return &fileLock{
		file: f,
		key:  key,
	}, nil
}

func acquireReadFileLock(dir string) (*fileLock, error) {
	key := canonicalLockKey(dir)
	if !claimInProcessReadLock(key) {
		return nil, ErrDatabaseLocked
	}
	lockPath := filepath.Join(dir, "LOCK")
	f, err := os.Open(lockPath)
	if errors.Is(err, os.ErrNotExist) {
		f, err = os.OpenFile(lockPath, os.O_RDONLY|os.O_CREATE, 0o644)
	}
	if err != nil {
		releaseInProcessReadLock(key)
		return nil, err
	}
	var ol windows.Overlapped
	err = windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&ol,
	)
	if err != nil {
		_ = f.Close()
		releaseInProcessReadLock(key)
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, ErrDatabaseLocked
		}
		return nil, err
	}
	return &fileLock{
		file:   f,
		key:    key,
		isRead: true,
	}, nil
}

func (l *fileLock) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	var errs []error
	if l.file != nil {
		var ol windows.Overlapped
		if err := windows.UnlockFileEx(windows.Handle(l.file.Fd()), 0, 1, 0, &ol); err != nil {
			errs = append(errs, err)
		}
		if err := l.file.Close(); err != nil {
			errs = append(errs, err)
		}
		l.file = nil
	}
	if l.isRead {
		releaseInProcessReadLock(l.key)
	} else {
		releaseInProcessLock(l.key)
	}
	l.key = ""
	return errors.Join(errs...)
}
