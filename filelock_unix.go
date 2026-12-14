//go:build unix

package corkscrewdb

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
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
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		releaseInProcessLock(key)
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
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
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		releaseInProcessReadLock(key)
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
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
		if err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN); err != nil {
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
