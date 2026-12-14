//go:build !unix && !windows

package corkscrewdb

import "sync"

type fileLock struct {
	mu     sync.Mutex
	key    string
	isRead bool
	closed bool
}

func acquireFileLock(dir string) (*fileLock, error) {
	key := canonicalLockKey(dir)
	if !claimInProcessLock(key) {
		return nil, ErrDatabaseLocked
	}
	return &fileLock{key: key}, nil
}

func acquireReadFileLock(dir string) (*fileLock, error) {
	key := canonicalLockKey(dir)
	if !claimInProcessReadLock(key) {
		return nil, ErrDatabaseLocked
	}
	return &fileLock{key: key, isRead: true}, nil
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
	if l.isRead {
		releaseInProcessReadLock(l.key)
	} else {
		releaseInProcessLock(l.key)
	}
	l.key = ""
	return nil
}
