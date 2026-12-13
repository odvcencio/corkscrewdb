//go:build !unix && !windows

package corkscrewdb

import "sync"

type fileLock struct {
	mu     sync.Mutex
	key    string
	closed bool
}

func acquireFileLock(dir string) (*fileLock, error) {
	key := canonicalLockKey(dir)
	if !claimInProcessLock(key) {
		return nil, ErrDatabaseLocked
	}
	return &fileLock{key: key}, nil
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
	releaseInProcessLock(l.key)
	l.key = ""
	return nil
}
