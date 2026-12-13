package corkscrewdb

import (
	"path/filepath"
	"sync"
)

var (
	activeFileLocksMu sync.Mutex
	activeFileLocks   = make(map[string]struct{})
)

func canonicalLockKey(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = filepath.Clean(dir)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	return abs
}

func claimInProcessLock(key string) bool {
	activeFileLocksMu.Lock()
	defer activeFileLocksMu.Unlock()
	if _, exists := activeFileLocks[key]; exists {
		return false
	}
	activeFileLocks[key] = struct{}{}
	return true
}

func releaseInProcessLock(key string) {
	if key == "" {
		return
	}
	activeFileLocksMu.Lock()
	delete(activeFileLocks, key)
	activeFileLocksMu.Unlock()
}
