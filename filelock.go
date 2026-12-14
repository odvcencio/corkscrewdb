package corkscrewdb

import (
	"path/filepath"
	"sync"
)

type inProcessLockState struct {
	exclusive bool
	readers   int
}

var (
	activeFileLocksMu sync.Mutex
	activeFileLocks   = make(map[string]*inProcessLockState)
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
	if state, exists := activeFileLocks[key]; exists && (state.exclusive || state.readers > 0) {
		return false
	}
	activeFileLocks[key] = &inProcessLockState{exclusive: true}
	return true
}

func claimInProcessReadLock(key string) bool {
	activeFileLocksMu.Lock()
	defer activeFileLocksMu.Unlock()
	state, exists := activeFileLocks[key]
	if exists && state.exclusive {
		return false
	}
	if !exists {
		state = &inProcessLockState{}
		activeFileLocks[key] = state
	}
	state.readers++
	return true
}

func releaseInProcessLock(key string) {
	if key == "" {
		return
	}
	activeFileLocksMu.Lock()
	defer activeFileLocksMu.Unlock()
	state, exists := activeFileLocks[key]
	if !exists {
		return
	}
	state.exclusive = false
	if state.readers == 0 {
		delete(activeFileLocks, key)
	}
}

func releaseInProcessReadLock(key string) {
	if key == "" {
		return
	}
	activeFileLocksMu.Lock()
	defer activeFileLocksMu.Unlock()
	state, exists := activeFileLocks[key]
	if !exists || state.readers == 0 {
		return
	}
	state.readers--
	if state.readers == 0 && !state.exclusive {
		delete(activeFileLocks, key)
	}
}
