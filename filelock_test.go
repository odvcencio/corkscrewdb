package corkscrewdb

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestFileLockExclusivityAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "locked.csdb")

	db1, err := Open(dir, WithProvider(&mockProvider{dim: 8}))
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}

	// Second concurrent Open on the same directory must fail with ErrDatabaseLocked.
	db2, err := Open(dir, WithProvider(&mockProvider{dim: 8}))
	if !errors.Is(err, ErrDatabaseLocked) {
		if db2 != nil {
			_ = db2.Close()
		}
		t.Fatalf("second Open err = %v, want ErrDatabaseLocked", err)
	}

	// Closing db1 releases the lock so reopening succeeds.
	if err := db1.Close(); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}

	// Failed Open (e.g. embedding config mismatch) must release the lock cleanly.
	if _, err := Open(dir, WithProvider(&mockProvider{dim: 16})); err == nil {
		t.Fatal("expected embedding config mismatch error")
	}

	db3, err := Open(dir, WithProvider(&mockProvider{dim: 8}))
	if err != nil {
		t.Fatalf("reopen after failed Open: %v", err)
	}
	if err := db3.Close(); err != nil {
		t.Fatalf("db3.Close: %v", err)
	}
}
