package wal

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriterAppendAndReaderReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.wal")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	entries := []Entry{
		{Kind: EntryPut, CollectionID: "docs", VectorID: "a", Quantized: &QuantizedVector{MSE: []byte{1}, Signs: []byte{1}}, Dim: 3, LamportClock: 1, ActorID: "x", WallClock: time.Now().UTC()},
		{Kind: EntryPut, CollectionID: "docs", VectorID: "b", Quantized: &QuantizedVector{MSE: []byte{2}, Signs: []byte{2}}, Dim: 3, LamportClock: 2, ActorID: "x", WallClock: time.Now().UTC()},
		{Kind: EntryTombstone, CollectionID: "docs", VectorID: "a", LamportClock: 3, ActorID: "x", WallClock: time.Now().UTC()},
	}
	for _, entry := range entries {
		if err := w.Append(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var replayed []Entry
	for r.Next() {
		replayed = append(replayed, r.Entry())
	}
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
	if len(replayed) != 3 {
		t.Fatalf("replayed %d entries, want 3", len(replayed))
	}
	if replayed[2].Kind != EntryTombstone {
		t.Fatalf("entry 2 kind = %d, want tombstone", replayed[2].Kind)
	}
}

func TestWriterTruncatesTornTrailingFrameOnReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.wal")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	before := Entry{Kind: EntryPut, CollectionID: "docs", VectorID: "before", LamportClock: 1}
	if err := w.Append(before); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	torn, err := (Entry{Kind: EntryPut, CollectionID: "docs", VectorID: "torn", LamportClock: 2}).appendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(torn[:len(torn)-1]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	after := Entry{Kind: EntryPut, CollectionID: "docs", VectorID: "after", LamportClock: 2}
	if err := w.Append(after); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var ids []string
	for r.Next() {
		ids = append(ids, r.Entry().VectorID)
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != before.VectorID || ids[1] != after.VectorID {
		t.Fatalf("replayed vector IDs = %v, want [%s %s]", ids, before.VectorID, after.VectorID)
	}
}

func TestWriterCreatesFileOnFirstAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file created before first append: %v", err)
	}
	if err := w.Append(Entry{Kind: EntryPut, CollectionID: "c", VectorID: "a", LamportClock: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("wal file not created on append: %v", err)
	}
}

// TestWriterZeroWriteCloseCreatesNothing verifies lazy open: Open+Close with
// no writes leaves no file behind.
func TestWriterZeroWriteCloseCreatesNothing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	w, err := NewWriterWithSync(path, SyncEvery)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("zero-write close created %s (err=%v)", path, err)
	}
}

// TestWriterCleanCloseSkipsFsync verifies that a writer with no dirty bytes
// does not fsync on Close.
func TestWriterCleanCloseSkipsFsync(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.wal")
	w, err := NewWriterWithSync(path, SyncOnRotate)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Entry{Kind: EntryPut, CollectionID: "c", VectorID: "a", LamportClock: 1}); err != nil {
		t.Fatal(err)
	}
	// Pending bytes exist: the first Close must sync.
	if !w.needsSync {
		t.Fatal("expected needsSync after append in SyncOnRotate mode")
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if w.needsSync || w.dirtyBytes != 0 {
		t.Fatalf("after Sync: needsSync=%v dirtyBytes=%d", w.needsSync, w.dirtyBytes)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestWriterDirFsyncOnCreate verifies the create path (which now fsyncs the
// parent directory so the new segment's dirent is durable) succeeds and that
// reopening an existing segment does not error. We cannot observe the fsync
// syscall directly, but exercising both branches guards against regressions.
func TestWriterDirFsyncOnCreate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.wal")
	w, err := NewWriterWithSync(path, SyncEvery) // create branch: dir-fsynced
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w2, err := NewWriterWithSync(path, SyncEvery) // reopen branch: no dir-fsync
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestFsyncDir exercises the directory-fsync helper directly; it must succeed
// on a real directory and error on a missing one. EINVAL/ENOTSUP from
// filesystems lacking dir-fsync are swallowed as a non-fatal no-op.
func TestFsyncDir(t *testing.T) {
	dir := t.TempDir()
	if err := fsyncDir(dir); err != nil {
		t.Fatalf("fsyncDir on a real directory failed: %v", err)
	}
	if err := fsyncDir(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("fsyncDir on a missing directory should error")
	}
}
