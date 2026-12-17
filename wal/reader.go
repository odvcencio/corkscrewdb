package wal

import (
	"bufio"
	"errors"
	"io"
	"os"
	"sync"
)

const readerBufSize = 256 << 10

// bufReaderPool holds 256 KiB bufio.Readers reused across segment readers.
var bufReaderPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, readerBufSize) },
}

// Reader replays entries from one WAL segment.
type Reader struct {
	file   *os.File
	br     *bufio.Reader // buffered layer over file; persists across Next calls so prefetched bytes are never lost
	dec    *entryDecoder // reused decode state across Next calls
	path   string
	offset int64 // start offset of the next entry to read
	entry  Entry
	err    error
	eof    bool // true when the segment has no more bytes to read
}

// NewReader opens one segment for replay. Zero-byte segments are recognized
// up front and never allocate a bufio.Reader.
func NewReader(path string) (*Reader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	r := &Reader{file: file, path: path, dec: &entryDecoder{}}
	if info.Size() == 0 {
		r.eof = true
		return r, nil
	}
	br := bufReaderPool.Get().(*bufio.Reader)
	br.Reset(file)
	r.br = br
	return r, nil
}

func (r *Reader) Next() bool {
	if r.err != nil || r.eof || r.br == nil {
		return false
	}
	start := r.offset
	// The countingReader wraps the *bufio.Reader: it counts only the bytes
	// ReadEntry actually consumes from the buffer, never the bytes bufio has
	// prefetched from the file. cr.n therefore stays the exact logical frame
	// length, preserving the clean-EOF vs truncated-tail vs interior-corrupt
	// (ErrWALCorrupt offset) semantics of the unbuffered reader.
	entry, n, err := readEntryCounting(r.br, r.dec)
	if err == nil {
		r.entry = entry
		r.offset += n
		return true
	}
	// Classify the failure at `start`.
	if errors.Is(err, io.EOF) {
		// Clean tail: frame began exactly at EOF (nothing consumed).
		return false
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		// Truncated trailing frame: partial bytes, file ends mid-entry.
		return false
	}
	// Interior corruption: CRC/format failure with a fully-present frame.
	r.err = &ErrWALCorrupt{Segment: r.path, Offset: start, Err: err}
	return false
}

func (r *Reader) Entry() Entry  { return r.entry }
func (r *Reader) Offset() int64 { return r.offset }
func (r *Reader) Err() error    { return r.err }

func (r *Reader) Close() error {
	if r.br != nil {
		r.br.Reset(nil)
		bufReaderPool.Put(r.br)
		r.br = nil
	}
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}
