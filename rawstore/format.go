package rawstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	rvsMagic       = uint32(0x52565331) // "RVS1"
	rvsVersion     = uint8(1)           // v0.3.0 floor
	keyLen         = 32                 // blake3-256
	frameHeaderLen = keyLen + 4         // key(32) + valueLen(u32) = 36
)

// ErrRVSFormat is returned for an unreadable or too-old .rvs segment header.
var ErrRVSFormat = errors.New("rawstore: invalid or too-old .rvs segment")

// segmentHeader returns the 5-byte .rvs segment header (magic LE u32 + version).
func segmentHeader() [headerLen]byte {
	var h [headerLen]byte
	binary.LittleEndian.PutUint32(h[:4], rvsMagic)
	h[4] = rvsVersion
	return h
}

func writeSegmentHeader(w io.Writer) error {
	h := segmentHeader()
	_, err := w.Write(h[:])
	return err
}

// checkSegmentHeader validates a raw 5-byte segment header.
func checkSegmentHeader(b []byte) error {
	if len(b) < headerLen {
		return ErrRVSFormat
	}
	magic := binary.LittleEndian.Uint32(b[:4])
	if magic != rvsMagic {
		return fmt.Errorf("%w: magic %x", ErrRVSFormat, magic)
	}
	version := b[4]
	if version < rvsVersion {
		return fmt.Errorf("%w: version %d", ErrRVSFormat, version)
	}
	if version != rvsVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrRVSFormat, version)
	}
	return nil
}

func readSegmentHeader(r io.Reader) error {
	var b [headerLen]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrRVSFormat
		}
		return err
	}
	return checkSegmentHeader(b[:])
}

// appendFrame appends key(32) + valueLen(u32 LE) + value to dst.
// Caller must pass a 32-byte key.
func appendFrame(dst, key, value []byte) []byte {
	dst = append(dst, key...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(value)))
	return append(dst, value...)
}

// writeFrame writes key(32) + valueLen(u32) + bytes.
func writeFrame(w io.Writer, key, value []byte) error {
	if len(key) != keyLen {
		return fmt.Errorf("rawstore: key must be %d bytes, got %d", keyLen, len(key))
	}
	if _, err := w.Write(key); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, uint32(len(value))); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

// maxRVSValueBytes caps the value allocation in readFrame.  No legitimate blob
// in a single .rvs segment can exceed the segment size ceiling (maxSegmentBytes,
// 64 MiB).  An inflated length prefix is corruption, not a plausible large blob.
const maxRVSValueBytes = maxSegmentBytes

// readFrameHeader reads only the 36-byte frame header (key + valueLen)
// without touching the payload bytes.
func readFrameHeader(r io.Reader) (key [32]byte, valLen uint32, err error) {
	var hdr [frameHeaderLen]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return key, 0, err
	}
	copy(key[:], hdr[:keyLen])
	return key, binary.LittleEndian.Uint32(hdr[keyLen:]), nil
}

// readFrame returns key, value, and the total bytes consumed by the frame.
func readFrame(r io.Reader) (key, value []byte, n int, err error) {
	key = make([]byte, keyLen)
	if _, err = io.ReadFull(r, key); err != nil {
		return nil, nil, 0, err
	}
	var valLen uint32
	if err = binary.Read(r, binary.LittleEndian, &valLen); err != nil {
		return nil, nil, 0, err
	}
	// Bound the declared length before allocating so an inflated length prefix
	// surfaces as a typed error rather than a multi-GiB allocation.
	if int64(valLen) > maxRVSValueBytes {
		return nil, nil, 0, fmt.Errorf("%w: frame value length too large %d (max %d)", ErrRVSFormat, valLen, maxRVSValueBytes)
	}
	value = make([]byte, valLen)
	if _, err = io.ReadFull(r, value); err != nil {
		return nil, nil, 0, err
	}
	return key, value, frameHeaderLen + int(valLen), nil
}
