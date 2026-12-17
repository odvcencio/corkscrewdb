package corkscrewdb

import (
	"errors"
	"fmt"
	"math"
	"unsafe"

	snap "m31labs.dev/corkscrewdb/snapshot"
	walpkg "m31labs.dev/corkscrewdb/wal"
	"m31labs.dev/turboquant"
)

func indexTypeString(t IndexType) string {
	if t == IndexHNSW {
		return "hnsw"
	}
	return "flat"
}

// hostLittleEndian reports whether the host byte order is little-endian,
// detected once at package init (the overwhelmingly common case); the raw
// float32 fast path below is only valid when it is true.
var hostLittleEndian = func() bool {
	var i uint16 = 1
	return *(*byte)(unsafe.Pointer(&i)) == 1
}()

// rawFloat32Bytes encodes a float32 slice little-endian for the raw store.
// On little-endian hosts (detected once in hostLittleEndian) the encoding is
// a single bulk copy of the vector's in-memory bytes, preserving every bit
// pattern exactly (including NaN payloads and -0); on big-endian hosts it
// falls back to explicit per-element little-endian shifts.
func rawFloat32Bytes(vec []float32) []byte {
	out := make([]byte, len(vec)*4)
	if len(vec) == 0 {
		return out
	}
	if hostLittleEndian {
		copy(out, unsafe.Slice((*byte)(unsafe.Pointer(&vec[0])), len(vec)*4))
		return out
	}
	for i, v := range vec {
		bits := math.Float32bits(v)
		o := i * 4
		out[o] = byte(bits)
		out[o+1] = byte(bits >> 8)
		out[o+2] = byte(bits >> 16)
		out[o+3] = byte(bits >> 24)
	}
	return out
}

func toWALQuantized(qv *turboquant.IPQuantized) *walpkg.QuantizedVector {
	if qv == nil {
		return nil
	}
	return &walpkg.QuantizedVector{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
}

// cloneWALQuantized deep-clones a wal.QuantizedVector so a replicated/streamed
// WAL payload is carried verbatim with no aliasing of the wire buffers.
func cloneWALQuantized(qv *walpkg.QuantizedVector) *walpkg.QuantizedVector {
	if qv == nil {
		return nil
	}
	return &walpkg.QuantizedVector{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
}

// cloneWALSparse deep-clones a wal.SparseBlock.
func cloneWALSparse(sb *walpkg.SparseBlock) *walpkg.SparseBlock {
	if sb == nil {
		return nil
	}
	return &walpkg.SparseBlock{
		Indices: append([]uint32(nil), sb.Indices...),
		Values:  append([]float32(nil), sb.Values...),
	}
}

// cloneWALChildren deep-clones a slice of wal.ChildVector.
func cloneWALChildren(children []walpkg.ChildVector) []walpkg.ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]walpkg.ChildVector, len(children))
	for i, child := range children {
		out[i] = walpkg.ChildVector{
			ID:        child.ID,
			Quantized: cloneWALQuantized(child.Quantized),
			Dim:       child.Dim,
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
		}
	}
	return out
}

func fromWALQuantized(qv *walpkg.QuantizedVector) *turboquant.IPQuantized {
	if qv == nil {
		return nil
	}
	out := turboquant.IPQuantized{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
	return &out
}

func toWALSparse(sv *SparseVector) *walpkg.SparseBlock {
	if sv == nil || len(sv.Indices) == 0 {
		return nil
	}
	return &walpkg.SparseBlock{
		Indices: append([]uint32(nil), sv.Indices...),
		Values:  append([]float32(nil), sv.Values...),
	}
}

func fromWALSparse(sb *walpkg.SparseBlock) *SparseVector {
	if sb == nil {
		return nil
	}
	return &SparseVector{Indices: append([]uint32(nil), sb.Indices...), Values: append([]float32(nil), sb.Values...)}
}

func toWALChildren(children []ChildVector) []walpkg.ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]walpkg.ChildVector, len(children))
	for i, child := range children {
		out[i] = walpkg.ChildVector{
			ID:        child.ID,
			Quantized: toWALQuantized(child.Quantized),
			Dim:       child.dim,
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
		}
	}
	return out
}

func fromWALChildren(children []walpkg.ChildVector) []ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]ChildVector, len(children))
	for i, child := range children {
		out[i] = ChildVector{
			ID:        child.ID,
			Quantized: fromWALQuantized(child.Quantized),
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
			dim:       child.Dim,
		}
	}
	return out
}

func toSnapshotQuantized(qv *turboquant.IPQuantized) *snap.QuantizedVector {
	if qv == nil {
		return nil
	}
	return &snap.QuantizedVector{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
}

func fromSnapshotQuantized(qv *snap.QuantizedVector) *turboquant.IPQuantized {
	if qv == nil {
		return nil
	}
	out := turboquant.IPQuantized{
		MSE:     append([]byte(nil), qv.MSE...),
		Signs:   append([]byte(nil), qv.Signs...),
		ResNorm: qv.ResNorm,
		Norm:    qv.Norm,
	}
	return &out
}

func toSnapshotSparse(sv *SparseVector) *snap.SparseBlock {
	if sv == nil || len(sv.Indices) == 0 {
		return nil
	}
	return &snap.SparseBlock{
		Indices: append([]uint32(nil), sv.Indices...),
		Values:  append([]float32(nil), sv.Values...),
	}
}

func fromSnapshotSparse(sb *snap.SparseBlock) *SparseVector {
	if sb == nil {
		return nil
	}
	return &SparseVector{Indices: append([]uint32(nil), sb.Indices...), Values: append([]float32(nil), sb.Values...)}
}

func toSnapshotChildren(children []ChildVector) []snap.ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]snap.ChildVector, len(children))
	for i, child := range children {
		out[i] = snap.ChildVector{
			ID:        child.ID,
			Quantized: toSnapshotQuantized(child.Quantized),
			Dim:       child.dim,
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
		}
	}
	return out
}

func fromSnapshotChildren(children []snap.ChildVector) []ChildVector {
	if len(children) == 0 {
		return nil
	}
	out := make([]ChildVector, len(children))
	for i, child := range children {
		out[i] = ChildVector{
			ID:        child.ID,
			Quantized: fromSnapshotQuantized(child.Quantized),
			Text:      child.Text,
			Metadata:  cloneMetadata(child.Metadata),
			dim:       child.Dim,
		}
	}
	return out
}

// validateQuantizedPayloadWithSizes validates qv against precomputed payload
// sizes. Callers validating many vectors that share (dim, bitWidth) should
// hoist the turboquant.IPQuantizedSizes call (and its panic guard) out of the
// per-vector loop and pass the results here, keeping this hot path free of
// any defer/recover closure. expectedDim is used for the dimension guard and
// diagnostics; mseBytes/signBytes are the exact expected MSE/Signs lengths.
func validateQuantizedPayloadWithSizes(qv *turboquant.IPQuantized, expectedDim, mseBytes, signBytes int) error {
	if qv == nil {
		return errors.New("corkscrewdb: missing quantized embedding")
	}
	if expectedDim <= 0 {
		return errors.New("corkscrewdb: collection dimension is required for quantized versions")
	}
	if len(qv.MSE) != mseBytes {
		return fmt.Errorf("corkscrewdb: invalid quantized payload MSE length %d for dim=%d, want %d", len(qv.MSE), expectedDim, mseBytes)
	}
	if len(qv.Signs) != signBytes {
		return fmt.Errorf("corkscrewdb: invalid quantized payload sign length %d for dim=%d, want %d", len(qv.Signs), expectedDim, signBytes)
	}
	return nil
}

func validateQuantizedPayload(qv *turboquant.IPQuantized, dim, bitWidth int) error {
	if qv == nil {
		return errors.New("corkscrewdb: missing quantized embedding")
	}
	if dim <= 0 {
		return errors.New("corkscrewdb: collection dimension is required for quantized versions")
	}
	if bitWidth < 2 {
		return fmt.Errorf("corkscrewdb: invalid quantized payload bit width %d", bitWidth)
	}
	var mseBytes, signBytes int
	var panicValue any
	func() {
		defer func() {
			panicValue = recover()
		}()
		mseBytes, signBytes = turboquant.IPQuantizedSizes(dim, bitWidth)
	}()
	if panicValue != nil {
		return fmt.Errorf("corkscrewdb: invalid quantized payload parameters dim=%d bit_width=%d: %v", dim, bitWidth, panicValue)
	}
	// Preserve the historical bit_width-bearing diagnostics of this wrapper;
	// validateQuantizedPayloadWithSizes (above) is the allocation/closure-free
	// hot path for callers that hoist the sizes themselves.
	if len(qv.MSE) != mseBytes {
		return fmt.Errorf("corkscrewdb: invalid quantized payload MSE length %d for dim=%d bit_width=%d, want %d", len(qv.MSE), dim, bitWidth, mseBytes)
	}
	if len(qv.Signs) != signBytes {
		return fmt.Errorf("corkscrewdb: invalid quantized payload sign length %d for dim=%d bit_width=%d, want %d", len(qv.Signs), dim, bitWidth, signBytes)
	}
	return nil
}
