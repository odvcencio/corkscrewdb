package corkscrewdb

import (
	"encoding/binary"
	"math"
	"sync"
	"testing"

	"m31labs.dev/turboquant"
)

func TestHLCPackUnpack(t *testing.T) {
	cases := []struct {
		physMs  uint64
		logical uint64
	}{
		{0, 0},
		{1, 0},
		{0, 1},
		{1234567890123, 999999},
		{(1 << 44) - 1, (1 << 20) - 1}, // max values
	}
	for _, tc := range cases {
		packed := packHLC(tc.physMs, tc.logical)
		gotPhys, gotLogical := unpackHLC(packed)
		if gotPhys != tc.physMs {
			t.Errorf("packHLC(%d, %d): unpack physical = %d, want %d", tc.physMs, tc.logical, gotPhys, tc.physMs)
		}
		if gotLogical != tc.logical {
			t.Errorf("packHLC(%d, %d): unpack logical = %d, want %d", tc.physMs, tc.logical, gotLogical, tc.logical)
		}
	}
}

func TestHLCOrdering(t *testing.T) {
	a := packHLC(100, 0)
	b := packHLC(100, 1)
	c := packHLC(101, 0)
	if !(a < b) {
		t.Fatalf("expected a < b: %d >= %d", a, b)
	}
	if !(b < c) {
		t.Fatalf("expected b < c: %d >= %d", b, c)
	}
}

func TestHLCNowAdvances(t *testing.T) {
	h := newHLC("test-actor")
	prev := h.Now()
	for i := 0; i < 1000; i++ {
		cur := h.Now()
		if cur <= prev {
			t.Fatalf("Now() did not advance at iteration %d: prev=%d cur=%d", i, prev, cur)
		}
		prev = cur
	}
}

func TestHLCWitness(t *testing.T) {
	orig := wallNow
	defer func() { wallNow = orig }()
	const nowMs = uint64(1_000_000)
	wallNow = func() uint64 { return nowMs }

	h := newHLC("test-actor")
	_ = h.Now()
	_ = h.Now()

	// Create a remote clock within the allowed skew window (10 s ahead).
	remote := packHLC(nowMs+10_000, 42)
	h.Witness(remote)

	next := h.Now()
	if next <= remote {
		t.Fatalf("after Witness(%d), Now()=%d should be > remote", remote, next)
	}
}

func TestHLCLogicalOverflow(t *testing.T) {
	h := newHLC("test-actor")
	// Set the clock state so logical is at max (2^20 - 1).
	maxLogical := uint64((1 << 20) - 1)
	// Use a physical time beyond the real wall clock so wallNow doesn't dominate.
	physMs := uint64(1) << 43 // far future
	h.clock.Store(packHLC(physMs, maxLogical))

	// Override wall clock to return something smaller so the overflow path is taken.
	origWallNow := wallNow
	wallNow = func() uint64 { return 1000 }
	defer func() { wallNow = origWallNow }()

	next := h.Now()
	gotPhys, gotLogical := unpackHLC(next)
	// On overflow, physical should advance and logical should reset to 0.
	if gotPhys != physMs+1 {
		t.Fatalf("expected physical to advance to %d on overflow, got %d", physMs+1, gotPhys)
	}
	if gotLogical != 0 {
		t.Fatalf("expected logical to reset to 0 on overflow, got %d", gotLogical)
	}
}

func TestHLCActorTiebreak(t *testing.T) {
	// Two HLCs with the same packed value but different actor IDs.
	// The sort order should be deterministic via string comparison on actor.
	h1 := newHLC("aaa")
	h2 := newHLC("zzz")

	// Force both to the same clock value.
	target := packHLC(1000, 5)
	h1.clock.Store(target)
	h2.clock.Store(target)

	// "aaa" < "zzz", so given the same HLC, aaa should sort before zzz.
	if !(h1.ActorID() < h2.ActorID()) {
		t.Fatal("expected aaa < zzz for actor ID comparison")
	}
	if h1.Current() != h2.Current() {
		t.Fatal("expected same clock value for tiebreak test")
	}
}

func TestWitnessClampsFarFutureRemote(t *testing.T) {
	orig := wallNow
	defer func() { wallNow = orig }()
	const nowMs = uint64(1_000_000)
	wallNow = func() uint64 { return nowMs }

	h := newHLC("a")
	farFuture := packHLC(nowMs+120_000, 0)
	h.Witness(farFuture)
	phys, _ := unpackHLC(h.Current())
	if phys > nowMs+witnessMaxSkewMs {
		t.Fatalf("Witness accepted a clock %d ms ahead (max %d)", phys-nowMs, witnessMaxSkewMs)
	}

	h2 := newHLC("b")
	near := packHLC(nowMs+5_000, 0)
	h2.Witness(near)
	if h2.Current() != near {
		t.Fatalf("Witness rejected an in-bound clock: got %d want %d", h2.Current(), near)
	}
}

func TestHLCWitnessBatchMax(t *testing.T) {
	orig := wallNow
	defer func() { wallNow = orig }()
	const nowMs = uint64(1_000_000)
	wallCalls := 0
	wallNow = func() uint64 { wallCalls++; return nowMs }

	h := newHLC("batch")
	nearMax := packHLC(nowMs+5_000, 7)
	h.WitnessBatchMax(nearMax)
	if wallCalls != 1 {
		t.Fatalf("WitnessBatchMax sampled wallNow %d times, want exactly 1 (hoisted)", wallCalls)
	}
	if h.Current() != nearMax {
		t.Fatalf("WitnessBatchMax(near) = %d, want %d", h.Current(), nearMax)
	}

	// An older batch maximum is a no-op (still one wall sample per call).
	h.WitnessBatchMax(packHLC(nowMs+1_000, 0))
	if wallCalls != 2 || h.Current() != nearMax {
		t.Fatalf("older WitnessBatchMax moved clock: calls=%d current=%d want %d/%d", wallCalls, h.Current(), 2, nearMax)
	}

	// Far-future batch maximum is rejected by the same skew guard as Witness.
	far := packHLC(nowMs+120_000, 0)
	h.WitnessBatchMax(far)
	if wallCalls != 3 {
		t.Fatalf("far WitnessBatchMax sampled wallNow %d times total, want 3", wallCalls)
	}
	if phys, _ := unpackHLC(h.Current()); phys > nowMs+witnessMaxSkewMs {
		t.Fatalf("WitnessBatchMax accepted far-future clock phys=%d", phys)
	}
	if h.Current() != nearMax {
		t.Fatalf("rejected WitnessBatchMax moved clock: got %d want %d", h.Current(), nearMax)
	}
}

func TestHLCConcurrentNowUnique(t *testing.T) {
	h := newHLC("concurrent")
	const goroutines = 8
	const perGoroutine = 250
	seen := make(map[uint64]struct{}, goroutines*perGoroutine)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			prev := uint64(0)
			for i := 0; i < perGoroutine; i++ {
				v := h.Now()
				if v <= prev {
					t.Errorf("Now() not monotonic within goroutine: prev=%d cur=%d", prev, v)
				}
				prev = v
				mu.Lock()
				seen[v] = struct{}{}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != goroutines*perGoroutine {
		t.Fatalf("Now() returned duplicates under concurrency: %d unique of %d", len(seen), goroutines*perGoroutine)
	}
}

// --- vector_storage helpers (same package; co-located here because the
// claimed test files for this change are clock_test.go/view_cache_test.go) ---

func TestVectorStorageRawFloat32Bytes(t *testing.T) {
	vec := []float32{0, math.Float32frombits(0x80000000), 1.5, -2.25, math.Float32frombits(0x7fc00001), math.Float32frombits(0x7f800000)}
	got := rawFloat32Bytes(vec)
	var want []byte
	for _, v := range vec {
		want = binary.LittleEndian.AppendUint32(want, math.Float32bits(v))
	}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("byte %d = %#x, want %#x (vec=%v)", i, got[i], want[i], vec)
		}
	}
	back, err := decodeRawFloat32(got)
	if err != nil {
		t.Fatal(err)
	}
	for i := range vec {
		if math.Float32bits(back[i]) != math.Float32bits(vec[i]) {
			t.Fatalf("roundtrip[%d] bits = %#x, want %#x", i, math.Float32bits(back[i]), math.Float32bits(vec[i]))
		}
	}
	if empty := rawFloat32Bytes(nil); empty == nil || len(empty) != 0 {
		t.Fatalf("empty input = %v (nil=%v), want non-nil empty", empty, empty == nil)
	}
}

func TestVectorStorageValidateQuantizedPayloadWithSizes(t *testing.T) {
	mseBytes, signBytes := turboquant.IPQuantizedSizes(4, 2)
	good := &turboquant.IPQuantized{MSE: make([]byte, mseBytes), Signs: make([]byte, signBytes)}
	if err := validateQuantizedPayloadWithSizes(good, 4, mseBytes, signBytes); err != nil {
		t.Fatalf("valid payload rejected: %v", err)
	}
	if err := validateQuantizedPayloadWithSizes(nil, 4, mseBytes, signBytes); err == nil {
		t.Fatal("nil payload accepted")
	}
	if err := validateQuantizedPayloadWithSizes(good, 0, mseBytes, signBytes); err == nil {
		t.Fatal("zero expectedDim accepted")
	}
	badMSE := &turboquant.IPQuantized{MSE: make([]byte, mseBytes+1), Signs: make([]byte, signBytes)}
	if err := validateQuantizedPayloadWithSizes(badMSE, 4, mseBytes, signBytes); err == nil {
		t.Fatal("bad MSE length accepted")
	}
	badSigns := &turboquant.IPQuantized{MSE: make([]byte, mseBytes), Signs: make([]byte, signBytes+1)}
	if err := validateQuantizedPayloadWithSizes(badSigns, 4, mseBytes, signBytes); err == nil {
		t.Fatal("bad Signs length accepted")
	}
	// Arbitrary precomputed sizes (no IPQuantizedSizes call in this path).
	arbitrary := &turboquant.IPQuantized{MSE: make([]byte, 3), Signs: make([]byte, 2)}
	if err := validateQuantizedPayloadWithSizes(arbitrary, 16, 3, 2); err != nil {
		t.Fatalf("payload matching precomputed sizes rejected: %v", err)
	}
	// Legacy wrapper retains its behavior.
	if err := validateQuantizedPayload(good, 4, 2); err != nil {
		t.Fatalf("legacy validateQuantizedPayload rejected valid payload: %v", err)
	}
	if err := validateQuantizedPayload(badMSE, 4, 2); err == nil {
		t.Fatal("legacy validateQuantizedPayload accepted bad MSE length")
	}
}
