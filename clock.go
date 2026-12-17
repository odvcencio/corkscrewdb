package corkscrewdb

import (
	"crypto/rand"
	"encoding/hex"
	"sync/atomic"
	"time"
)

const (
	hlcLogicalBits    = 20
	hlcLogicalMask    = (1 << hlcLogicalBits) - 1
	witnessMaxSkewMs  = uint64(60_000) // reject remote clocks more than 60 s ahead
)

// packHLC packs wall-clock milliseconds and a logical counter into a uint64.
// Upper 44 bits = physical millis, lower 20 bits = logical counter.
func packHLC(physMs, logical uint64) uint64 {
	return (physMs << hlcLogicalBits) | (logical & hlcLogicalMask)
}

// unpackHLC extracts the physical millis and logical counter from a packed HLC.
func unpackHLC(hlc uint64) (physMs, logical uint64) {
	return hlc >> hlcLogicalBits, hlc & hlcLogicalMask
}

// HLC is a Hybrid Logical Clock that packs wall-clock milliseconds and a
// logical counter into a single uint64, providing both monotonicity and
// physical-time correlation. The packed clock is held in an atomic.Uint64
// and advanced with compare-and-swap loops, so Now/Witness/Current are
// lock-free and safe for concurrent use without a mutex.
type HLC struct {
	clock   atomic.Uint64
	actorID string
}

func newHLC(actorID string) *HLC {
	return &HLC{actorID: actorID}
}

// wallNow returns current wall-clock time in milliseconds.
// Extracted as a package-level var so tests could swap it if needed.
var wallNow = func() uint64 {
	return uint64(time.Now().UnixMilli())
}

// Now advances the HLC and returns a new, strictly-increasing timestamp.
// It picks max(wall_ms, last_physical) and increments the logical counter.
// If the logical counter overflows 20 bits, the physical component advances
// by 1 and the logical counter resets to 0.
func (h *HLC) Now() uint64 {
	// Sample the wall clock once; CAS retries reuse this sample rather than
	// re-reading the clock on every contention retry.
	nowMs := wallNow()
	for {
		prev := h.clock.Load()
		prevPhys, prevLogical := unpackHLC(prev)

		var physMs, logical uint64
		if nowMs > prevPhys {
			// Wall clock advanced: use it, reset logical.
			physMs = nowMs
			logical = 0
		} else {
			// Wall clock hasn't advanced (or went backward): stay on prevPhys.
			physMs = prevPhys
			logical = prevLogical + 1
			if logical > hlcLogicalMask {
				// Logical overflow: advance physical by 1, reset logical.
				physMs++
				logical = 0
			}
		}

		next := packHLC(physMs, logical)
		if h.clock.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// Witness merges a remote HLC value into this clock, rejecting any remote whose
// physical component exceeds local wall-clock by more than witnessMaxSkewMs,
// so one peer cannot poison the cluster's physical clock arbitrarily.
func (h *HLC) Witness(remote uint64) {
	h.witnessWithMaxPhys(remote, wallNow()+witnessMaxSkewMs)
}

// WitnessBatchMax witnesses the maximum remote clock observed across a batch
// (e.g. a WAL replay segment or a replicated batch) in a single CAS update.
// The wall clock is sampled exactly once and the witnessMaxSkewMs guard is
// applied once to maxRemote: witnessing the packed maximum dominates every
// other remote in the batch, so if the maximum is inside the skew window all
// batch members are, and if it is beyond the window the batch is rejected
// with no partial witness (no clock movement).
func (h *HLC) WitnessBatchMax(maxRemote uint64) {
	h.witnessWithMaxPhys(maxRemote, wallNow()+witnessMaxSkewMs)
}

// witnessWithMaxPhys is the shared lock-free max-witness core for Witness and
// WitnessBatchMax. maxPhys is the caller-hoisted wallNow()+witnessMaxSkewMs
// bound, sampled once by the caller.
func (h *HLC) witnessWithMaxPhys(remote, maxPhys uint64) {
	remotePhys, _ := unpackHLC(remote)
	if remotePhys > maxPhys {
		return // reject: too far in the future
	}
	for {
		cur := h.clock.Load()
		if remote <= cur {
			return
		}
		if h.clock.CompareAndSwap(cur, remote) {
			return
		}
	}
}

// Current returns the last HLC value without advancing the clock.
func (h *HLC) Current() uint64 {
	return h.clock.Load()
}

// ActorID returns the actor identifier for this clock.
func (h *HLC) ActorID() string {
	return h.actorID
}

func generateActorID() string {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

func generateSeed() int64 {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return int64(uint64(buf[0]) |
		uint64(buf[1])<<8 |
		uint64(buf[2])<<16 |
		uint64(buf[3])<<24 |
		uint64(buf[4])<<32 |
		uint64(buf[5])<<40 |
		uint64(buf[6])<<48 |
		uint64(buf[7])<<56)
}
