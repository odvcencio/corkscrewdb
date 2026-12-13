//go:build linux && cgo && cuda

package corkscrewdb

import (
	eosruntime "m31labs.dev/eos/runtime"
	"m31labs.dev/eos/runtime/backends/cuda"
	"m31labs.dev/eos/runtime/backends/metal"
)

func newEosRuntime() *eosruntime.Runtime {
	return eosruntime.New(cuda.New(), metal.New())
}
