//go:build windows

package bufio

import (
	"math/bits"
	"syscall"
	"time"
	"unsafe"
)

// time.Now has low system granularity on Windows (observed at 1-2 ms on the benchmark host),
// which cannot time a small transfer. QueryPerformanceCounter is the clock the testing package
// itself uses for benchmarks on Windows, so the per-transfer latencies are measured with it.
// x/sys/windows does not expose it, so the two kernel32 procedures are called directly.

var (
	queryPerformanceCounterProc   = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")
	queryPerformanceFrequencyProc = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency")
	queryPerformanceFrequency     int64
)

func init() {
	queryPerformanceFrequencyProc.Call(uintptr(unsafe.Pointer(&queryPerformanceFrequency)))
}

func benchLatencyNow() int64 {
	var counter int64
	queryPerformanceCounterProc.Call(uintptr(unsafe.Pointer(&counter)))
	return counter
}

func benchLatencySince(start int64) time.Duration {
	delta := benchLatencyNow() - start
	hi, lo := bits.Mul64(uint64(delta), uint64(time.Second))
	quotient, _ := bits.Div64(hi, lo, uint64(queryPerformanceFrequency))
	return time.Duration(quotient)
}
