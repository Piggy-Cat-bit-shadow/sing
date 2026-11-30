//go:build !windows

package bufio

import "time"

// time.Now is a high-resolution clock on these platforms, so per-transfer latencies can be
// measured with it directly.

func benchLatencyNow() int64 {
	return time.Now().UnixNano()
}

func benchLatencySince(start int64) time.Duration {
	return time.Duration(benchLatencyNow() - start)
}
