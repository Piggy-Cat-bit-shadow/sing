package bufio

import (
	"net"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"

	"github.com/stretchr/testify/require"
)

// Benchmarks for the buffers a vectorised read waiter owns across a wait.
//
// # What is measured
//
// BenchmarkVectorisedReadWaitCycle isolates the transition the fix changes: a read attempt
// that finds nothing and returns to the poller. Before the fix the waiter kept its batch and
// the next attempt reused it for free; after the fix the batch is released and re-acquired
// after readiness. The benchmark reports the price of that: ns/op, B/op and allocs/op.
//
// BenchmarkVectorisedCopy measures the end-to-end cost on the real copy engine: a long-lived
// copy whose direction is forced onto the vectorised path from the first byte, delivering one
// chunk at a time. Between chunks the copy loop parks in WaitReadBuffers, so each iteration
// measures an idle-connection wake-up plus a transfer, and the per-chunk latency is reported
// as p50/p99. That is where giving the buffers back on the wake-up path could show up in the
// tail even when the average is unchanged.

// BenchmarkVectorisedReadWaitCycle measures one "the read found nothing" transition.
func BenchmarkVectorisedReadWaitCycle(b *testing.B) {
	fd := newNonBlockingTestSocket(b)
	waiter := newSyntheticVectorisedReadWaiter(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if waiter.readFunc(fd) {
			b.Fatal("an empty socket completed the read")
		}
	}
}

// BenchmarkVectorisedCopy measures throughput and per-transfer latency on the real copy
// engine, with the vectorised batch path reached from the first byte.
func BenchmarkVectorisedCopy(b *testing.B) {
	for _, payloadLen := range []int{4 << 10, 1 << 20} {
		b.Run(itoaBench(payloadLen), func(b *testing.B) {
			payload := make([]byte, payloadLen)
			fillTestPattern(payload)
			sourcePeer, sourceConn := tcpPipeBench(b)
			destination := &countingVectorisedWriter{}
			copied := make(chan error, 1)
			go func() {
				_, err := CopyWithIncreateBuffer(destination, sourceConn, 1, DefaultBatchSize)
				copied <- err
			}()
			b.Cleanup(func() {
				sourcePeer.Close()
				select {
				case err := <-copied:
					require.NoError(b, err)
				case <-time.After(5 * time.Second):
					b.Error("copy did not return after the source closed")
				}
				sourceConn.Close()
			})
			latencies := make([]time.Duration, 0, 4096)
			var target int64
			b.SetBytes(int64(payloadLen))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				target += int64(payloadLen)
				start := benchLatencyNow()
				if _, err := sourcePeer.Write(payload); err != nil {
					b.Fatal(err)
				}
				for destination.written() < target {
					runtime.Gosched()
				}
				elapsed := benchLatencySince(start)
				if len(latencies) < cap(latencies) {
					latencies = append(latencies, elapsed)
				}
			}
			b.StopTimer()
			if len(latencies) > 1 {
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				last := len(latencies) - 1
				b.ReportMetric(float64(latencies[len(latencies)/2].Nanoseconds()), "p50-ns")
				b.ReportMetric(float64(latencies[last*99/100].Nanoseconds()), "p99-ns")
			}
		})
	}
}

// countingVectorisedWriter counts the bytes the copy hands over and releases every buffer it
// owns, the way a real vectorised writer does, without keeping the payload. The copy loop is
// the only writer; the benchmark reads the counter after the expected byte count is reached.
type countingVectorisedWriter struct {
	writtenBytes atomic.Int64
}

func (w *countingVectorisedWriter) Write(p []byte) (int, error) {
	w.writtenBytes.Add(int64(len(p)))
	return len(p), nil
}

func (w *countingVectorisedWriter) WriteVectorised(buffers []*buf.Buffer) error {
	var n int64
	for _, buffer := range buffers {
		n += int64(buffer.Len())
	}
	w.writtenBytes.Add(n)
	buf.ReleaseMulti(buffers)
	return nil
}

func (w *countingVectorisedWriter) written() int64 {
	return w.writtenBytes.Load()
}

// tcpPipeBench is TCPPipe for benchmarks: it does not register per-call cleanups, because a
// failed iteration must still leave the fixture closable.
func tcpPipeBench(tb testing.TB) (net.Conn, net.Conn) {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(tb, err)
	accepted := make(chan net.Conn, 1)
	go func() {
		serverConn, acceptErr := listener.Accept()
		if acceptErr != nil {
			accepted <- nil
			return
		}
		accepted <- serverConn
	}()
	clientConn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(tb, err)
	serverConn := <-accepted
	require.NotNil(tb, serverConn)
	listener.Close()
	return serverConn, clientConn
}
