//go:build linux

package bufio

import (
	"io"
	"sync/atomic"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type round10SpliceRun struct {
	producerPair spliceTestPair
	proxyPair    spliceTestPair
	received     chan []byte
	readErr      chan error
	writeErr     chan error
}

func newRound10SpliceRun(t *testing.T, payload []byte) *round10SpliceRun {
	t.Helper()
	run := &round10SpliceRun{
		producerPair: spliceTestNewPair(t, 1<<20),
		proxyPair:    spliceTestNewPair(t, 1<<20),
		received:     make(chan []byte, 1),
		readErr:      make(chan error, 1),
		writeErr:     make(chan error, 1),
	}
	go func() {
		data, err := io.ReadAll(run.proxyPair.server)
		if err != nil {
			run.readErr <- err
			return
		}
		run.received <- data
	}()
	go func() {
		_, err := run.producerPair.client.Write(payload)
		if err == nil {
			err = run.producerPair.client.CloseWrite()
		}
		run.writeErr <- err
	}()
	return run
}

func (r *round10SpliceRun) finish(t *testing.T, copied int64, payload []byte) {
	t.Helper()
	require.NoError(t, <-r.writeErr, "producer must write and half-close")
	require.NoError(t, r.proxyPair.client.CloseWrite())
	select {
	case received := <-r.received:
		require.Equal(t, payload, received, "the spliced payload must arrive byte-exact")
	case err := <-r.readErr:
		require.NoError(t, err, "consumer must reach EOF cleanly")
	case <-time.After(spliceTestDeadline):
		t.Fatal("timed out waiting for the consumer to reach EOF")
	}
	require.EqualValues(t, len(payload), copied, "reported byte count must equal the payload")
}

// TestRound10ActualSpliceHandledBytesAndNoUserBuffers runs the real copyDirect
// fast path over two independent loopback TCP pairs on Linux with the production
// splice implementation. handled=true plus the byte-exact stream and zero buf
// allocator traffic proves the splice path (not the userspace copy) moved the
// whole payload, including multiple maxSpliceSize iterations (2 MiB > 1 MiB).
func TestRound10ActualSpliceHandledBytesAndNoUserBuffers(t *testing.T) {
	spliceTestHookLock.Lock()
	defer spliceTestHookLock.Unlock()

	allocator := installCountingAllocator(t)
	payload := spliceTestPayload(t, 2<<20)
	run := newRound10SpliceRun(t, payload)
	before := allocator.snapshot()

	var readTotal atomic.Int64
	var writeTotal atomic.Int64
	handled, copied, err := copyDirect(
		run.producerPair.server,
		run.proxyPair.client,
		[]N.CountFunc{func(n int64) { readTotal.Add(n) }},
		[]N.CountFunc{func(n int64) { writeTotal.Add(n) }},
	)
	require.NoError(t, err)
	require.True(t, handled, "real TCP pair on Linux must take the splice fast path, not userspace fallback")
	after := allocator.snapshot()
	require.Equal(t, before.gets, after.gets,
		"splice must not allocate userspace buffers (gets %d -> %d)", before.gets, after.gets)
	require.Equal(t, before.puts, after.puts,
		"splice must not return userspace buffers to the pool (puts %d -> %d)", before.puts, after.puts)
	require.Zero(t, after.liveBuffers, "splice path must leave no pooled userspace buffer live")
	run.finish(t, copied, payload)
	require.EqualValues(t, len(payload), readTotal.Load(), "read counters must equal bytes moved")
	require.EqualValues(t, len(payload), writeTotal.Load(), "write counters must equal bytes moved")
	t.Logf("ROUND10_SPLICE handled=%v copied=%d readCounter=%d writeCounter=%d getsDelta=%d putsDelta=%d live=%d",
		handled, copied, readTotal.Load(), writeTotal.Load(), after.gets-before.gets, after.puts-before.puts, after.liveBuffers)
}

// TestRound10ActualSpliceGrowthBudget records the growth-permit budget on the same
// real splice path through the production permit entry point: the splice path does
// not enter the userspace growth loop, so it asks nothing (and owes no release)
// while still delivering all bytes; the userspace buffer pool is untouched.
func TestRound10ActualSpliceGrowthBudget(t *testing.T) {
	spliceTestHookLock.Lock()
	defer spliceTestHookLock.Unlock()

	allocator := installCountingAllocator(t)
	payload := spliceTestPayload(t, 2<<20)
	run := newRound10SpliceRun(t, payload)
	permit := &permitRecorder{}
	before := allocator.snapshot()
	copied, err := CopyWithIncreateBufferPermit(
		run.proxyPair.client,
		run.producerPair.server,
		DefaultIncreaseBufferAfter,
		DefaultBatchSize,
		permit.seam,
	)
	require.NoError(t, err)
	after := allocator.snapshot()
	asked, released := permit.counts()
	require.Zero(t, asked, "splice must not ask the userspace growth permit")
	require.Zero(t, released, "splice must not produce a growth permit release")
	require.Equal(t, before.gets, after.gets, "splice growth path must not call buf.Get")
	require.Equal(t, before.puts, after.puts, "splice growth path must not call buf.Put")
	require.Zero(t, after.liveBuffers)
	run.finish(t, copied, payload)
	t.Logf("ROUND10_SPLICE_BUDGET copied=%d asked=%d released=%d getsDelta=%d putsDelta=%d live=%d threshold=%d",
		copied, asked, released, after.gets-before.gets, after.puts-before.puts, after.liveBuffers, DefaultIncreaseBufferAfter)
}
