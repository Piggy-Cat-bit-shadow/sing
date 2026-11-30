package bufio

import (
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// Tests for the buffers a vectorised read waiter holds while it waits for readability.
//
// # The property
//
// A read waiter is called only when the copy loop wants data. When the read finds nothing,
// the runtime parks the goroutine in the poller and calls the read function again once the
// socket becomes readable. That park is unbounded: it lasts as long as the peer sends
// nothing, which for an idle connection is minutes to hours.
//
// The single-buffer waiter already releases its buffer when the read finds nothing. The
// vectorised one did not: it kept its whole batch (DefaultBatchSize buffers, 64 KiB each once
// the copy has grown) referenced in w.buffers across the wait, so every idle direction pinned
// a batch of empty buffers. On a phone with hundreds of idle connections that is tens of
// megabytes held for no data at all.
//
// # How this is observed
//
// buf.Buffer.Release() is idempotent from the outside, so a test cannot ask a buffer whether
// it is still owned. Instead a counting allocator is installed as buf.DefaultAllocator: it
// counts the pooled arrays currently checked out (Get without a matching Put). That count is
// the real ownership record, and it is measured in the exact state production parks in: after
// the read function has reported "would block" (EAGAIN / WSAEWOULDBLOCK), which is when
// rawConn.Read stops calling it and waits.
//
// A dedicated non-blocking socket is used to reach that state deterministically. A socket
// created by Go's net package is blocking-mode on Windows (its poller uses overlapped I/O), so
// there a direct read of an empty socket blocks instead of returning WSAEWOULDBLOCK; the
// fixture bypasses net and opens a plain non-blocking socket, which returns "would block" on
// both platforms. Nothing here depends on scheduler timing.
//
// Reverting the waiter to retain its buffers across the wait fails
// TestVectorisedReadWaiterHoldsNoBufferWhileWaiting (8 buffers) and
// TestVectorisedReadWaiterReleasesBuffersOnReadError (8 buffers) on every platform, and
// TestVectorisedCopyHoldsNoBufferWhileIdle with 512 KiB on POSIX.

// countingAllocator wraps the process allocator and records the pooled arrays currently
// checked out. liveBytes uses cap(), which is the pool block size, so Get/Put of the same
// array cannot drift.
type countingAllocator struct {
	inner buf.Allocator

	access      sync.Mutex
	liveBuffers int
	liveBytes   int
	peakBuffers int
	peakBytes   int
	gets        int
	puts        int
}

type allocatorSnapshot struct {
	liveBuffers int
	liveBytes   int
	gets        int
	puts        int
}

func (a *countingAllocator) Get(size int) []byte {
	data := a.inner.Get(size)
	if data == nil {
		return nil
	}
	a.access.Lock()
	a.liveBuffers++
	a.liveBytes += cap(data)
	a.gets++
	if a.liveBuffers > a.peakBuffers {
		a.peakBuffers = a.liveBuffers
		a.peakBytes = a.liveBytes
	}
	a.access.Unlock()
	return data
}

func (a *countingAllocator) Put(data []byte) error {
	err := a.inner.Put(data)
	if err != nil || data == nil {
		return err
	}
	a.access.Lock()
	a.liveBuffers--
	a.liveBytes -= cap(data)
	a.puts++
	a.access.Unlock()
	return nil
}

func (a *countingAllocator) snapshot() allocatorSnapshot {
	a.access.Lock()
	defer a.access.Unlock()
	return allocatorSnapshot{liveBuffers: a.liveBuffers, liveBytes: a.liveBytes, gets: a.gets, puts: a.puts}
}

func (a *countingAllocator) resetPeak() {
	a.access.Lock()
	defer a.access.Unlock()
	a.peakBuffers = a.liveBuffers
	a.peakBytes = a.liveBytes
}

func (a *countingAllocator) peak() (int, int) {
	a.access.Lock()
	defer a.access.Unlock()
	return a.peakBuffers, a.peakBytes
}

// installCountingAllocator swaps in the counting allocator for the duration of one sequential
// test. Package tests that call t.Parallel are suspended until the sequential ones finish, so
// the swap cannot race a parallel test; the copy goroutines these tests start are joined
// before the test returns.
func installCountingAllocator(t testing.TB) *countingAllocator {
	t.Helper()
	allocator := &countingAllocator{inner: buf.DefaultAllocator}
	buf.DefaultAllocator = allocator
	t.Cleanup(func() {
		buf.DefaultAllocator = allocator.inner
	})
	return allocator
}

// testRawConn and testSyscallConn let a waiter be built without a net.Conn: the tests drive
// the read function directly, so only the waiter's own state matters.
type testRawConn struct{}

func (testRawConn) Control(f func(uintptr)) error    { return nil }
func (testRawConn) Read(f func(uintptr) bool) error  { return nil }
func (testRawConn) Write(f func(uintptr) bool) error { return nil }

type testSyscallConn struct{}

func (testSyscallConn) Read([]byte) (int, error) { return 0, io.EOF }

func (testSyscallConn) SyscallConn() (syscall.RawConn, error) { return testRawConn{}, nil }

// newSyntheticVectorisedReadWaiter builds the real syscall waiter over a fake connection, so
// the tests can call its read function with a raw descriptor of their choosing.
func newSyntheticVectorisedReadWaiter(t testing.TB) *vectorisedSyscallReadWaiter {
	t.Helper()
	waiter, created := CreateVectorisedReadWaiter(testSyscallConn{})
	require.True(t, created)
	readWaiter, isSyscallWaiter := waiter.(*vectorisedSyscallReadWaiter)
	require.True(t, isSyscallWaiter)
	readWaiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: DefaultBatchSize})
	t.Cleanup(func() {
		// Only buffers the waiter still owns; handed-over ones are released by their consumer.
		for _, buffer := range readWaiter.buffers {
			buffer.Release()
		}
	})
	return readWaiter
}

// newTestVectorisedReadWaiter builds the syscall waiter over a real connection.
func newTestVectorisedReadWaiter(t testing.TB, conn net.Conn) *vectorisedSyscallReadWaiter {
	t.Helper()
	waiter, created := CreateVectorisedReadWaiter(conn)
	require.True(t, created)
	readWaiter, isSyscallWaiter := waiter.(*vectorisedSyscallReadWaiter)
	require.True(t, isSyscallWaiter)
	readWaiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: DefaultBatchSize})
	t.Cleanup(func() {
		for _, buffer := range readWaiter.buffers {
			buffer.Release()
		}
	})
	return readWaiter
}

// driveToWouldBlock puts the waiter into the state the poller parks in: the read function has
// reported "would block" after at least one buffer acquisition. On Windows the first call only
// arms the readiness probe, so the loop drives it until a real read attempt.
func driveToWouldBlock(t testing.TB, waiter *vectorisedSyscallReadWaiter, fd uintptr, allocator *countingAllocator) {
	t.Helper()
	for range 4 {
		allocator.resetPeak()
		done := waiter.readFunc(fd)
		require.False(t, done, "an empty socket must report would-block, not complete the read")
		if peakBuffers, _ := allocator.peak(); peakBuffers > 0 {
			return
		}
	}
	t.Fatal("the waiter never acquired a buffer before reporting would-block")
}

func concatTestBuffers(buffers []*buf.Buffer) []byte {
	var data []byte
	for _, buffer := range buffers {
		data = append(data, buffer.Bytes()...)
	}
	return data
}

func fillTestPattern(data []byte) {
	for index := range data {
		data[index] = byte(index*31 + 7)
	}
}

// TestVectorisedReadWaiterHoldsNoBufferWhileWaiting is the core regression: at the moment the
// waiter has reported "would block" (the state the poller parks in), it must own no data
// buffer at all, exactly as the single-buffer waiter already did.
func TestVectorisedReadWaiterHoldsNoBufferWhileWaiting(t *testing.T) {
	allocator := installCountingAllocator(t)
	fd := newNonBlockingTestSocket(t)
	waiter := newSyntheticVectorisedReadWaiter(t)

	driveToWouldBlock(t, waiter, fd, allocator)

	live := allocator.snapshot()
	require.Zero(t, live.liveBuffers,
		"the waiter parked waiting for readability still owns %d data buffers holding %d bytes; "+
			"a vectorised read must give its buffers back when the read finds nothing",
		live.liveBuffers, live.liveBytes)
	require.Zero(t, live.liveBytes)
	for index, buffer := range waiter.buffers {
		require.Nil(t, buffer, "buffer slot %d is still referenced across the wait", index)
	}
	require.Zero(t, waiter.readBuffers)
}

// TestVectorisedReadWaiterReleasesBuffersOnReadError covers a real read error: the read
// function completes with w.readErr set and no buffer is handed over, so every buffer it
// acquired must be released. A bad descriptor produces EBADF / WSAENOTSOCK without touching a
// real connection.
func TestVectorisedReadWaiterReleasesBuffersOnReadError(t *testing.T) {
	allocator := installCountingAllocator(t)
	waiter := newSyntheticVectorisedReadWaiter(t)

	badFD := ^uintptr(0)
	var done bool
	for range 2 {
		done = waiter.readFunc(badFD)
		if done {
			break
		}
	}
	require.True(t, done, "a failing read must complete the read function, not report would-block")
	require.Error(t, waiter.readErr)
	require.Zero(t, waiter.readBuffers)
	for index, buffer := range waiter.buffers {
		require.Nil(t, buffer, "buffer slot %d outlived a failed read", index)
	}
	require.Zero(t, allocator.snapshot().liveBuffers,
		"a failed read must give back every buffer it acquired")
}

// TestVectorisedReadWaiterBatchSlots guards the other half of the contract: the fix gives
// buffers back only while waiting, not between reads, and a read that spans several buffers
// still uses the configured batch.
//
// A datagram socket is the deterministic fixture: one datagram is delivered whole in one
// read, so its size decides exactly how many slots it spans (100 bytes -> one slot, one
// buffer plus 1000 bytes -> two slots). A TCP stream can deliver a single write in pieces,
// which would make the slot count depend on scheduling.
func TestVectorisedReadWaiterBatchSlots(t *testing.T) {
	allocator := installCountingAllocator(t)
	serverConn, clientConn, clientAddr := UDPPipe(t)
	t.Cleanup(func() {
		serverConn.Close()
		clientConn.Close()
	})
	udpClient, isConn := clientConn.(net.Conn)
	require.True(t, isConn)
	waiter := newTestVectorisedReadWaiter(t, udpClient)

	firstPayload := make([]byte, 100)
	fillTestPattern(firstPayload)
	_, err := serverConn.WriteTo(firstPayload, clientAddr.UDPAddr())
	require.NoError(t, err)
	buffers, err := waiter.WaitReadBuffers()
	require.NoError(t, err)
	require.Equal(t, firstPayload, concatTestBuffers(buffers))
	require.Equal(t, 1, len(buffers))
	buf.ReleaseMulti(buffers)
	require.Equal(t, DefaultBatchSize-1, allocator.snapshot().liveBuffers,
		"the unused slots are kept for the next read")

	secondPayload := make([]byte, buf.BufferSize+1000)
	fillTestPattern(secondPayload)
	_, err = serverConn.WriteTo(secondPayload, clientAddr.UDPAddr())
	require.NoError(t, err)
	buffers, err = waiter.WaitReadBuffers()
	require.NoError(t, err)
	require.Equal(t, secondPayload, concatTestBuffers(buffers))
	require.Equal(t, 2, len(buffers), "a datagram larger than one buffer must span two slots")
	buf.ReleaseMulti(buffers)
	require.Equal(t, DefaultBatchSize-2, allocator.snapshot().liveBuffers,
		"exactly the slots handed to the consumer were released")
}

// TestVectorisedReadWaiterReleasesBuffersOnEOF covers the zero-length read: the waiter keeps
// unused slots for the next batch, and EOF is the last read, so those slots must be released
// rather than left to the garbage collector.
func TestVectorisedReadWaiterReleasesBuffersOnEOF(t *testing.T) {
	allocator := installCountingAllocator(t)
	peerConn, readConn := TCPPipe(t)
	waiter := newTestVectorisedReadWaiter(t, readConn)

	payload := make([]byte, 100)
	fillTestPattern(payload)
	_, err := peerConn.Write(payload)
	require.NoError(t, err)
	buffers, err := waiter.WaitReadBuffers()
	require.NoError(t, err)
	require.Equal(t, payload, concatTestBuffers(buffers))
	buf.ReleaseMulti(buffers)
	require.Equal(t, DefaultBatchSize-1, allocator.snapshot().liveBuffers,
		"the waiter keeps the unused slots for the next read")

	require.NoError(t, peerConn.Close())
	_, err = waiter.WaitReadBuffers()
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, allocator.snapshot().liveBuffers,
		"EOF ends the read loop, so the slots kept for the next batch must be released")
	for index, buffer := range waiter.buffers {
		require.Nil(t, buffer, "buffer slot %d outlived the EOF", index)
	}
}

// recordingVectorisedWriter is a destination that is not an fd, which keeps splice out of the
// copy engine and forces the vectorised read path, while taking buffer ownership the way
// every real vectorised writer does.
type recordingVectorisedWriter struct {
	access sync.Mutex
	data   []byte
}

func (w *recordingVectorisedWriter) Write(p []byte) (int, error) {
	w.access.Lock()
	w.data = append(w.data, p...)
	w.access.Unlock()
	return len(p), nil
}

func (w *recordingVectorisedWriter) WriteVectorised(buffers []*buf.Buffer) error {
	w.access.Lock()
	for _, buffer := range buffers {
		w.data = append(w.data, buffer.Bytes()...)
	}
	w.access.Unlock()
	buf.ReleaseMulti(buffers)
	return nil
}

func (w *recordingVectorisedWriter) written() int {
	w.access.Lock()
	defer w.access.Unlock()
	return len(w.data)
}

// TestVectorisedCopyHoldsNoBufferWhileIdle drives the real copy engine through the vectorised
// path and measures the ownership record while the connection is idle: the state a relay
// connection spends nearly all of its life in.
func TestVectorisedCopyHoldsNoBufferWhileIdle(t *testing.T) {
	allocator := installCountingAllocator(t)
	sourcePeer, sourceConn := TCPPipe(t)
	destination := &recordingVectorisedWriter{}

	copyErr := make(chan error, 1)
	go func() {
		// increaseBufferAfter=1 forces the switch to the enlarged, vectorised batch as soon
		// as the first bytes have moved, which is the state an established relay reaches.
		_, err := CopyWithIncreateBuffer(destination, sourceConn, 1, DefaultBatchSize)
		copyErr <- err
	}()
	stopCopy := func() {
		sourcePeer.Close()
		select {
		case err := <-copyErr:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("copy did not return after the source closed")
		}
	}
	defer stopCopy()

	const payloadLen = 600 * 1000
	payload := make([]byte, payloadLen)
	fillTestPattern(payload)
	go func() {
		_, _ = sourcePeer.Write(payload)
	}()
	require.Eventually(t, func() bool {
		return destination.written() >= payloadLen
	}, 5*time.Second, 5*time.Millisecond)

	// The payload has been delivered; the copy loop is now (or is about to be) parked in
	// WaitReadBuffers. Wait for the accounting to settle before reading it.
	idle := waitForStableLive(t, allocator, 2*time.Second)
	require.Zero(t, idle.liveBuffers,
		"an idle vectorised copy direction holds %d empty buffers (%d bytes); it must hold none",
		idle.liveBuffers, idle.liveBytes)
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, allocator.snapshot().liveBuffers, "the waited buffers must not come back while still idle")

	// The first read after the idle wait transfers normally, and acquires its buffers then.
	getsBefore := allocator.snapshot().gets
	_, err := sourcePeer.Write([]byte("after-idle"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return destination.written() >= payloadLen+len("after-idle")
	}, 5*time.Second, 5*time.Millisecond)
	require.NotZero(t, allocator.snapshot().gets-getsBefore, "the wake-up read must acquire its buffers")
}

// waitForStableLive samples the ownership record until it has been unchanged for three
// consecutive samples, so a transient state (a batch still being written out) is not mistaken
// for the parked state.
func waitForStableLive(t *testing.T, allocator *countingAllocator, timeout time.Duration) allocatorSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := allocator.snapshot()
	stable := 0
	for time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		current := allocator.snapshot()
		if current.liveBuffers == last.liveBuffers && current.liveBytes == last.liveBytes {
			stable++
			if stable >= 3 {
				return current
			}
		} else {
			stable = 0
			last = current
		}
	}
	return allocator.snapshot()
}
