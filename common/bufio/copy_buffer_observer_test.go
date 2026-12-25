package bufio

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type copyBufferObserverEvent struct {
	requested int
	backing   int
}

type copyBufferObserverRecorder struct {
	access   sync.Mutex
	acquires []copyBufferObserverEvent
	releases []copyBufferObserverEvent
}

func (r *copyBufferObserverRecorder) observer() *buf.BufferObserver {
	return &buf.BufferObserver{
		OnAcquire: func(requested, backing int) {
			r.access.Lock()
			r.acquires = append(r.acquires, copyBufferObserverEvent{requested: requested, backing: backing})
			r.access.Unlock()
		},
		OnRelease: func(requested, backing int) {
			r.access.Lock()
			r.releases = append(r.releases, copyBufferObserverEvent{requested: requested, backing: backing})
			r.access.Unlock()
		},
	}
}

func (r *copyBufferObserverRecorder) events() ([]copyBufferObserverEvent, []copyBufferObserverEvent) {
	r.access.Lock()
	defer r.access.Unlock()
	return append([]copyBufferObserverEvent(nil), r.acquires...), append([]copyBufferObserverEvent(nil), r.releases...)
}

type copyMTUDiscardWriter struct {
	mtu int
}

func (w *copyMTUDiscardWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *copyMTUDiscardWriter) WriteBuffer(buffer *buf.Buffer) error {
	buffer.Release()
	return nil
}
func (w *copyMTUDiscardWriter) WriterMTU() int { return w.mtu }

// TestCopyWithObserverReportsRealGrowthBackingAndZeroNet drives the production userspace
// extended copy: a 40000-byte growth request must be observed as the real 65536-byte backing
// slice, and after the copy every acquired buffer is released (net zero).
func TestCopyWithObserverReportsRealGrowthBackingAndZeroNet(t *testing.T) {
	recorder := &copyBufferObserverRecorder{}
	payload := bytes.Repeat([]byte("g"), 90000)
	permits := 0
	written, err := CopyWithIncreateBufferPermitObserved(
		&copyMTUDiscardWriter{mtu: 40000},
		bytes.NewReader(payload),
		1,
		DefaultBatchSize,
		func() (func(), bool) {
			permits++
			return nil, true
		},
		recorder.observer(),
	)
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), written)
	require.Equal(t, 1, permits)

	acquires, releases := recorder.events()
	require.NotEmpty(t, acquires)
	require.Equal(t, acquires, releases, "every acquired buffer must have exactly one final release")
	var requestedSum, backingSum int
	var sawRounded bool
	for _, event := range acquires {
		requestedSum += event.requested
		backingSum += event.backing
		if event.requested == 40000 {
			require.Equal(t, 65536, event.backing, "a 40000-byte growth request gets a 65536-byte backing slice")
			sawRounded = true
		}
	}
	require.True(t, sawRounded, "the growth boundary must have allocated a 40000-byte request")
	require.Greater(t, backingSum, requestedSum, "pool buckets round requested sizes up to a backing class")
	require.GreaterOrEqual(t, backingSum-requestedSum, 0)
}

type copyHoldingWriter struct {
	access sync.Mutex
	held   []*buf.Buffer
	calls  int
}

func (w *copyHoldingWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *copyHoldingWriter) WriteBuffer(buffer *buf.Buffer) error {
	w.access.Lock()
	defer w.access.Unlock()
	w.calls++
	if len(w.held) == 0 {
		w.held = append(w.held, buffer)
		return nil
	}
	buffer.Release()
	return nil
}
func (w *copyHoldingWriter) heldBuffer() *buf.Buffer {
	w.access.Lock()
	defer w.access.Unlock()
	if len(w.held) == 0 {
		return nil
	}
	return w.held[0]
}

// TestCopyObserverKeepsWriterHeldBufferUntilFinalRelease is the handoff negative control:
// WriteBuffer returning does NOT mean the writer returned the buffer. The observer must keep
// the current backing capacity until that writer calls Release, and only then return to zero.
func TestCopyObserverKeepsWriterHeldBufferUntilFinalRelease(t *testing.T) {
	recorder := &copyBufferObserverRecorder{}
	destination := &copyHoldingWriter{}
	payload := []byte("writer-holding-payload")
	written, err := CopyWithIncreateBufferPermitObserved(
		destination,
		bytes.NewReader(payload),
		DefaultIncreaseBufferAfter,
		DefaultBatchSize,
		nil,
		recorder.observer(),
	)
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), written)

	held := destination.heldBuffer()
	require.NotNil(t, held, "the writer returns from WriteBuffer while still holding its buffer")
	acquires, releases := recorder.events()
	require.Len(t, releases, 1, "only the EOF buffer was released by the engine path")
	require.Len(t, acquires, 2)
	require.Equal(t, 32768, acquires[0].backing)
	require.Equal(t, 32768, held.RawCap(), "the held buffer's backing is still present")
	require.Equal(t, 32768, acquires[0].backing+acquires[1].backing-releases[0].backing,
		"the held buffer remains current while the writer still owns it")

	held.Release()
	acquires, releases = recorder.events()
	require.Equal(t, acquires, releases)
}

// copyWaitTestReader is a small ReadWaiter: it allocates its buffer through the options passed
// to InitializeReadWaiter, exactly like the production syscall waiters. It proves the observer
// crosses copyWaitWithPool as well as the extended loop.
type copyWaitTestReader struct {
	payload []byte
	options N.ReadWaitOptions
	read    bool
}

func (r *copyWaitTestReader) Read(p []byte) (int, error) { return 0, io.EOF }
func (r *copyWaitTestReader) InitializeReadWaiter(options N.ReadWaitOptions) bool {
	r.options = options
	return false
}
func (r *copyWaitTestReader) WaitReadBuffer() (*buf.Buffer, error) {
	if r.read {
		return nil, io.EOF
	}
	r.read = true
	buffer := r.options.NewBuffer()
	if _, err := buffer.Write(r.payload); err != nil && err != io.ErrShortBuffer {
		return nil, err
	}
	return buffer, nil
}

func TestCopyObserverFlowsThroughReadWaiterOptions(t *testing.T) {
	recorder := &copyBufferObserverRecorder{}
	source := &copyWaitTestReader{payload: []byte("waiter-path")}
	written, err := CopyWithIncreateBufferPermitObserved(
		io.Discard,
		source,
		DefaultIncreaseBufferAfter,
		DefaultBatchSize,
		nil,
		recorder.observer(),
	)
	require.NoError(t, err)
	require.Equal(t, int64(len("waiter-path")), written)
	acquires, releases := recorder.events()
	require.Len(t, acquires, 1)
	require.Equal(t, acquires, releases)
	require.Equal(t, 32768, acquires[0].backing)
}
