package buf

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type bufferObserverEvent struct {
	requested int
	backing   int
}

type bufferObserverRecorder struct {
	access   sync.Mutex
	acquires []bufferObserverEvent
	releases []bufferObserverEvent
}

func (r *bufferObserverRecorder) observer() *BufferObserver {
	return &BufferObserver{
		OnAcquire: func(requested, backing int) {
			r.access.Lock()
			r.acquires = append(r.acquires, bufferObserverEvent{requested: requested, backing: backing})
			r.access.Unlock()
		},
		OnRelease: func(requested, backing int) {
			r.access.Lock()
			r.releases = append(r.releases, bufferObserverEvent{requested: requested, backing: backing})
			r.access.Unlock()
		},
	}
}

func (r *bufferObserverRecorder) snapshot() ([]bufferObserverEvent, []bufferObserverEvent) {
	r.access.Lock()
	defer r.access.Unlock()
	return append([]bufferObserverEvent(nil), r.acquires...), append([]bufferObserverEvent(nil), r.releases...)
}

// TestObservedBufferReportsRequestedAndRealBackingCapacity is the 40000 -> 65536 pin:
// Cap/RawCap remain the logical getters, while the observer sees the real cap(data) of the
// pool bucket. The callback also proves Release is only delivered on the final successful claim.
func TestObservedBufferReportsRequestedAndRealBackingCapacity(t *testing.T) {
	recorder := &bufferObserverRecorder{}
	buffer := NewSizeWithObserver(40000, recorder.observer())
	require.Equal(t, 40000, buffer.Cap(), "Cap is the logical capacity field")
	require.Equal(t, 40000, buffer.RawCap(), "RawCap is len(data), not cap(data)")

	acquires, releases := recorder.snapshot()
	require.Equal(t, []bufferObserverEvent{{requested: 40000, backing: 65536}}, acquires)
	require.Empty(t, releases)

	buffer.Release()
	acquires, releases = recorder.snapshot()
	require.Equal(t, []bufferObserverEvent{{requested: 40000, backing: 65536}}, releases)
	require.Len(t, acquires, 1)
	require.Zero(t, buffer.RawCap())

	buffer.Release()
	buffer.Release()
	acquires, releases = recorder.snapshot()
	require.Len(t, acquires, 1)
	require.Len(t, releases, 1, "a duplicate or losing Release must not call back or go negative")
}

// TestObservedUnpooledBufferStillReportsReturn checks the make() fallback (size outside the
// pooled range). It must not be Put into the allocator but is still observed and finalized once.
func TestObservedUnpooledBufferStillReportsReturn(t *testing.T) {
	recorder := &bufferObserverRecorder{}
	size := MaxPooledBufferSize + 1
	buffer := NewSizeWithObserver(size, recorder.observer())
	require.Equal(t, size, buffer.RawCap())
	acquires, releases := recorder.snapshot()
	require.Equal(t, []bufferObserverEvent{{requested: size, backing: size}}, acquires)
	require.Empty(t, releases)

	buffer.Release()
	require.Equal(t, []bufferObserverEvent{{requested: size, backing: size}}, func() []bufferObserverEvent {
		_, currentReleases := recorder.snapshot()
		return currentReleases
	}())
	buffer.Release()
	_, currentReleases := recorder.snapshot()
	require.Len(t, currentReleases, 1)
}

// TestObservedBufferSharedViewsDoNotDoubleCount proves the observer belongs to the backing
// buffer, not to a view: a zero-copy As view has no observer, and refcounted Releases only
// call back when the original buffer's final claim succeeds.
func TestObservedBufferSharedViewsDoNotDoubleCount(t *testing.T) {
	recorder := &bufferObserverRecorder{}
	buffer := NewSizeWithObserver(1024, recorder.observer())
	view := As(buffer.data)
	view.Release()
	require.Len(t, view.data, 1024, "the unmanaged view is not a new allocation")

	buffer.IncRef()
	buffer.Release()
	_, releases := recorder.snapshot()
	require.Empty(t, releases, "a Release with an outstanding reference is not final")
	buffer.DecRef()
	buffer.Release()
	acquires, releases := recorder.snapshot()
	require.Equal(t, []bufferObserverEvent{{requested: 1024, backing: 1024}}, acquires)
	require.Equal(t, acquires, releases)
	buffer.Release()
	_, releases = recorder.snapshot()
	require.Len(t, releases, 1)
}
