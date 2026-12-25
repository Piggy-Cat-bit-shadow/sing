package bufio

import (
	"bytes"
	"io"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing/common/buf"
)

type copyBufferBenchmarkObserver struct {
	acquires  atomic.Uint64
	releases  atomic.Uint64
	requested atomic.Int64
	backing   atomic.Int64
}

func (o *copyBufferBenchmarkObserver) observer() *buf.BufferObserver {
	return &buf.BufferObserver{
		OnAcquire: func(requested, backing int) {
			o.acquires.Add(1)
			o.requested.Add(int64(requested))
			o.backing.Add(int64(backing))
		},
		OnRelease: func(requested, backing int) {
			o.releases.Add(1)
			o.requested.Add(-int64(requested))
			o.backing.Add(-int64(backing))
		},
	}
}

// BenchmarkCopyWithBufferObserver compares the nil-observer (default/off) copy path with an
// enabled observer doing realistic atomic scalar updates. It measures the copy engine only,
// not device CPU, RSS or a UI workload.
func BenchmarkCopyWithBufferObserver(b *testing.B) {
	payload := bytes.Repeat([]byte("b"), 32*1024)
	b.SetBytes(int64(len(payload)))
	b.Run("disabled_nil_observer", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := CopyWithIncreateBufferPermit(io.Discard, bytes.NewReader(payload), 0, DefaultBatchSize, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("enabled_atomic_observer", func(b *testing.B) {
		observer := &copyBufferBenchmarkObserver{}
		bufferObserver := observer.observer()
		b.ReportAllocs()
		for range b.N {
			if _, err := CopyWithIncreateBufferPermitObserved(io.Discard, bytes.NewReader(payload), 0, DefaultBatchSize, nil, bufferObserver); err != nil {
				b.Fatal(err)
			}
		}
		if observer.acquires.Load() == 0 || observer.acquires.Load() != observer.releases.Load() {
			b.Fatalf("observer did not balance: acquires=%d releases=%d", observer.acquires.Load(), observer.releases.Load())
		}
	})
}
