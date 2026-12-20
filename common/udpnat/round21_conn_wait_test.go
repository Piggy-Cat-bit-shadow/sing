package udpnat

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/pipe"
)

type round21CountingAllocator struct {
	inner buf.Allocator
	live  atomic.Int64
}

func (a *round21CountingAllocator) Get(size int) []byte {
	data := a.inner.Get(size)
	if data != nil {
		a.live.Add(1)
	}
	return data
}

func (a *round21CountingAllocator) Put(data []byte) error {
	err := a.inner.Put(data)
	if err == nil && data != nil {
		a.live.Add(-1)
	}
	return err
}

func round21InstallCountingAllocator(t *testing.T) *round21CountingAllocator {
	t.Helper()
	allocator := &round21CountingAllocator{inner: buf.DefaultAllocator}
	buf.DefaultAllocator = allocator
	t.Cleanup(func() { buf.DefaultAllocator = allocator.inner })
	return allocator
}

func TestRound21WaitReadPacketShortBufferReleasesDequeuedPacket(t *testing.T) {
	allocator := round21InstallCountingAllocator(t)
	first := buf.NewSize(buf.UDPBufferSize)
	if _, err := first.WriteString(strings.Repeat("a", buf.UDPBufferSize)); err != nil {
		t.Fatalf("fill first packet: %v", err)
	}
	second := buf.NewSize(8)
	if _, err := second.WriteString("next"); err != nil {
		t.Fatalf("fill second packet: %v", err)
	}
	firstDestination := M.ParseSocksaddr("192.0.2.1:53")
	secondDestination := M.ParseSocksaddr("192.0.2.2:5353")
	c := &conn{
		ctx:          context.Background(),
		data:         make(chan packet, 2),
		readDeadline: pipe.MakeDeadline(),
	}
	c.data <- packet{data: first, destination: firstDestination}
	c.data <- packet{data: second, destination: secondDestination}
	t.Cleanup(func() {
		for {
			select {
			case queued := <-c.data:
				queued.data.Release()
			default:
				first.Release()
				second.Release()
				return
			}
		}
	})
	c.InitializeReadWaiter(N.ReadWaitOptions{FrontHeadroom: 1})

	buffer, _, err := c.WaitReadPacket()
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("WaitReadPacket error = %v, want io.ErrShortBuffer", err)
	}
	if first.Len() != 0 || first.Cap() != 0 {
		t.Fatalf("dequeued packet was not released: Len=%d Cap=%d", first.Len(), first.Cap())
	}
	if buffer != nil {
		t.Fatalf("WaitReadPacket returned a non-nil buffer (%d bytes) with an error", buffer.Len())
	}
	if got := len(c.data); got != 1 {
		t.Fatalf("queue length after short-buffer error = %d, want 1 (the next packet must stay live)", got)
	}
	if second.Len() != len("next") || second.Cap() == 0 {
		t.Fatalf("remaining queued packet was disturbed: Len=%d Cap=%d", second.Len(), second.Cap())
	}
	if live := allocator.live.Load(); live != 1 {
		t.Fatalf("after short-buffer error live pooled buffers = %d, want 1 (only the untouched second queued packet remains)", live)
	}

	buffer, destination, err := c.WaitReadPacket()
	if err != nil {
		t.Fatalf("second WaitReadPacket returned %v", err)
	}
	if destination != secondDestination {
		t.Fatalf("second destination = %v, want %v", destination, secondDestination)
	}
	if buffer == nil || string(buffer.Bytes()) != "next" {
		t.Fatalf("second packet = %v, want %q", buffer, "next")
	}
	buffer.Release()
	if got := len(c.data); got != 0 {
		t.Fatalf("queue length after reading both packets = %d, want 0", got)
	}
	if live := allocator.live.Load(); live != 0 {
		t.Fatalf("after draining the queue %d pooled buffers are still live", live)
	}
}
