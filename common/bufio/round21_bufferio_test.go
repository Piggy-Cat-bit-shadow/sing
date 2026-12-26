package bufio

import (
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func TestRound21ChunkReaderReturnsAFullBufferWithoutShortBufferError(t *testing.T) {
	reader := NewChunkReader(strings.NewReader("abcdefgh"), 8)
	first := buf.NewSize(4)
	if err := reader.ReadBuffer(first); err != nil {
		t.Fatalf("first ReadBuffer returned %v, want nil for a full destination", err)
	}
	if got := string(first.Bytes()); got != "abcd" {
		t.Fatalf("first ReadBuffer delivered %q, want %q", got, "abcd")
	}
	second := buf.NewSize(4)
	if err := reader.ReadBuffer(second); err != nil {
		t.Fatalf("second ReadBuffer returned %v, want nil", err)
	}
	if got := string(second.Bytes()); got != "efgh" {
		t.Fatalf("second ReadBuffer delivered %q, want %q", got, "efgh")
	}
	third := buf.NewSize(4)
	if err := reader.ReadBuffer(third); !errors.Is(err, io.EOF) {
		t.Fatalf("third ReadBuffer returned %v, want io.EOF", err)
	}
	first.Release()
	second.Release()
	third.Release()
}

type round21FailWriter struct {
	err error
}

func (w *round21FailWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestRound21BufferedWriterFallthroughReleasesOnFlushError(t *testing.T) {
	allocator := installCountingAllocator(t)
	buffer := buf.NewSize(16)
	writer := NewBufferedWriter(&round21FailWriter{err: io.ErrClosedPipe}, buffer)
	n, err := writer.Write([]byte("abc"))
	if err != nil || n != 3 {
		t.Fatalf("Write returned %d, %v; want 3, nil", n, err)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 1 {
		t.Fatalf("before Fallthrough live buffers = %d, want 1", snapshot.liveBuffers)
	}
	if err = writer.Fallthrough(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Fallthrough returned %v, want io.ErrClosedPipe", err)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("Fallthrough leaked %d buffers after its flush error", snapshot.liveBuffers)
	}
}

func TestRound21NetVectorisedWriterReleasesEmptyBuffers(t *testing.T) {
	allocator := installCountingAllocator(t)
	writer := &NetVectorisedWriterWrapper{upstream: io.Discard}
	buffers := []*buf.Buffer{buf.NewSize(4), buf.NewSize(8)}
	if err := writer.WriteVectorised(buffers); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("WriteVectorised returned %v, want os.ErrInvalid", err)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("empty vectorised write leaked %d buffers", snapshot.liveBuffers)
	}
}

type round21BoundBatchTarget struct {
	behavior *round21BatchBehavior
}

func (w *round21BoundBatchTarget) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	return w.behavior.write(buffers)
}

func TestRound21BoundConnectedBatchWriterRemapsDeliveredMask(t *testing.T) {
	allocator := installCountingAllocator(t)
	behavior := &round21BatchBehavior{
		detailedErr: N.ErrPacketTooBig,
		// The bound wrapper now forwards the empty datagram to the inner
		// writer as a real send (M-04). The inner writer reports one result
		// per original position, including the zero-length datagram.
		delivered: []bool{true, true, false},
	}
	destination := M.ParseSocksaddr("192.0.2.1:53")
	writer := &boundConnectedPacketBatchWriter{
		writer:      &round21BoundBatchTarget{behavior: behavior},
		destination: func() M.Socksaddr { return destination },
	}
	empty := buf.NewSize(8)
	first := buf.NewSize(8)
	_, _ = first.WriteString("first")
	second := buf.NewSize(8)
	_, _ = second.WriteString("second")
	buffers := []*buf.Buffer{empty, first, second}
	err := writer.WriteConnectedPacketBatch(buffers)
	if !errors.Is(err, N.ErrPacketTooBig) {
		t.Fatalf("WriteConnectedPacketBatch returned %v, want ErrPacketTooBig", err)
	}
	delivered, ok := packetBatchDelivered(err, len(buffers))
	if !ok {
		t.Fatal("bound writer dropped the detailed delivered mask")
	}
	want := []bool{true, true, false}
	for index := range want {
		if delivered[index] != want[index] {
			t.Fatalf("delivered mask = %v, want %v", delivered, want)
		}
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("bound connected batch writer leaked %d buffers", snapshot.liveBuffers)
	}
	if len(behavior.payloads) != 3 || len(behavior.payloads[0]) != 0 || string(behavior.payloads[1]) != "first" || string(behavior.payloads[2]) != "second" {
		t.Fatalf("inner writer payloads = %q, want empty/first/second in original order", behavior.payloads)
	}
}

// round21CounterBatchWriterTarget returns a detailed partial success. The
// counter wrapper must bill only the packets the inner writer reported as
// delivered.
type round21CounterBatchWriterTarget struct {
	behavior *round21BatchBehavior
}

func (w *round21CounterBatchWriterTarget) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	return w.behavior.write(buffers)
}

var _ N.PacketBatchWriter = (*round21CounterBatchWriterTarget)(nil)

func TestRound21CounterBatchWriterBillsOnlyDeliveredPackets(t *testing.T) {
	allocator := installCountingAllocator(t)
	behavior := &round21BatchBehavior{
		detailedErr: N.ErrPacketTooBig,
		delivered:   []bool{true, false, true},
	}
	buffers := []*buf.Buffer{buf.NewSize(4), buf.NewSize(4), buf.NewSize(4)}
	_, _ = buffers[0].WriteString("aa")
	_, _ = buffers[1].WriteString("bbb")
	_, _ = buffers[2].WriteString("cccc")
	var counted int64
	wrapper := &counterPacketBatchWriter{
		writer:      &round21CounterBatchWriterTarget{behavior: behavior},
		writeCounts: []N.CountFunc{func(value int64) { counted += value }},
	}
	destinations := make([]M.Socksaddr, len(buffers))
	err := wrapper.WritePacketBatch(buffers, destinations)
	if !errors.Is(err, N.ErrPacketTooBig) {
		t.Fatalf("WritePacketBatch returned %v, want ErrPacketTooBig", err)
	}
	if counted != 6 {
		t.Fatalf("counter billed %d bytes, want 6 (aa + cccc; bbb was not delivered)", counted)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("counter batch path leaked %d buffers", snapshot.liveBuffers)
	}
}
