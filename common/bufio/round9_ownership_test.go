package bufio

import (
	"errors"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var errRound9Write = errors.New("round9 write failed")

// errorOnlyPacketWriter is a PacketWriter that advertises headroom (so the
// adapters must allocate a framing buffer) and returns an error without releasing
// the buffer it was handed. It models the existing single-packet convention:
// the caller still owns a buffer when WritePacket returns an error.
type errorOnlyPacketWriter struct {
	written int
}

func (w *errorOnlyPacketWriter) WritePacket(*buf.Buffer, M.Socksaddr) error {
	w.written++
	return errRound9Write
}

func (w *errorOnlyPacketWriter) FrontHeadroom() int { return 16 }

// TestFallbackPacketWriterReleasesFramingBufferOnError pins the adapter's own
// buffer settlement. WriteTo allocates a framing buffer (because the writer
// advertises headroom); when WritePacket fails without releasing it, the adapter
// used to drop its last pointer and leak the pooled array.
func TestFallbackPacketWriterReleasesFramingBufferOnError(t *testing.T) {
	allocator := installCountingAllocator(t)
	writer := &errorOnlyPacketWriter{}
	fallback := NewNetPacketWriter(writer)
	_, err := fallback.WriteTo([]byte("payload"), M.ParseSocksaddr("192.0.2.1:53"))
	if !errors.Is(err, errRound9Write) {
		t.Fatalf("WriteTo error = %v, want %v", err, errRound9Write)
	}
	if writer.written != 1 {
		t.Fatalf("WritePacket calls = %d, want 1", writer.written)
	}
	live := allocator.snapshot()
	if live.liveBuffers != 0 || live.liveBytes != 0 {
		t.Fatalf("WriteTo leaked %d framing buffers (%d bytes) after its WritePacket error",
			live.liveBuffers, live.liveBytes)
	}
}

// TestWritePacketBufferReleasesReplacementOnError is the same settlement bug in
// the public WritePacketBuffer helper used by SOCKS UDP associate WriteTo: when it
// grows a caller's buffer to add headroom and the writer then fails without
// consuming the replacement, the helper dropped the only reference to the new
// pooled buffer.
func TestWritePacketBufferReleasesReplacementOnError(t *testing.T) {
	allocator := installCountingAllocator(t)
	writer := &errorOnlyPacketWriter{}
	_, err := WritePacketBuffer(writer, buf.As([]byte("payload")), M.ParseSocksaddr("192.0.2.1:53"))
	if !errors.Is(err, errRound9Write) {
		t.Fatalf("WritePacketBuffer error = %v, want %v", err, errRound9Write)
	}
	if writer.written != 1 {
		t.Fatalf("WritePacket calls = %d, want 1", writer.written)
	}
	live := allocator.snapshot()
	if live.liveBuffers != 0 || live.liveBytes != 0 {
		t.Fatalf("WritePacketBuffer leaked %d replacement buffers (%d bytes) after its error",
			live.liveBuffers, live.liveBytes)
	}
}

// TestWriteBufferReleasesReplacementOnError pins the stream helper's identical
// replacement-buffer path.
type errorOnlyExtendedWriter struct{}

func (w *errorOnlyExtendedWriter) Write([]byte) (int, error) { return 0, errRound9Write }
func (w *errorOnlyExtendedWriter) WriteBuffer(*buf.Buffer) error {
	return errRound9Write
}
func (w *errorOnlyExtendedWriter) FrontHeadroom() int { return 16 }

var _ N.ExtendedWriter = (*errorOnlyExtendedWriter)(nil)

func TestWriteBufferReleasesReplacementOnError(t *testing.T) {
	allocator := installCountingAllocator(t)
	writer := &errorOnlyExtendedWriter{}
	if _, err := WriteBuffer(writer, buf.As([]byte("payload"))); !errors.Is(err, errRound9Write) {
		t.Fatalf("WriteBuffer error = %v, want %v", err, errRound9Write)
	}
	live := allocator.snapshot()
	if live.liveBuffers != 0 || live.liveBytes != 0 {
		t.Fatalf("WriteBuffer leaked %d replacement buffers (%d bytes) after its error",
			live.liveBuffers, live.liveBytes)
	}
}
