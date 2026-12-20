//go:build !windows

package bufio

import (
	"io"
	"syscall"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type round21BadControlRawConn struct{}

func (round21BadControlRawConn) Read(func(uintptr) bool) error  { return nil }
func (round21BadControlRawConn) Write(func(uintptr) bool) error { return nil }
func (round21BadControlRawConn) Control(callback func(uintptr)) error {
	callback(^uintptr(0))
	return nil
}

func TestRound21SyscallVectorisedPacketWriterReleasesOnControlError(t *testing.T) {
	allocator := installCountingAllocator(t)
	var rawConn syscall.RawConn = round21BadControlRawConn{}
	writer := &SyscallVectorisedPacketWriter{upstream: io.Discard, rawConn: rawConn}
	buffers := []*buf.Buffer{buf.NewSize(4), buf.NewSize(8)}
	err := writer.WriteVectorisedPacket(buffers, M.ParseSocksaddr("192.0.2.1:53"))
	if err == nil {
		t.Fatal("WriteVectorisedPacket succeeded with an invalid raw handle")
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("WriteVectorisedPacket leaked %d buffers after the control error", snapshot.liveBuffers)
	}
}
