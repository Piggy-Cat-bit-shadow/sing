package socks

import (
	"net"
	"testing"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
)

// staticReadWaiter hands out one already-framed SOCKS5 UDP datagram. It lets the
// test exercise AssociatePacketReadWaiter without a real socket/syscall waiter.
type staticReadWaiter struct {
	frame []byte
}

func (w *staticReadWaiter) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (w *staticReadWaiter) WaitReadBuffer() (*buf.Buffer, error) {
	buffer := buf.NewSize(len(w.frame))
	if _, err := buffer.Write(w.frame); err != nil {
		buffer.Release()
		return nil, err
	}
	return buffer, nil
}

// lazyWaiterConn is an extended net.Conn whose read waiter is always available.
// LocalAddr is real because the SOCKS reply carries it.
type lazyWaiterConn struct {
	net.Conn
	frame       []byte
	localAddr   net.Addr
	writeCalls  int
	writeBuffer *buf.Buffer
}

func (c *lazyWaiterConn) ReadBuffer(buffer *buf.Buffer) error {
	_, err := buffer.Write(c.frame)
	return err
}

func (c *lazyWaiterConn) WriteBuffer(buffer *buf.Buffer) error {
	c.writeCalls++
	c.writeBuffer = buffer
	return nil
}

func (c *lazyWaiterConn) CreateReadWaiter() (N.ReadWaiter, bool) {
	return &staticReadWaiter{frame: c.frame}, true
}

func (c *lazyWaiterConn) LocalAddr() net.Addr { return c.localAddr }

func TestLazyAssociatePacketConnReadWaiterSendsHandshakeSuccessFirst(t *testing.T) {
	frame := []byte{0, 0, 0, 0x01, 192, 0, 2, 1, 0x1f, 0x90, 'x'}
	conn := &lazyWaiterConn{
		frame:     frame,
		localAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080},
	}
	underlying := &replyRecordingConn{}
	lazy := NewLazyAssociatePacketConn(conn, underlying)

	waiter, created := lazy.CreateReadWaiter()
	if !created {
		t.Fatal("CreateReadWaiter returned not-created for a conn that advertises a read waiter")
	}
	waiter.InitializeReadWaiter(N.ReadWaitOptions{})
	buffer, destination, err := waiter.WaitReadPacket()
	if err != nil {
		t.Fatalf("WaitReadPacket: %v", err)
	}
	if got := string(buffer.Bytes()); got != "x" {
		t.Fatalf("payload = %q, want x", got)
	}
	buffer.Release()
	if !destination.IsIPv4() || destination.Port != 8080 || destination.AddrString() != "192.0.2.1" {
		t.Fatalf("destination = %v, want 192.0.2.1:8080", destination)
	}

	// The read waiter is one of the lazy connection's read entry points, so it
	// must write the deferred SOCKS5 success reply before reading, exactly like
	// ReadFrom/ReadPacket and the batch waiter do.
	if got := underlying.writeCount(); got != 1 {
		t.Fatalf("SOCKS reply writes = %d, want 1 before the first read result is delivered", got)
	}
	if len(underlying.bytes) != 10 || underlying.bytes[0] != 5 || underlying.bytes[1] != 0 {
		t.Fatalf("reply bytes = %v, want a ten-byte SOCKS5 success reply", underlying.bytes)
	}
}
