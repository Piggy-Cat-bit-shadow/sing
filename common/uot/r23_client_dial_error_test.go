package uot

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type r23TrackedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *r23TrackedConn) Close() error {
	c.closed.Store(true)
	return nil
}

type r23ErrorDialer struct {
	conn net.Conn
	err  error
}

func (d *r23ErrorDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return d.conn, d.err
}

func (d *r23ErrorDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("ListenPacket is not expected in this test")
}

// TestAuditR23UOTClientClosesDialConnWithError covers the remaining dial helper
// ownership paths: the UDP DialContext branch and ListenPacket both returned nil
// error without closing a non-nil conn returned alongside the dial error.
func TestAuditR23UOTClientClosesDialConnWithError(t *testing.T) {
	injected := errors.New("injected UoT dial error")
	client := &Client{Dialer: nil, Version: Version}

	dialConn := &r23TrackedConn{}
	client.Dialer = &r23ErrorDialer{conn: dialConn, err: injected}
	got, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("192.0.2.1:53"))
	if !errors.Is(err, injected) {
		t.Fatalf("DialContext error = %v, want injected error", err)
	}
	if got != nil {
		t.Fatalf("DialContext returned non-nil conn alongside error: %T", got)
	}
	if !dialConn.closed.Load() {
		t.Fatal("UoT DialContext leaked the conn returned alongside the dial error")
	}

	listenConn := &r23TrackedConn{}
	client.Dialer = &r23ErrorDialer{conn: listenConn, err: injected}
	packetConn, err := client.ListenPacket(context.Background(), M.ParseSocksaddr("192.0.2.1:53"))
	if !errors.Is(err, injected) {
		t.Fatalf("ListenPacket error = %v, want injected error", err)
	}
	if packetConn != nil {
		t.Fatalf("ListenPacket returned non-nil conn alongside error: %T", packetConn)
	}
	if !listenConn.closed.Load() {
		t.Fatal("UoT ListenPacket leaked the conn returned alongside the dial error")
	}
}
