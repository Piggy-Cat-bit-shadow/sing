package ntp_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/ntp"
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

// TestAuditR23NTPExchangeClosesDialConnWithError covers the same dial-helper
// ownership rule in NTP.Exchange: on dial error it returned nil without closing a
// non-nil conn supplied alongside the error.
func TestAuditR23NTPExchangeClosesDialConnWithError(t *testing.T) {
	conn := &r23TrackedConn{}
	injected := errors.New("injected NTP dial error")
	response, err := ntp.Exchange(context.Background(), &r23ErrorDialer{conn: conn, err: injected}, M.ParseSocksaddr("192.0.2.1:123"))
	if !errors.Is(err, injected) {
		t.Fatalf("Exchange error = %v, want injected error", err)
	}
	if response != nil {
		t.Fatalf("Exchange returned a response despite dial error: %v", response)
	}
	if !conn.closed.Load() {
		t.Fatal("NTP Exchange leaked the conn returned alongside the dial error")
	}
}
