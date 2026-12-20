package socks

import (
	"net"
	"testing"

	"github.com/sagernet/sing/protocol/socks/socks4"
)

// TestLazyConnSOCKS4RepliesAlwaysHaveEightBytes follows the SOCKS4 writer bug to
// the two public LazyConn entry points that construct replies without an IPv4
// Destination: HandshakeFailure (failure frame) and HandshakeSuccess on a
// connection whose local address is IPv6. Both are fixed-size eight-byte frames
// on the wire.
func TestLazyConnSOCKS4RepliesAlwaysHaveEightBytes(t *testing.T) {
	t.Run("failure", func(t *testing.T) {
		conn := &replyRecordingConn{}
		lazy := NewLazyConn(conn, socks4.Version)
		if err := lazy.HandshakeFailure(net.ErrClosed); err != nil {
			t.Fatalf("HandshakeFailure: %v", err)
		}
		if got := len(conn.bytes); got != 8 {
			t.Fatalf("failure reply length = %d, want 8 (bytes %v)", got, conn.bytes)
		}
	})
	t.Run("IPv6 local address", func(t *testing.T) {
		conn := &replyRecordingConn{localAddr: &net.TCPAddr{IP: net.ParseIP("2001:db8::1"), Port: 1080}}
		lazy := NewLazyConn(conn, socks4.Version)
		if err := lazy.HandshakeSuccess(); err != nil {
			t.Fatalf("HandshakeSuccess: %v", err)
		}
		if got := len(conn.bytes); got != 8 {
			t.Fatalf("IPv6 success reply length = %d, want 8 (bytes %v)", got, conn.bytes)
		}
	})
}
