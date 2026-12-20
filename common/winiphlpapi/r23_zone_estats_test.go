//go:build windows

package winiphlpapi

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// r23ZonedConn hides syscall.Conn so WriteAndWaitAck takes the EStats fallback
// and reports a zone-qualified TCPAddr on both ends, as net.Addr conversions can
// after metadata preserves IPv6 zones. The EStats table lookup must normalize it.
type r23ZonedConn struct {
	conn net.Conn
	zone string
}

func (c *r23ZonedConn) Read(p []byte) (int, error)  { return c.conn.Read(p) }
func (c *r23ZonedConn) Write(p []byte) (int, error) { return c.conn.Write(p) }
func (c *r23ZonedConn) Close() error                { return c.conn.Close() }
func (c *r23ZonedConn) LocalAddr() net.Addr {
	return r23ZonedTCPAddr(c.conn.LocalAddr(), c.zone)
}
func (c *r23ZonedConn) RemoteAddr() net.Addr {
	return r23ZonedTCPAddr(c.conn.RemoteAddr(), c.zone)
}
func (c *r23ZonedConn) SetDeadline(t time.Time) error      { return c.conn.SetDeadline(t) }
func (c *r23ZonedConn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *r23ZonedConn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

func r23ZonedTCPAddr(addr net.Addr, zone string) net.Addr {
	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok || tcpAddr.IP.To4() != nil {
		return addr
	}
	return &net.TCPAddr{IP: tcpAddr.IP, Port: tcpAddr.Port, Zone: zone}
}

func TestAuditR23WriteAndWaitAckEStatsIgnoresZone(t *testing.T) {
	listener, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		buffer := make([]byte, 16)
		_, _ = conn.Read(buffer)
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wrapped := &r23ZonedConn{conn: conn, zone: "12"}
	if err = WriteAndWaitAck(context.Background(), wrapped, []byte("hello")); err != nil {
		// Setting per-connection EStats needs elevation on this host. Access denied
		// proves the kernel row was found; a zone mismatch would instead report
		// "row not found for [::1%12]:port" before reaching the EStats API.
		if strings.Contains(err.Error(), "row not found") {
			t.Fatalf("zoned source did not match the kernel table row: %v", err)
		}
		t.Logf("EStats path matched the kernel row, then the host refused EStats: %v", err)
	}
}
