package socks

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type round21TrackingPacketConn struct {
	closed atomic.Bool
}

func (c *round21TrackingPacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	return 0, nil, errors.New("not implemented")
}

func (c *round21TrackingPacketConn) WriteTo([]byte, net.Addr) (int, error) {
	return 0, errors.New("not implemented")
}

func (c *round21TrackingPacketConn) Close() error {
	c.closed.Store(true)
	return nil
}

func (c *round21TrackingPacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 30000}
}

func (c *round21TrackingPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *round21TrackingPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *round21TrackingPacketConn) SetWriteDeadline(time.Time) error { return nil }

type round21PacketListener struct {
	conn    net.PacketConn
	network string
	address string
}

func (l *round21PacketListener) ListenPacket(listenConfig net.ListenConfig, ctx context.Context, network string, address string) (net.PacketConn, error) {
	l.network = network
	l.address = address
	return l.conn, nil
}

// round21UDPRequestConn feeds one no-auth SOCKS5 UDP ASSOCIATE exchange. The auth
// response write succeeds; the next write (the ASSOCIATE response) fails.
type round21UDPRequestConn struct {
	reader     *strings.Reader
	writeCount int
}

func (c *round21UDPRequestConn) Read(p []byte) (int, error) { return c.reader.Read(p) }
func (c *round21UDPRequestConn) Write(p []byte) (int, error) {
	c.writeCount++
	if c.writeCount >= 2 {
		return 0, errors.New("simulated UDP ASSOCIATE response write failure")
	}
	return len(p), nil
}
func (c *round21UDPRequestConn) Close() error { return nil }
func (c *round21UDPRequestConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}
}
func (c *round21UDPRequestConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50000}
}
func (c *round21UDPRequestConn) SetDeadline(time.Time) error      { return nil }
func (c *round21UDPRequestConn) SetReadDeadline(time.Time) error  { return nil }
func (c *round21UDPRequestConn) SetWriteDeadline(time.Time) error { return nil }

type round21UDPRecordingHandler struct {
	called atomic.Bool
}

func (h *round21UDPRecordingHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.called.Store(true)
}

func (h *round21UDPRecordingHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.called.Store(true)
}

// TestHandleConnectionExUDPAssociateClosesPacketConnOnResponseWriteError pins an
// error path resource leak: HandleConnectionEx allocates the UDP relay socket
// through PacketListener before writing the ASSOCIATE reply. If that write fails it
// returned without closing the UDP socket, because the associate connection which
// owns the close paths had not been constructed yet.
func TestHandleConnectionExUDPAssociateClosesPacketConnOnResponseWriteError(t *testing.T) {
	request := []byte{
		0x05, 0x01, 0x00, // greeting: no auth
		0x05, 0x03, 0x00, 0x01, 127, 0, 0, 1, 0, 0, // UDP ASSOCIATE to 127.0.0.1:0
	}
	packetConn := &round21TrackingPacketConn{}
	listener := &round21PacketListener{conn: packetConn}
	handler := &round21UDPRecordingHandler{}
	conn := &round21UDPRequestConn{reader: strings.NewReader(string(request))}
	err := HandleConnectionEx(context.Background(), conn, bufio.NewReader(conn), nil, handler, listener, 0, M.Socksaddr{}, nil)
	if err == nil {
		t.Fatal("HandleConnectionEx succeeded although the UDP ASSOCIATE response write failed")
	}
	if handler.called.Load() {
		t.Fatal("handler was called for an ASSOCIATE connection whose response failed")
	}
	if !packetConn.closed.Load() {
		t.Fatal("UDP relay socket was not closed after the UDP ASSOCIATE response write failed")
	}
}
