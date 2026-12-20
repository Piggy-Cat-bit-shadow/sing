package socks

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/auth"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// round21StreamServerConn lets a test feed a complete SOCKS request stream and
// capture the server's writes without a real socket.
type round21StreamServerConn struct {
	reader io.Reader
	output bytes.Buffer
}

func (c *round21StreamServerConn) Read(p []byte) (int, error)  { return c.reader.Read(p) }
func (c *round21StreamServerConn) Write(p []byte) (int, error) { return c.output.Write(p) }
func (c *round21StreamServerConn) Close() error                { return nil }
func (c *round21StreamServerConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}
}
func (c *round21StreamServerConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50000}
}
func (c *round21StreamServerConn) SetDeadline(time.Time) error      { return nil }
func (c *round21StreamServerConn) SetReadDeadline(time.Time) error  { return nil }
func (c *round21StreamServerConn) SetWriteDeadline(time.Time) error { return nil }

type round21SocksHandler struct {
	mu          sync.Mutex
	tcpCalled   bool
	tcpConn     net.Conn
	destination M.Socksaddr
}

func (h *round21SocksHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.mu.Lock()
	h.tcpCalled = true
	h.tcpConn = conn
	h.destination = destination
	h.mu.Unlock()
}

func (h *round21SocksHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.mu.Lock()
	h.tcpCalled = true
	h.destination = destination
	h.mu.Unlock()
}

func (h *round21SocksHandler) state() (bool, M.Socksaddr) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tcpCalled, h.destination
}

func TestHandleConnectionExSOCKS5ConnectPaths(t *testing.T) {
	connectRequest := []byte{0x05, 0x01, 0x00, 0x01, 192, 0, 2, 10, 0x01, 0xbb}
	t.Run("no authentication", func(t *testing.T) {
		request := append([]byte{0x05, 0x01, 0x00}, connectRequest...)
		conn := &round21StreamServerConn{reader: bytes.NewReader(request)}
		handler := &round21SocksHandler{}
		err := HandleConnectionEx(context.Background(), conn, bufio.NewReader(conn), nil, handler, nil, 0, M.Socksaddr{}, nil)
		if err != nil {
			t.Fatalf("HandleConnectionEx: %v", err)
		}
		called, destination := handler.state()
		if !called || destination.String() != "192.0.2.10:443" {
			t.Fatalf("handler called=%v destination=%v", called, destination)
		}
		if got := conn.output.Bytes(); len(got) != 2 || got[0] != 5 || got[1] != 0 {
			t.Fatalf("method selection = %v, want [5 0]", got)
		}
	})
	t.Run("username and password authentication", func(t *testing.T) {
		request := []byte{0x05, 0x01, 0x02}
		request = append(request, 0x01, 4, 'u', 's', 'e', 'r', 4, 'p', 'a', 's', 's')
		request = append(request, connectRequest...)
		conn := &round21StreamServerConn{reader: bytes.NewReader(request)}
		handler := &round21SocksHandler{}
		authenticator := auth.NewAuthenticator([]auth.User{{Username: "user", Password: "pass"}})
		err := HandleConnectionEx(context.Background(), conn, bufio.NewReader(conn), authenticator, handler, nil, 0, M.Socksaddr{}, nil)
		if err != nil {
			t.Fatalf("HandleConnectionEx: %v", err)
		}
		called, destination := handler.state()
		if !called || destination.String() != "192.0.2.10:443" {
			t.Fatalf("handler called=%v destination=%v", called, destination)
		}
		if got := conn.output.Bytes(); len(got) != 4 || got[0] != 5 || got[1] != 2 || got[2] != 1 || got[3] != 0 {
			t.Fatalf("method+auth reply = %v, want [5 2 1 0]", got)
		}
	})
	t.Run("rejected password", func(t *testing.T) {
		request := []byte{0x05, 0x01, 0x02}
		request = append(request, 0x01, 4, 'u', 's', 'e', 'r', 5, 'w', 'r', 'o', 'n', 'g')
		conn := &round21StreamServerConn{reader: bytes.NewReader(request)}
		handler := &round21SocksHandler{}
		authenticator := auth.NewAuthenticator([]auth.User{{Username: "user", Password: "pass"}})
		err := HandleConnectionEx(context.Background(), conn, bufio.NewReader(conn), authenticator, handler, nil, 0, M.Socksaddr{}, nil)
		if err == nil || !strings.Contains(err.Error(), "authentication failed") {
			t.Fatalf("HandleConnectionEx error = %v, want authentication failed", err)
		}
		if called, _ := handler.state(); called {
			t.Fatal("handler was called after a rejected password")
		}
		if got := conn.output.Bytes(); len(got) != 4 || got[0] != 5 || got[1] != 2 || got[2] != 1 || got[3] != 1 {
			t.Fatalf("method+auth reply = %v, want [5 2 1 1]", got)
		}
	})
}

func TestHandleConnectionExSOCKS4Connect(t *testing.T) {
	request := []byte{0x04, 0x01, 0x01, 0xbb, 192, 0, 2, 10, 0x00}
	conn := &round21StreamServerConn{reader: bytes.NewReader(request)}
	handler := &round21SocksHandler{}
	if err := HandleConnectionEx(context.Background(), conn, bufio.NewReader(conn), nil, handler, nil, 0, M.Socksaddr{}, nil); err != nil {
		t.Fatalf("HandleConnectionEx: %v", err)
	}
	called, destination := handler.state()
	if !called || destination.String() != "192.0.2.10:443" {
		t.Fatalf("handler called=%v destination=%v", called, destination)
	}
}
