package socks

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// stalledSOCKS5Server accepts a TCP connection, READS the client greeting and then
// stays silent: it never sends the method-choice byte. This is the shape that used
// to pin the preconnect refill loop (and the socket) forever, because after
// DialContext returns the pool called ClientNegotiate5 with no context, no deadline
// and no watcher that closes the socket. Setting respond switches later connections
// to a small no-auth CONNECT server so a caller can prove the same Client still
// works after Close.
type stalledSOCKS5Server struct {
	listener net.Listener
	addr     M.Socksaddr

	accepted    atomic.Int64
	closedConns atomic.Int64
	respond     atomic.Bool

	mu    sync.Mutex
	conns []net.Conn
	wg    sync.WaitGroup
}

func newStalledSOCKS5Server(t *testing.T) *stalledSOCKS5Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &stalledSOCKS5Server{
		listener: listener,
		addr: M.ParseSocksaddrHostPort("127.0.0.1",
			uint16(listener.Addr().(*net.TCPAddr).Port)).Unwrap(),
	}
	server.wg.Add(1)
	go func() {
		defer server.wg.Done()
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			server.accepted.Add(1)
			server.mu.Lock()
			server.conns = append(server.conns, conn)
			server.mu.Unlock()
			server.wg.Add(1)
			go func() {
				defer server.wg.Done()
				defer conn.Close()
				defer server.closedConns.Add(1)
				server.serve(conn)
			}()
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		server.mu.Lock()
		for _, conn := range server.conns {
			conn.Close()
		}
		server.mu.Unlock()
		server.wg.Wait()
	})
	return server
}

func (s *stalledSOCKS5Server) serve(conn net.Conn) {
	reader := bufio.NewReader(conn)
	header := make([]byte, 2)
	if _, err := io.ReadFull(reader, header); err != nil {
		return
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(reader, methods); err != nil {
		return
	}
	if !s.respond.Load() {
		// Never answer the greeting; only return when the peer closes the socket.
		_, _ = io.Copy(io.Discard, reader)
		return
	}
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		return
	}
	request := make([]byte, 4)
	if _, err := io.ReadFull(reader, request); err != nil {
		return
	}
	var addressLength int
	switch request[3] {
	case 0x01:
		addressLength = 4
	case 0x04:
		addressLength = 16
	case 0x03:
		length := make([]byte, 1)
		if _, err := io.ReadFull(reader, length); err != nil {
			return
		}
		addressLength = int(length[0])
	default:
		return
	}
	if _, err := io.ReadFull(reader, make([]byte, addressLength+2)); err != nil {
		return
	}
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	_, _ = io.Copy(conn, reader)
}

func (s *stalledSOCKS5Server) address() M.Socksaddr { return s.addr }

// TestPreconnectCloseCancelsStalledAuthenticationSocket pins the socket half of the
// bug: Close already returned in bounded time because dialForLoop abandons the
// worker, but a worker stuck after DialContext in ClientNegotiate5 kept the accepted
// socket open forever. Close must cancel the per-dial context, the cancellation
// must close the connection, and the pool must remain usable for the cold path.
func TestPreconnectCloseCancelsStalledAuthenticationSocket(t *testing.T) {
	server := newStalledSOCKS5Server(t)
	client := NewClient(directDialer{}, server.address(), Version5, "", "")
	if err := client.EnablePreconnect(PreconnectOptions{
		MinIdle: 1, MaxIdle: 1, IdleTimeout: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	client.preconnect.start()
	waitFor(t, "one connection stuck in authentication", func() bool {
		return server.accepted.Load() == 1
	})

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked while authentication was stalled")
	}

	// The server never closes its side on its own: observing EOF is therefore
	// evidence that the client closed the socket stuck in authentication.
	waitFor(t, "the client to close the socket stuck in authentication", func() bool {
		return server.closedConns.Load() >= 1
	})
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// A closed pool still serves via the cold path; prove the same Client can
	// reconnect once the proxy behaves normally again.
	server.respond.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := client.DialContext(ctx, N.NetworkTCP,
		M.ParseSocksaddrHostPort("192.0.2.10", 443))
	if err != nil {
		t.Fatalf("cold DialContext after Close: %v", err)
	}
	_ = conn.Close()
}

// TestPreconnectAuthenticationTimeoutRetries pins the timeout half: Client's
// handshake timeout must also bound the greeting/authentication a pool dial performs
// after DialContext returned. Without it the single refill loop sat in one silent
// authentication forever and never retried.
func TestPreconnectAuthenticationTimeoutRetries(t *testing.T) {
	server := newStalledSOCKS5Server(t)
	client := NewClient(directDialer{}, server.address(), Version5, "", "")
	client.SetHandshakeTimeout(80 * time.Millisecond)
	if err := client.EnablePreconnect(PreconnectOptions{
		MinIdle: 1, MaxIdle: 1, IdleTimeout: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	client.preconnect.start()
	waitFor(t, "the first connection to stall in authentication", func() bool {
		return server.accepted.Load() >= 1
	})
	waitFor(t, "the handshake timeout to release the worker and retry the refill", func() bool {
		return server.accepted.Load() >= 2
	})
}
