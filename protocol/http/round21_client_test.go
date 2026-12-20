package http

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// round21Dialer is an ordinary net.Dialer with the N.Dialer shape. It is only used
// to reach the local test proxy.
type round21Dialer struct{}

func (round21Dialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, network, destination.String())
}

func (round21Dialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, E.New("not implemented")
}

var _ N.Dialer = round21Dialer{}

func round21Listen(t *testing.T, serve func(net.Conn)) M.Socksaddr {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				serve(conn)
			}()
		}
	}()
	return M.ParseSocksaddrHostPort("127.0.0.1", uint16(listener.Addr().(*net.TCPAddr).Port)).Unwrap()
}

func TestHTTPClientConnectRequestAndBufferedBytes(t *testing.T) {
	requests := make(chan *http.Request, 1)
	server := round21Listen(t, func(conn net.Conn) {
		reader := bufio.NewReader(conn)
		request, err := http.ReadRequest(reader)
		if err != nil {
			requests <- nil
			return
		}
		requests <- request
		_, _ = conn.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\nearly"))
		_, _ = io.Copy(io.Discard, reader)
	})
	client := NewClient(Options{
		Dialer:   round21Dialer{},
		Server:   server,
		Username: "user",
		Password: "pass",
		Headers:  http.Header{"X-Test": {"one", "two"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer conn.Close()
	request := <-requests
	if request == nil {
		t.Fatal("server did not receive a request")
	}
	if request.Method != http.MethodConnect || request.RequestURI != "example.test:443" {
		t.Fatalf("request line = %s %s, want CONNECT example.test:443", request.Method, request.RequestURI)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if got := request.Header.Get("Proxy-Authorization"); got != wantAuth {
		t.Fatalf("Proxy-Authorization = %q, want %q", got, wantAuth)
	}
	if got := request.Header.Values("X-Test"); len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("X-Test = %v, want [one two]", got)
	}
	buffered := make([]byte, 5)
	if _, err = io.ReadFull(conn, buffered); err != nil {
		t.Fatalf("read bytes buffered after the proxy response: %v", err)
	}
	if string(buffered) != "early" {
		t.Fatalf("buffered tunnel bytes = %q, want early", buffered)
	}
}

func TestHTTPClientStatusErrorsAndConnClose(t *testing.T) {
	for _, testCase := range []struct {
		code       int
		wantInText string
	}{
		{code: http.StatusProxyAuthRequired, wantInText: "authentication required"},
		{code: http.StatusMethodNotAllowed, wantInText: "method not allowed"},
		{code: http.StatusBadGateway, wantInText: "unexpected status"},
	} {
		t.Run(http.StatusText(testCase.code), func(t *testing.T) {
			closed := make(chan bool, 1)
			server := round21Listen(t, func(conn net.Conn) {
				reader := bufio.NewReader(conn)
				_, err := http.ReadRequest(reader)
				if err != nil {
					closed <- false
					return
				}
				_, _ = conn.Write([]byte("HTTP/1.1 " + strconv.Itoa(testCase.code) + " " + http.StatusText(testCase.code) + "\r\nContent-Length: 0\r\n\r\n"))
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				_, readErr := reader.ReadByte()
				closed <- readErr != nil
			})
			client := NewClient(Options{Dialer: round21Dialer{}, Server: server})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
			if err == nil {
				conn.Close()
				t.Fatal("non-200 response returned a connection")
			}
			if !strings.Contains(err.Error(), testCase.wantInText) {
				t.Fatalf("error = %q, want it to contain %q", err, testCase.wantInText)
			}
			select {
			case got := <-closed:
				if !got {
					t.Fatal("server did not observe the rejected connection being closed")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("server did not observe the rejected connection being closed")
			}
		})
	}
}

func TestHTTPClientContextCancelAndHandshakeTimeout(t *testing.T) {
	t.Run("context cancel", func(t *testing.T) {
		gotRequest := make(chan struct{})
		observedClose := make(chan struct{})
		server := round21Listen(t, func(conn net.Conn) {
			reader := bufio.NewReader(conn)
			if _, err := http.ReadRequest(reader); err != nil {
				return
			}
			close(gotRequest)
			_, _ = io.Copy(io.Discard, reader)
			close(observedClose)
		})
		client := NewClient(Options{Dialer: round21Dialer{}, Server: server})
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
			result <- err
		}()
		select {
		case <-gotRequest:
		case <-time.After(3 * time.Second):
			t.Fatal("proxy did not receive the CONNECT request")
		}
		cancel()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("DialContext error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DialContext did not return after its context was cancelled")
		}
		select {
		case <-observedClose:
		case <-time.After(2 * time.Second):
			t.Fatal("proxy did not observe the cancelled connection being closed")
		}
	})
	t.Run("handshake timeout", func(t *testing.T) {
		observedClose := make(chan struct{})
		server := round21Listen(t, func(conn net.Conn) {
			reader := bufio.NewReader(conn)
			if _, err := http.ReadRequest(reader); err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, reader)
			close(observedClose)
		})
		client := NewClient(Options{Dialer: round21Dialer{}, Server: server, HandshakeTimeout: 80 * time.Millisecond})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		started := time.Now()
		_, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DialContext error = %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(started); elapsed < 40*time.Millisecond || elapsed > 2*time.Second {
			t.Fatalf("handshake timeout fired after %v, want roughly 80ms", elapsed)
		}
		select {
		case <-observedClose:
		case <-time.After(2 * time.Second):
			t.Fatal("proxy did not observe the timed-out connection being closed")
		}
	})
}

func TestHTTPClientHostOverrideAndPathConflict(t *testing.T) {
	t.Run("Host override", func(t *testing.T) {
		requests := make(chan string, 1)
		server := round21Listen(t, func(conn net.Conn) {
			reader := bufio.NewReader(conn)
			var raw strings.Builder
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					requests <- ""
					return
				}
				raw.WriteString(line)
				if line == "\r\n" {
					break
				}
			}
			requests <- raw.String()
			_, _ = conn.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
		})
		client := NewClient(Options{
			Dialer: round21Dialer{}, Server: server,
			Headers: http.Header{"Host": {"override.test"}},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
		if err != nil {
			t.Fatalf("DialContext: %v", err)
		}
		defer conn.Close()
		request := <-requests
		if request == "" {
			t.Fatal("server did not receive a request")
		}
		if !strings.HasPrefix(request, "CONNECT example.test:443 HTTP/1.1\r\n") {
			t.Fatalf("request line = %q, want CONNECT example.test:443 HTTP/1.1", strings.SplitN(request, "\r\n", 2)[0])
		}
		if !strings.Contains(request, "\r\nHost: override.test\r\n") {
			t.Fatalf("raw request lacks the overridden Host header: %q", request)
		}
	})
	t.Run("Host and path conflict", func(t *testing.T) {
		bytesRead := make(chan int, 1)
		server := round21Listen(t, func(conn net.Conn) {
			data, _ := io.ReadAll(conn)
			bytesRead <- len(data)
		})
		client := NewClient(Options{
			Dialer: round21Dialer{}, Server: server, Path: "/path",
			Headers: http.Header{"Host": {"override.test"}},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
		if err == nil {
			conn.Close()
			t.Fatal("Host+path was accepted")
		}
		if !strings.Contains(err.Error(), "Host header and path are not allowed at the same time") {
			t.Fatalf("error = %q", err)
		}
		select {
		case count := <-bytesRead:
			if count != 0 {
				t.Fatalf("proxy received %d bytes although the request was rejected before writing", count)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("server did not observe the closed connection")
		}
	})
}

func TestHTTPClientUnsupportedNetworksAndPacket(t *testing.T) {
	client := NewClient(Options{Dialer: round21Dialer{}, Server: M.ParseSocksaddrHostPort("127.0.0.1", 1)})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.DialContext(ctx, N.NetworkUDP, M.ParseSocksaddrHostPort("example.test", 53)); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("UDP DialContext error = %v, want os.ErrInvalid", err)
	}
	if _, err := client.ListenPacket(ctx, M.ParseSocksaddrHostPort("example.test", 53)); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("ListenPacket error = %v, want os.ErrInvalid", err)
	}
	if _, err := client.DialContext(ctx, "unix", M.ParseSocksaddrHostPort("example.test", 53)); err == nil {
		t.Fatal("unknown network was accepted")
	}
}
