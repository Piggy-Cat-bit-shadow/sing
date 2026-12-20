package http

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/auth"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type round21FuncHandler func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc)

func (f round21FuncHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	f(ctx, conn, source, destination, onClose)
}

func round21ProxyPipe(t *testing.T, handler N.TCPConnectionHandlerEx, authenticator *auth.Authenticator) (net.Conn, <-chan error) {
	t.Helper()
	proxySide, clientSide := net.Pipe()
	done := make(chan error, 1)
	go func() {
		err := HandleConnectionEx(context.Background(), proxySide, NewReader(proxySide), authenticator, handler, M.Socksaddr{}, nil)
		_ = proxySide.Close()
		done <- err
	}()
	t.Cleanup(func() {
		_ = clientSide.Close()
		_ = proxySide.Close()
	})
	return clientSide, done
}

func TestHandleConnectionExPlainHTTPKeepAliveAndForward(t *testing.T) {
	type call struct {
		method      string
		path        string
		host        string
		destination string
		body        string
	}
	var mu sync.Mutex
	var calls []call
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		request, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			return
		}
		body, _ := io.ReadAll(request.Body)
		mu.Lock()
		calls = append(calls, call{
			method: request.Method, path: request.URL.Path, host: request.Host,
			destination: destination.String(), body: string(body),
		})
		mu.Unlock()
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	clientConn, _ := round21ProxyPipe(t, handler, nil)
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(clientConn)

	for index := 0; index < 2; index++ {
		_, err := fmt.Fprintf(clientConn,
			"GET http://example.test/item%d HTTP/1.1\r\nHost: example.test\r\nProxy-Connection: keep-alive\r\n\r\n", index)
		if err != nil {
			t.Fatalf("write request %d: %v", index, err)
		}
		response, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatalf("read response %d: %v", index, err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || string(body) != "ok" || response.StatusCode != http.StatusOK {
			t.Fatalf("response %d = %d %q (%v)", index, response.StatusCode, body, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("handler calls = %d, want 2 requests on the same proxy connection", len(calls))
	}
	for index, got := range calls {
		if got.method != http.MethodGet || got.path != fmt.Sprintf("/item%d", index) ||
			got.host != "example.test" || got.destination != "example.test:80" {
			t.Fatalf("call %d = %+v", index, got)
		}
	}
}

func TestHandleConnectionExPostBodyIsForwarded(t *testing.T) {
	bodies := make(chan string, 1)
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		request, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			bodies <- "error: " + err.Error()
			return
		}
		body, _ := io.ReadAll(request.Body)
		bodies <- string(body)
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	clientConn, _ := round21ProxyPipe(t, handler, nil)
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err := io.WriteString(clientConn,
		"POST http://example.test/upload HTTP/1.1\r\nHost: example.test\r\nProxy-Connection: keep-alive\r\nContent-Length: 11\r\n\r\nhello world")
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(clientConn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("response = %d %q", response.StatusCode, body)
	}
	select {
	case got := <-bodies:
		if got != "hello world" {
			t.Fatalf("forwarded body = %q, want hello world", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not receive the request body")
	}
}

func TestHandleConnectionExConnectForwardsBufferedBytes(t *testing.T) {
	type connectCall struct {
		destination string
	}
	calls := make(chan connectCall, 1)
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		calls <- connectCall{destination: destination.String()}
		reader := bufio.NewReader(conn)
		early := make([]byte, len("earlydata"))
		if _, err := io.ReadFull(reader, early); err != nil {
			return
		}
		if _, err := conn.Write(append([]byte("got:"), early...)); err != nil {
			return
		}
		_, _ = io.Copy(conn, reader)
	})
	clientConn, _ := round21ProxyPipe(t, handler, nil)
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err := io.WriteString(clientConn,
		"CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\r\nearlydata")
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(clientConn)
	statusLine, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(statusLine, " 200 ") {
		t.Fatalf("CONNECT status = %q", statusLine)
	}
	for {
		line, readErr := reader.ReadString('\n')
		if readErr != nil {
			t.Fatal(readErr)
		}
		if line == "\r\n" {
			break
		}
	}
	reply := make([]byte, len("got:earlydata"))
	if _, err = io.ReadFull(reader, reply); err != nil {
		t.Fatal(err)
	}
	if string(reply) != "got:earlydata" {
		t.Fatalf("buffered bytes after CONNECT = %q", reply)
	}
	if _, err = clientConn.Write([]byte("later")); err != nil {
		t.Fatal(err)
	}
	later := make([]byte, 5)
	if _, err = io.ReadFull(reader, later); err != nil {
		t.Fatal(err)
	}
	if string(later) != "later" {
		t.Fatalf("tunnel echo = %q", later)
	}
	call := <-calls
	if call.destination != "example.test:443" {
		t.Fatalf("CONNECT destination = %q, want example.test:443", call.destination)
	}
	_ = clientConn.Close()
}

func TestHandleConnectionExAuthenticatesAndKeepsAlive(t *testing.T) {
	var calls int
	var mu sync.Mutex
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		mu.Lock()
		calls++
		mu.Unlock()
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	authenticator := auth.NewAuthenticator([]auth.User{{Username: "user", Password: "pass"}})
	clientConn, _ := round21ProxyPipe(t, handler, authenticator)
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(clientConn)

	_, err := io.WriteString(clientConn,
		"GET http://example.test/secure HTTP/1.1\r\nHost: example.test\r\nProxy-Connection: keep-alive\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("unauthenticated status = %d, want 407", response.StatusCode)
	}
	if challenge := response.Header.Get("Proxy-Authenticate"); !strings.Contains(challenge, "Basic") {
		t.Fatalf("Proxy-Authenticate = %q", challenge)
	}

	credential := base64.StdEncoding.EncodeToString([]byte("user:pass"))
	_, err = fmt.Fprintf(clientConn,
		"GET http://example.test/secure HTTP/1.1\r\nHost: example.test\r\nProxy-Connection: keep-alive\r\nProxy-Authorization: Basic %s\r\n\r\n", credential)
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("authenticated response = %d %q", response.StatusCode, body)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1 after successful authentication", calls)
	}
}

type round21BufferConn struct {
	reader io.Reader
	buffer bytes.Buffer
}

func (c *round21BufferConn) Read(p []byte) (int, error)      { return c.reader.Read(p) }
func (c *round21BufferConn) Write(p []byte) (int, error)     { return c.buffer.Write(p) }
func (c *round21BufferConn) Close() error                    { return nil }
func (c *round21BufferConn) LocalAddr() net.Addr             { return round21Addr("local") }
func (c *round21BufferConn) RemoteAddr() net.Addr            { return round21Addr("remote") }
func (c *round21BufferConn) SetDeadline(time.Time) error     { return nil }
func (c *round21BufferConn) SetReadDeadline(time.Time) error { return nil }
func (c *round21BufferConn) SetWriteDeadline(time.Time) error {
	return nil
}

type round21Addr string

func (a round21Addr) Network() string { return "tcp" }
func (a round21Addr) String() string  { return string(a) }

func TestHandleConnectionExHeaderTooLargeWrites431(t *testing.T) {
	request := "GET http://example.test/ HTTP/1.1\r\nHost: example.test\r\nX-Large: " +
		strings.Repeat("a", http.DefaultMaxHeaderBytes) + "\r\n\r\n"
	conn := &round21BufferConn{reader: strings.NewReader(request)}
	called := false
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		called = true
	})
	err := HandleConnectionEx(context.Background(), conn, NewReader(conn), nil, handler, M.Socksaddr{}, nil)
	if err == nil {
		t.Fatal("oversized header was accepted")
	}
	if called {
		t.Fatal("handler was called for an oversized header")
	}
	if !strings.HasPrefix(conn.buffer.String(), "HTTP/1.1 431 Request Header Fields Too Large\r\n") {
		t.Fatalf("response = %q", conn.buffer.String())
	}
}

func TestHandleConnectionExOrdinaryRequestWithoutHostGets400(t *testing.T) {
	conn := &round21BufferConn{reader: strings.NewReader("GET /relative HTTP/1.1\r\nHost: example.test\r\n\r\n")}
	called := false
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		called = true
	})
	_ = HandleConnectionEx(context.Background(), conn, NewReader(conn), nil, handler, M.Socksaddr{}, nil)
	if called {
		t.Fatal("handler was called for a non-proxy request URL")
	}
	if !strings.HasPrefix(conn.buffer.String(), "HTTP/1.1 400 Bad Request\r\n") {
		t.Fatalf("response = %q", conn.buffer.String())
	}
}

func TestHandleConnectionExHTTP10CloseDelimitedResponse(t *testing.T) {
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\n\r\nlegacybody")
	})
	clientConn, _ := round21ProxyPipe(t, handler, nil)
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err := io.WriteString(clientConn, "GET http://example.test/legacy HTTP/1.0\r\nHost: example.test\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(clientConn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "legacybody" {
		t.Fatalf("response = %d %q", response.StatusCode, body)
	}
}

func TestHandleConnectionExConnectionCloseOverridesProxyKeepAlive(t *testing.T) {
	handler := round21FuncHandler(func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	clientConn, done := round21ProxyPipe(t, handler, nil)
	_ = clientConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, err := io.WriteString(clientConn,
		"GET http://example.test/close HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\nProxy-Connection: keep-alive\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(clientConn)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("response = %d %q", response.StatusCode, body)
	}
	if _, err = reader.ReadByte(); err == nil {
		t.Fatal("connection stayed open after a request carrying Connection: close")
	} else if netErr, isNetErr := err.(net.Error); isNetErr && netErr.Timeout() {
		t.Fatal("proxy kept the connection open (read blocked until deadline) despite Connection: close")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HandleConnectionEx did not return after Connection: close")
	}
}
