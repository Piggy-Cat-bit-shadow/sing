package http

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// round21UpgradeHandler answers both shapes the proxy can send it:
//   - a real protocol upgrade (the Upgrade header survived): 101 then echo bytes;
//   - a plain HTTP request (the Upgrade header was stripped as a hop-by-hop
//     header): 200 OK.
//
// The distinction is what makes the test fail for Connection: keep-alive, Upgrade:
// the old exact-string check routed that request through the ordinary HTTP path,
// which stripped Upgrade and delivered a 200 instead of switching protocols.
type round21UpgradeHandler struct {
	sawUpgrade    atomic.Bool
	plainRequests atomic.Int32
}

func (h *round21UpgradeHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	request, err := http.ReadRequest(reader)
	if err != nil {
		return
	}
	if strings.EqualFold(request.Header.Get("Upgrade"), "websocket") {
		h.sawUpgrade.Store(true)
		_, err = conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"))
		if err != nil {
			return
		}
		_, _ = io.Copy(conn, reader)
		return
	}
	h.plainRequests.Add(1)
	_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"))
}

func TestHandleConnectionExUpgradeConnectionHeaderTokens(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		connection string
	}{
		{name: "exact Upgrade", connection: "Upgrade"},
		{name: "token list keep-alive, Upgrade", connection: "keep-alive, Upgrade"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			proxySide, clientSide := net.Pipe()
			t.Cleanup(func() { _ = clientSide.Close() })
			handler := &round21UpgradeHandler{}
			done := make(chan error, 1)
			go func() {
				done <- HandleConnectionEx(context.Background(), proxySide, NewReader(proxySide), nil, handler, M.Socksaddr{}, nil)
				_ = proxySide.Close()
			}()

			request := "GET http://example.test/ws HTTP/1.1\r\nHost: example.test\r\nConnection: " +
				testCase.connection + "\r\nUpgrade: websocket\r\n\r\n"
			if _, err := io.WriteString(clientSide, request); err != nil {
				t.Fatalf("write upgrade request: %v", err)
			}
			if err := clientSide.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(clientSide)
			statusLine, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("read response status: %v", err)
			}
			if !strings.Contains(statusLine, " 101 ") {
				_ = clientSide.Close()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
				}
				t.Fatalf("status line = %q (plain requests = %d, sawUpgrade = %v); "+
					"Connection token list was not treated as a protocol upgrade",
					statusLine, handler.plainRequests.Load(), handler.sawUpgrade.Load())
			}
			// Drain the 101 response headers.
			for {
				line, readErr := reader.ReadString('\n')
				if readErr != nil {
					t.Fatalf("read response headers: %v", readErr)
				}
				if line == "\r\n" {
					break
				}
			}
			if _, err = clientSide.Write([]byte("ping")); err != nil {
				t.Fatalf("write tunnelled bytes: %v", err)
			}
			echo := make([]byte, 4)
			if _, err = io.ReadFull(reader, echo); err != nil {
				t.Fatalf("read tunnel echo: %v", err)
			}
			if string(echo) != "ping" {
				t.Fatalf("tunnel echo = %q, want ping", echo)
			}
			if !handler.sawUpgrade.Load() {
				t.Fatal("upgrade path was not used")
			}
			_ = clientSide.Close()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("HandleConnectionEx did not return after the client closed")
			}
		})
	}
}

func TestRemoveHopByHopHeadersReadsEveryConnectionValue(t *testing.T) {
	header := http.Header{
		"Connection": []string{"keep-alive, X-First", "X-Second"},
		"X-First":    []string{"a"},
		"X-Second":   []string{"b"},
		"X-Keep":     []string{"kept"},
	}
	removeHopByHopHeaders(header)
	for _, name := range []string{"Connection", "X-First", "X-Second"} {
		if values := header.Values(name); len(values) != 0 {
			t.Fatalf("%s was not removed by the Connection token list: %v", name, values)
		}
	}
	if got := header.Get("X-Keep"); got != "kept" {
		t.Fatalf("an end-to-end header was removed: X-Keep=%q", got)
	}
}

func TestRemoveHopByHopHeadersRemovesStandardHopByHopNames(t *testing.T) {
	header := http.Header{
		"Keep-Alive":        {"timeout=5"},
		"Trailer":           {"X-Checksum"},
		"Te":                {"trailers"},
		"Transfer-Encoding": {"chunked"},
		"Upgrade":           {"websocket"},
		"X-End-To-End":      {"kept"},
	}
	removeHopByHopHeaders(header)
	for _, name := range []string{"Keep-Alive", "Trailer", "Te", "Transfer-Encoding", "Upgrade"} {
		if values := header.Values(name); len(values) != 0 {
			t.Fatalf("%s survived removeHopByHopHeaders: %v", name, values)
		}
	}
	if got := header.Get("X-End-To-End"); got != "kept" {
		t.Fatalf("end-to-end header lost: X-End-To-End=%q", got)
	}
}
