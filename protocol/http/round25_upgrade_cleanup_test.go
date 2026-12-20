package http

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type round25UpgradeCleanupHandler struct {
	started     chan struct{}
	headersRead chan struct{}
	handlerDone chan struct{}
}

func newRound25UpgradeCleanupHandler() *round25UpgradeCleanupHandler {
	return &round25UpgradeCleanupHandler{
		started:     make(chan struct{}),
		headersRead: make(chan struct{}),
		handlerDone: make(chan struct{}),
	}
}

func (h *round25UpgradeCleanupHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	defer close(h.handlerDone)
	close(h.started)
	request, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return
	}
	close(h.headersRead)
	// The downstream accepted the headers and now needs the request body (or at
	// least an EOF). If the proxy returns a request.Write error without closing
	// the pipe's server end, this blocks forever.
	_, _ = io.Copy(io.Discard, request.Body)
	_ = conn.Close()
}

// TestRound25UpgradeErrorClosesPipeEnds drives the HTTP upgrade branch with a
// client that announces a request body and then closes before sending it. The
// failure occurs while request.Write(serverConn) forwards the body after the
// downstream handler already read the headers. The old error return abandoned
// the pipe's server end: the handler's body read blocked forever on clientConn.
// Returning from HandleConnectionEx must close both pipe ends so that the
// downstream handler observes EOF/ErrClosedPipe and exits.
func TestRound25UpgradeErrorClosesPipeEnds(t *testing.T) {
	proxySide, clientSide := net.Pipe()
	t.Cleanup(func() {
		_ = proxySide.Close()
		_ = clientSide.Close()
	})
	handler := newRound25UpgradeCleanupHandler()
	result := make(chan error, 1)
	go func() {
		result <- HandleConnectionEx(context.Background(), proxySide, NewReader(proxySide), nil, handler, M.Socksaddr{}, nil)
		_ = proxySide.Close()
	}()
	header := "POST http://example.test/ws HTTP/1.1\r\n" +
		"Host: example.test\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: websocket\r\n" +
		"Content-Length: 16\r\n\r\n"
	writeErr := make(chan error, 1)
	go func() {
		_, err := io.WriteString(clientSide, header)
		writeErr <- err
	}()
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		t.Fatal("upgrade handler was not started")
	}
	select {
	case <-handler.headersRead:
	case <-time.After(2 * time.Second):
		t.Fatal("upgrade handler did not receive the request headers")
	}
	select {
	case err := <-writeErr:
		if err != nil {
			t.Fatalf("write upgrade headers: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writing upgrade headers blocked")
	}
	// Close the client without sending the announced body. request.Write must
	// fail while reading that body from the original client connection.
	_ = clientSide.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("HandleConnectionEx returned nil for a truncated upgrade request body")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("HandleConnectionEx did not return after the upgrade body read failed")
	}
	select {
	case <-handler.handlerDone:
	case <-time.After(1 * time.Second):
		t.Fatal("upgrade handler stayed blocked after the proxy request.Write error: pipe server end was not closed")
	}
}
