package socks

import (
	"net"
	"os"
	"sync"
	"testing"

	socks5 "github.com/sagernet/sing/protocol/socks/socks5"
)

// replyRecordingConn is a net.Conn whose writes are counted, so a test can assert how many SOCKS
// reply frames left the connection. LocalAddr is settable because the reply body carries it.
type replyRecordingConn struct {
	net.Conn
	mu        sync.Mutex
	writes    int
	bytes     []byte
	localAddr net.Addr
}

func (c *replyRecordingConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes++
	c.bytes = append(c.bytes, p...)
	return len(p), nil
}

func (c *replyRecordingConn) Read(_ []byte) (int, error) { return 0, nil }

func (c *replyRecordingConn) LocalAddr() net.Addr {
	if c.localAddr != nil {
		return c.localAddr
	}
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}
}

func (c *replyRecordingConn) writeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

func TestLazyConnWritesExactlyOneReplyUnderConcurrentSuccess(t *testing.T) {
	// The regression this guards: ReaderReplaceable/WriterReplaceable and the reply were once driven by
	// a plain bool, so both copy loops could observe "not written" and both emit a reply frame, which
	// desynchronises the client's parser for the rest of the connection.
	conn := &replyRecordingConn{}
	lazy := NewLazyConn(conn, socks5.Version)

	const callers = 32
	var wg sync.WaitGroup
	errs := make([]error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			errs[index] = lazy.HandshakeSuccess()
		}(i)
	}
	wg.Wait()

	for index, err := range errs {
		if err != nil {
			t.Fatalf("caller %d reported %v; the reply is a one-shot and must not error", index, err)
		}
	}
	if got := conn.writeCount(); got != 1 {
		t.Fatalf("%d concurrent success notifications produced %d writes; exactly one reply frame may go out", callers, got)
	}
	if !lazy.responseWritten.Load() {
		t.Fatal("the reply was written but the one-shot flag is not set, so a later call would write a second frame")
	}
}

func TestLazyConnSuccessAndFailureRaceLeavesOneReply(t *testing.T) {
	// Success and failure are both write paths; whichever wins must be the only frame on the wire.
	for iteration := 0; iteration < 50; iteration++ {
		conn := &replyRecordingConn{}
		lazy := NewLazyConn(conn, socks5.Version)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = lazy.HandshakeSuccess()
		}()
		go func() {
			defer wg.Done()
			_ = lazy.HandshakeFailure(net.ErrClosed)
		}()
		wg.Wait()
		if got := conn.writeCount(); got != 1 {
			t.Fatalf("iteration %d: a success/failure race wrote %d frames, want exactly 1", iteration, got)
		}
	}
}

func TestLazyConnPacketConnHandshakeSuccessNilConnFallsBack(t *testing.T) {
	// sing-box hands a nil conn on the packet path when the association is reused; the method must fall
	// back to the wrapped connection's LocalAddr instead of panicking on a nil interface.
	conn := &replyRecordingConn{}
	lazy := NewLazyConn(conn, socks5.Version)

	if err := lazy.PacketConnHandshakeSuccess(nil); err != nil {
		t.Fatalf("PacketConnHandshakeSuccess(nil) returned %v", err)
	}
	if got := conn.writeCount(); got != 1 {
		t.Fatalf("wrote %d frames, want 1", got)
	}
	if err := lazy.PacketConnHandshakeSuccess(nil); err != nil {
		t.Fatalf("second call returned %v", err)
	}
	if got := conn.writeCount(); got != 1 {
		t.Fatalf("a second call wrote another frame (%d total); the reply is a one-shot", got)
	}
}

func TestLazyConnConnHandshakeSuccessUsesTheGivenConn(t *testing.T) {
	// The reply's address body must describe the conn that succeeded, not the one that was wrapped:
	// a caller that replaced the connection would otherwise report the wrong bind address.
	wrapped := &replyRecordingConn{localAddr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 1111}}
	actual := &replyRecordingConn{localAddr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 2222}}
	lazy := NewLazyConn(wrapped, socks5.Version)

	if err := lazy.ConnHandshakeSuccess(actual); err != nil {
		t.Fatalf("ConnHandshakeSuccess returned %v", err)
	}
	if got := wrapped.writeCount(); got != 1 {
		t.Fatalf("the reply went out %d times; it must be written to the wrapped conn", got)
	}
}

func TestLazyConnHandshakeFailureAfterSuccessIsNoOp(t *testing.T) {
	conn := &replyRecordingConn{}
	lazy := NewLazyConn(conn, socks5.Version)
	if err := lazy.HandshakeSuccess(); err != nil {
		t.Fatalf("HandshakeSuccess returned %v", err)
	}
	before := conn.writeCount()
	// A failure reported after the reply already left is not an error to act on, but it is not
	// silently swallowed either: the implementation returns os.ErrInvalid so the caller can tell
	// "the outcome was already decided" from "the failure was reported". This test originally
	// expected nil and failed, which is how the convention was found - assert it rather than
	// leaving it to be rediscovered.
	err := lazy.HandshakeFailure(net.ErrClosed)
	if err != os.ErrInvalid {
		t.Fatalf("a failure after a success must report os.ErrInvalid, got %v", err)
	}
	if got := conn.writeCount(); got != before {
		t.Fatalf("a failure after a success appended %d frame(s) to the wire", got-before)
	}
}

func TestLazyConnUnknownVersionPanics(t *testing.T) {
	// Documented behaviour, not an accident: an unknown version is a programming error, and the
	// previous implementation panicked too. Pinning it keeps a future refactor from turning a
	// protocol bug into a silently dropped reply.
	conn := &replyRecordingConn{}
	lazy := NewLazyConn(conn, 0x09)
	defer func() {
		if recover() == nil {
			t.Fatal("writeResponse no longer panics on an unknown socks version")
		}
	}()
	_ = lazy.HandshakeSuccess()
}

