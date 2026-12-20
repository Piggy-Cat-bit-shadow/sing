package canceler

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type auditPacket struct {
	payload     []byte
	destination M.Socksaddr
}

// auditPacketConn is a deadline-capable N.PacketConn. SetReadDeadline really
// interrupts a blocked ReadPacket, which the batch-forwarding fakes never did.
type auditPacketConn struct {
	access       sync.Mutex
	readDeadline time.Time
	packets      chan auditPacket
	closed       chan struct{}
	closeOnce    sync.Once
	deadlineOK   bool
	reads        atomic.Int32
	writes       atomic.Int32
}

func newAuditPacketConn(deadlineOK bool) *auditPacketConn {
	return &auditPacketConn{
		packets:    make(chan auditPacket, 16),
		closed:     make(chan struct{}),
		deadlineOK: deadlineOK,
	}
}

func (c *auditPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	c.reads.Add(1)
	for {
		c.access.Lock()
		deadline := c.readDeadline
		c.access.Unlock()
		var timer *time.Timer
		var timerC <-chan time.Time
		if c.deadlineOK && !deadline.IsZero() {
			wait := time.Until(deadline)
			if wait <= 0 {
				return M.Socksaddr{}, os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case packet := <-c.packets:
			if timer != nil {
				timer.Stop()
			}
			_, err := buffer.Write(packet.payload)
			return packet.destination, err
		case <-timerC:
			return M.Socksaddr{}, os.ErrDeadlineExceeded
		case <-c.closed:
			if timer != nil {
				timer.Stop()
			}
			return M.Socksaddr{}, net.ErrClosed
		}
	}
}

func (c *auditPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	c.writes.Add(1)
	buffer.Release()
	return nil
}

func (c *auditPacketConn) LocalAddr() net.Addr { return &net.UDPAddr{} }
func (c *auditPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	return 0, nil, net.ErrClosed
}
func (c *auditPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return 0, net.ErrClosed
}
func (c *auditPacketConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}
func (c *auditPacketConn) SetReadDeadline(t time.Time) error {
	if !c.deadlineOK {
		return os.ErrInvalid
	}
	c.access.Lock()
	c.readDeadline = t
	c.access.Unlock()
	return nil
}
func (c *auditPacketConn) SetWriteDeadline(time.Time) error { return nil }
func (c *auditPacketConn) SetDeadline(time.Time) error      { return nil }

func (c *auditPacketConn) push(payload string) {
	c.packets <- auditPacket{payload: []byte(payload), destination: M.ParseSocksaddr("192.0.2.1:53")}
}

var _ N.PacketConn = (*auditPacketConn)(nil)

func auditWritePacket(t *testing.T, conn N.PacketConn) {
	t.Helper()
	buffer := buf.NewSize(4)
	if _, err := buffer.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if err := conn.WritePacket(buffer, M.ParseSocksaddr("192.0.2.1:53")); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
}

func auditReadResult(conn N.PacketConn) (chan error, *buf.Buffer) {
	buffer := buf.NewPacket()
	result := make(chan error, 1)
	go func() {
		_, err := conn.ReadPacket(buffer)
		result <- err
	}()
	return result, buffer
}

// TestAuditTimeoutPacketConnHonorsEarlierReadDeadline pins that a caller's earlier
// read deadline wins over the idle timeout and does not cancel the idle context;
// clearing it makes the connection usable again.
func TestAuditTimeoutPacketConnHonorsEarlierReadDeadline(t *testing.T) {
	fake := newAuditPacketConn(true)
	ctx, wrapped := NewTimeoutPacketConn(context.Background(), fake, 5*time.Second)
	if err := wrapped.SetReadDeadline(time.Now().Add(60 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	buffer := buf.NewPacket()
	_, err := wrapped.ReadPacket(buffer)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("ReadPacket error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("earlier read deadline took %v instead of 60ms", elapsed)
	}
	if ctx.Err() != nil {
		t.Fatal("a caller read deadline must not cancel the idle context")
	}
	if err = wrapped.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	fake.push("after-deadline")
	buffer.Reset()
	destination, err := wrapped.ReadPacket(buffer)
	if err != nil {
		t.Fatalf("read after clearing deadline: %v", err)
	}
	if destination != M.ParseSocksaddr("192.0.2.1:53") || string(buffer.Bytes()) != "after-deadline" {
		t.Fatalf("unexpected packet %v %q", destination, buffer.Bytes())
	}
	buffer.Release()
	if ctx.Err() != nil {
		t.Fatal("context cancelled after successful retry")
	}
}

// TestAuditTimeoutPacketConnActivityKeepsAliveThenExpires drives the deadline
// wrapper with successful writes while a read is blocked: activity must survive
// the first timeout, and true idleness must cancel the context with the returned
// timeout error.
func TestAuditTimeoutPacketConnActivityKeepsAliveThenExpires(t *testing.T) {
	fake := newAuditPacketConn(true)
	ctx, wrapped := NewTimeoutPacketConn(context.Background(), fake, 250*time.Millisecond)
	result, buffer := auditReadResult(wrapped)

	time.Sleep(80 * time.Millisecond)
	auditWritePacket(t, wrapped)
	time.Sleep(80 * time.Millisecond)
	auditWritePacket(t, wrapped)
	time.Sleep(100 * time.Millisecond) // t=260ms: past the original deadline
	if ctx.Err() != nil {
		t.Fatalf("context cancelled although writes were active: %v", context.Cause(ctx))
	}
	fake.push("kept-alive")
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("read after activity: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not return the packet after activity")
	}
	if string(buffer.Bytes()) != "kept-alive" {
		t.Fatalf("payload = %q", buffer.Bytes())
	}
	buffer.Release()

	// Now stay truly idle: the next read must return a timeout error and cancel
	// the idle context once the last activity is older than the timeout.
	idleResult, idleBuffer := auditReadResult(wrapped)
	select {
	case err := <-idleResult:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("idle read error = %v, want deadline exceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("idle read did not time out")
	}
	idleBuffer.Release()
	select {
	case <-ctx.Done():
	default:
		t.Fatal("idle timeout did not cancel the context")
	}
	if cause := context.Cause(ctx); !errors.Is(cause, os.ErrDeadlineExceeded) {
		t.Fatalf("idle context cause = %v", cause)
	}
}

// TestAuditNewPacketConnReuseAndClose covers composition: an existing TimeoutPacketConn
// is reused, a shorter timeout is applied through SetTimeout, a longer one does not
// widen it; the timer branch's context expires on idle, and Close unblocks reads on
// both branches.
func auditTimeoutConn(t *testing.T, conn N.PacketConn) PacketConn {
	t.Helper()
	timeoutConn, ok := conn.(PacketConn)
	if !ok {
		t.Fatalf("%T does not implement canceler.PacketConn", conn)
	}
	return timeoutConn
}

func TestAuditNewPacketConnReuseAndClose(t *testing.T) {
	fake := newAuditPacketConn(true)
	ctx, first := NewPacketConn(context.Background(), fake, 5*time.Second)
	if _, ok := first.(*TimeoutPacketConn); !ok {
		t.Fatalf("deadline-capable conn got %T, want *TimeoutPacketConn", first)
	}
	firstTimeout := auditTimeoutConn(t, first)
	if firstTimeout.Timeout() != 5*time.Second {
		t.Fatalf("timeout = %v", firstTimeout.Timeout())
	}
	_, reused := NewPacketConn(ctx, first, 3*time.Second)
	reusedTimeout := auditTimeoutConn(t, reused)
	if reused != first || reusedTimeout.Timeout() != 3*time.Second {
		t.Fatalf("shorter timeout was not applied: %T %v", reused, reusedTimeout.Timeout())
	}
	_, reused = NewPacketConn(ctx, first, 9*time.Second)
	reusedTimeout = auditTimeoutConn(t, reused)
	if reused != first || reusedTimeout.Timeout() != 3*time.Second {
		t.Fatalf("longer timeout widened an existing conn: %v", reusedTimeout.Timeout())
	}

	// Closing the timeout wrapper releases a blocked read and cancels its context.
	result, buffer := auditReadResult(first)
	time.Sleep(20 * time.Millisecond)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("blocked read returned nil after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked read stayed blocked after Close")
	}
	buffer.Release()
	select {
	case <-ctx.Done():
	default:
		t.Fatal("Close did not cancel the context")
	}
	if cause := context.Cause(ctx); !errors.Is(cause, net.ErrClosed) {
		t.Fatalf("close cause = %v", cause)
	}

	// No-deadline conn: NewPacketConn selects the timer branch. Its idle timer
	// expires the returned context.
	timerFake := newAuditPacketConn(false)
	timerCtx, timerConn := NewPacketConn(context.Background(), timerFake, 80*time.Millisecond)
	if _, ok := timerConn.(*TimerPacketConn); !ok {
		t.Fatalf("deadline-less conn got %T, want *TimerPacketConn", timerConn)
	}
	select {
	case <-timerCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timer branch context never expired")
	}
	if cause := context.Cause(timerCtx); !errors.Is(cause, os.ErrDeadlineExceeded) {
		t.Fatalf("timer context cause = %v", cause)
	}
	if auditTimeoutConn(t, timerConn).SetTimeout(time.Second) {
		t.Fatal("SetTimeout succeeded after the timer already closed the session")
	}

	timerResult, timerBuffer := auditReadResult(timerConn)
	time.Sleep(20 * time.Millisecond)
	if err := timerConn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-timerResult:
		if err == nil {
			t.Fatal("timer read returned nil after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timer read stayed blocked after Close")
	}
	timerBuffer.Release()
}

// TestAuditTimerPacketConnActivityExtendsTimeout checks the timer branch's success
// activity keeps the context alive past the original deadline and that it still
// expires when idleness resumes.
func TestAuditTimerPacketConnActivityExtendsTimeout(t *testing.T) {
	fake := newAuditPacketConn(false)
	ctx, wrapped := NewPacketConn(context.Background(), fake, 250*time.Millisecond)
	time.Sleep(150 * time.Millisecond)
	auditWritePacket(t, wrapped)
	// The original 250ms deadline passes here; the refresh at 150ms moved expiry to 400ms.
	time.Sleep(150 * time.Millisecond)
	if ctx.Err() != nil {
		t.Fatalf("context expired despite activity: %v", context.Cause(ctx))
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("context never expired after activity stopped")
	}
	if cause := context.Cause(ctx); !errors.Is(cause, os.ErrDeadlineExceeded) {
		t.Fatalf("cause = %v", cause)
	}
}

// TestAuditCancelerConcurrentReadWrite replaces deadline state while writes and
// reads run; -race checks the synchronization, and no goroutine may stay stuck.
func TestAuditCancelerConcurrentReadWrite(t *testing.T) {
	fake := newAuditPacketConn(true)
	ctx, wrapped := NewTimeoutPacketConn(context.Background(), fake, 50*time.Millisecond)
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for step := 0; step < 20; step++ {
				auditWritePacket(t, wrapped)
				_ = wrapped.SetTimeout(time.Duration(40+step) * time.Millisecond)
				_ = wrapped.Timeout()
			}
		}()
	}
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		buffer := buf.NewPacket()
		for step := 0; step < 10; step++ {
			_ = wrapped.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
			_, _ = wrapped.ReadPacket(buffer)
			buffer.Reset()
		}
	}()
	wg.Wait()
	select {
	case <-readerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("reader deadlocked under concurrent SetTimeout/SetReadDeadline")
	}
	_ = wrapped.Close()
	_ = ctx
}
