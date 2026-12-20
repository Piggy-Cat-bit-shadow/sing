package network

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type trackedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *trackedConn) Close() error {
	c.closed.Store(true)
	return nil
}

// lateSuccessDialer blocks the first attempt on a channel (ignoring ctx) and
// succeeds every attempt with its own tracked conn. The test releases the first
// attempt only AFTER DialParallel has returned the second attempt's winner, so
// the first connection is a late success of a losing attempt.
type lateSuccessDialer struct {
	mu           sync.Mutex
	calls        int
	conns        []*trackedConn
	firstStarted chan struct{}
	releaseFirst chan struct{}
}

func newLateSuccessDialer() *lateSuccessDialer {
	return &lateSuccessDialer{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
}

func (d *lateSuccessDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.mu.Lock()
	d.calls++
	call := d.calls
	conn := &trackedConn{}
	d.conns = append(d.conns, conn)
	d.mu.Unlock()
	if call == 1 {
		close(d.firstStarted)
		<-d.releaseFirst
	}
	return conn, nil
}

func (d *lateSuccessDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

func (d *lateSuccessDialer) snapshot() []*trackedConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*trackedConn(nil), d.conns...)
}

// TestDialParallelClosesLateSuccessOfLosingAttempt pins that a winner returning
// does not orphan another attempt's socket: the loser result is sent after
// DialParallel already returned, and the attempt goroutine must close that conn
// instead of leaving it for the GC.
func TestDialParallelClosesLateSuccessOfLosingAttempt(t *testing.T) {
	dialer := newLateSuccessDialer()
	conn, err := DialParallel(context.Background(), dialer, "tcp",
		M.ParseSocksaddr("192.0.2.1:443"),
		[]netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")},
		false, 5*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if conn == nil {
		t.Fatal("nil winner")
	}
	winner, ok := conn.(*trackedConn)
	if !ok {
		t.Fatalf("unexpected winner type %T", conn)
	}
	if winner.closed.Load() {
		t.Fatal("winner was closed before the caller used it")
	}
	// DialParallel has already returned the winner; release the blocked first
	// attempt now so its success arrives late.
	close(dialer.releaseFirst)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conns := dialer.snapshot()
		if len(conns) < 2 {
			time.Sleep(time.Millisecond)
			continue
		}
		losersClosed := true
		for _, attemptConn := range conns {
			if attemptConn != winner && !attemptConn.closed.Load() {
				losersClosed = false
				break
			}
		}
		if losersClosed {
			break
		}
		time.Sleep(time.Millisecond)
	}
	conns := dialer.snapshot()
	if len(conns) < 2 {
		t.Fatalf("only %d attempts started, need a winner and a loser", len(conns))
	}
	for _, attemptConn := range conns {
		if attemptConn == winner {
			if attemptConn.closed.Load() {
				t.Fatal("winner was closed by loser cleanup")
			}
			continue
		}
		if !attemptConn.closed.Load() {
			t.Fatal("loser left open")
		}
	}
	if err := winner.Close(); err != nil {
		t.Fatalf("caller Close: %v", err)
	}
	if !winner.closed.Load() {
		t.Fatal("caller Close did not mark winner")
	}
}

// TestDialParallelCancellationClosesLateSuccess is the same late-socket rule for
// the context-cancelled return path: DialParallel returns before the blocked
// attempt produces its (successful) conn; that conn must be closed when it arrives.
func TestDialParallelCancellationClosesLateSuccess(t *testing.T) {
	dialer := newLateSuccessDialer()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := DialParallel(ctx, dialer, "tcp", M.ParseSocksaddr("192.0.2.1:443"),
			[]netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")},
			false, time.Hour)
		result <- err
	}()
	<-dialer.firstStarted
	if err := <-result; err == nil {
		t.Fatal("DialParallel succeeded despite the deadline")
	}
	// Now let the still-blocked attempt return a successful connection.
	close(dialer.releaseFirst)
	conns := dialer.snapshot()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allClosed := true
		for _, attemptConn := range conns {
			if !attemptConn.closed.Load() {
				allClosed = false
				break
			}
		}
		if allClosed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("a socket produced after DialParallel was cancelled was not closed")
}
