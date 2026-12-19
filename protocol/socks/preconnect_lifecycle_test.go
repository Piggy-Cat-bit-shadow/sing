package socks

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type closeTrackingConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *closeTrackingConn) Close() error {
	c.closed.Store(true)
	if c.Conn != nil {
		return c.Conn.Close()
	}
	return nil
}

// TestCloseBeforeFirstAcquireDoesNotStartLoop is the deterministic form of the
// lifecycle bug: Close on a never-started pool leaves cancel nil and returns without
// waiting; the first Dial later calls acquire -> start before take() notices the
// closed flag, so a loop is published for an already-closed pool and can never be
// stopped by Close again.
func TestCloseBeforeFirstAcquireDoesNotStartLoop(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	client := newPooledClient(t, server, PreconnectOptions{
		MinIdle: 1, MaxIdle: 2, IdleTimeout: time.Second,
	})
	pool := client.preconnect
	require.NotNil(t, pool)
	require.False(t, pool.StartedForTest(), "creating a pool must not start the refill loop")
	require.NoError(t, client.Close())
	require.False(t, pool.StartedForTest(), "Close must not arm a future loop start")

	conn, err := client.DialContext(context.Background(), N.NetworkTCP,
		M.ParseSocksaddr("192.0.2.10:443").Unwrap())
	require.NoError(t, err, "a closed pool must still let the cold path serve the request")
	require.NotNil(t, conn)
	defer conn.Close()

	// Let a mistakenly published goroutine run, then check the observable result:
	// no loop was started and no background socket was dialled.
	time.Sleep(50 * time.Millisecond)
	require.False(t, pool.StartedForTest(), "acquire after Close must not publish a refill loop")
	require.EqualValues(t, 1, server.accepted.Load(),
		"only the request's own cold connection may exist; the closed pool must dial nothing")
	require.EqualValues(t, 1, server.commands.Load())
}

// TestCloseIsBoundedWhileDialIgnoresContext closes a pool while its refill loop is
// inside a dialer that does NOT return on context cancellation (a blocking dial is
// the worst case a pool can hand its owner). Close must still cancel and return in
// bounded time; when the dial finally produces a socket after the pool is closed,
// that pending socket must be closed and never parked.
func TestCloseIsBoundedWhileDialIgnoresContext(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	client := newPooledClient(t, server, PreconnectOptions{
		MinIdle: 1, MaxIdle: 1, IdleTimeout: time.Second,
	})
	pool := client.preconnect
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDial) }) }
	defer release()
	lateConn := &closeTrackingConn{}
	pool.dial = func(ctx context.Context) (*authenticatedConn, error) {
		close(dialStarted)
		<-releaseDial
		// Deliberately ignore ctx: the socket is produced only after Close.
		return &authenticatedConn{conn: lateConn, idleAt: time.Now()}, nil
	}
	pool.start()
	select {
	case <-dialStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("the refill loop did not enter the dial")
	}
	closeResult := make(chan error, 1)
	go func() { closeResult <- pool.Close() }()
	select {
	case err := <-closeResult:
		require.NoError(t, err)
	case <-time.After(500 * time.Millisecond):
		// Unblock the old implementation so it can finish instead of leaking a
		// goroutine after the test fails.
		release()
		t.Fatal("Close blocked on an in-flight dial that ignores its context")
	}
	release()
	require.Eventually(t, func() bool { return lateConn.closed.Load() }, 2*time.Second, time.Millisecond,
		"a socket produced after Close must be closed, not parked")
	pool.mu.Lock()
	pending := pool.pending
	idle := len(pool.idle)
	closed := pool.closed
	pool.mu.Unlock()
	require.True(t, closed)
	require.Zero(t, pending, "Close must clear the pending accounting")
	require.Zero(t, idle, "a closed pool must not publish a late socket as idle")
	select {
	case <-pool.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the refill loop did not exit after Close")
	}
}

// TestConcurrentAcquireAndCloseNeverLeavesALoopBehind runs the first acquire and
// Close against each other. A loop may legitimately start just before Close wins,
// but once Close has returned there must be no registered loop that is still alive,
// and no further Dial may start one.
func TestConcurrentAcquireAndCloseNeverLeavesALoopBehind(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	for iteration := 0; iteration < 100; iteration++ {
		client := newPooledClient(t, server, PreconnectOptions{
			MinIdle: 1, MaxIdle: 1, IdleTimeout: time.Second,
		})
		pool := client.preconnect
		start := make(chan struct{})
		var group sync.WaitGroup
		group.Add(2)
		go func() {
			defer group.Done()
			<-start
			conn, err := client.DialContext(context.Background(), N.NetworkTCP,
				M.ParseSocksaddr("192.0.2.10:443").Unwrap())
			if err == nil {
				_ = conn.Close()
			}
		}()
		go func() {
			defer group.Done()
			<-start
			_ = client.Close()
		}()
		close(start)
		group.Wait()

		pool.mu.Lock()
		cancel := pool.cancel
		pool.mu.Unlock()
		if cancel != nil {
			select {
			case <-pool.done:
			default:
				t.Fatalf("iteration %d: Close returned while a registered loop is still running", iteration)
			}
		}
		conn, err := client.DialContext(context.Background(), N.NetworkTCP,
			M.ParseSocksaddr("192.0.2.10:443").Unwrap())
		require.NoError(t, err)
		_ = conn.Close()
		select {
		case <-pool.done:
		default:
			require.False(t, pool.StartedForTest(),
				"iteration %d: a Dial after Close started the refill loop", iteration)
		}
		require.NoError(t, client.Close())
	}
}

// TestBindBypassesPreconnect pins that BIND stays on the cold path (the pool exists
// for TCP CONNECT only): it must not consume an authenticated idle connection.
func TestBindBypassesPreconnect(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	client := newStartedPooledClient(t, server, PreconnectOptions{
		MinIdle: 1, MaxIdle: 2, IdleTimeout: 5 * time.Second,
	})
	waitFor(t, "a parked connection", func() bool { return client.preconnect.idleCount() == 1 })
	greetingsBefore := server.greetings.Load()
	conn, err := client.BindContext(context.Background(), M.ParseSocksaddr("192.0.2.10:443").Unwrap())
	if err == nil {
		_ = conn.Close()
	}
	// The fake server answers the BIND command with a success reply, so the client
	// path should succeed; the essential assertion is that it did not borrow the
	// warm connection.
	require.NoError(t, err)
	require.Greater(t, server.greetings.Load(), greetingsBefore,
		"BIND must perform its own greeting and authentication")
	require.Equal(t, 1, client.preconnect.idleCount(),
		"BIND must not consume the parked CONNECT connection")
}
