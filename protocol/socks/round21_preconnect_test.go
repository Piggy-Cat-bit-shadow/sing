package socks

import (
	"testing"
	"time"
)

// Round21 audit: the pool lifetime contract says IdleTimeout "closes a parked
// connection that has waited this long". Until now expiry was only evaluated when a
// connection was taken, so a pool that had reached MinIdle and then stopped receiving
// requests held every socket (and the proxy-side connection) open past IdleTimeout,
// forever if no new request arrived. These tests pin both halves of the contract:
// the background prune must close the socket and refill the pool without a consumer,
// and a take that finds an expired connection must still request the refill.

func TestPreconnectIdleTimeoutReclaimsWithoutConsumer(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	client := newStartedPooledClient(t, server, PreconnectOptions{
		MinIdle: 1, MaxIdle: 1, IdleTimeout: 80 * time.Millisecond,
	})
	waitFor(t, "one parked connection", func() bool {
		return client.preconnect.idleCount() == 1
	})
	requireAccepted := server.accepted.Load()
	if requireAccepted != 1 {
		t.Fatalf("accepted = %d before expiry, want exactly the one parked connection", requireAccepted)
	}

	// No DialContext, no take, no Close: the idle timeout alone must reclaim the
	// socket. On the buggy implementation closedConns stays zero for as long as the
	// test is willing to wait, because the loop is only selecting on refill/backoff.
	waitFor(t, "the idle connection to be closed after IdleTimeout without any take", func() bool {
		return server.closedConns.Load() >= 1
	})

	// MinIdle is the steady state the pool maintains: after closing the expired
	// connection it must dial a replacement without being poked by a consumer.
	waitFor(t, "the pool to refill MinIdle after closing the expired connection", func() bool {
		return server.accepted.Load() >= 2 && client.preconnect.idleCount() >= 1
	})
}

func TestPreconnectTakeExpiredRequestsRefill(t *testing.T) {
	server := newFakeSOCKSServer(t, func(s *fakeSOCKSServer) { s.requireAuth = true })
	client := newPooledClient(t, server, PreconnectOptions{
		MinIdle: 1, MaxIdle: 1, IdleTimeout: 50 * time.Millisecond,
	})
	pool := client.preconnect
	tracking := &closeTrackingConn{}
	pool.mu.Lock()
	pool.idle = append(pool.idle, &authenticatedConn{
		conn:   tracking,
		idleAt: time.Now().Add(-time.Second),
	})
	pool.mu.Unlock()

	if got := pool.take(); got != nil {
		t.Fatalf("take returned an expired connection: %#v", got)
	}
	if !tracking.closed.Load() {
		t.Fatal("take did not close the expired connection")
	}
	if got := len(pool.refill); got != 1 {
		t.Fatalf("refill notifications queued = %d, want 1 after discarding an expired connection; "+
			"without it the loop sleeps forever and the pool stays below MinIdle", got)
	}
}
