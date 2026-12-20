package socks

import (
	"context"
	"errors"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// TestClientColdDialHonoursContextCancellation is the control case for the
// BindContext bug below: DialContext already installs an AfterFunc that closes the
// established socket when its context is cancelled during the greeting. The
// context-cancelled cold path must return promptly and the proxy must see the
// socket close.
func TestClientColdDialHonoursContextCancellation(t *testing.T) {
	server := newStalledSOCKS5Server(t)
	client := NewClient(directDialer{}, server.address(), Version5, "", "")
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("example.test", 443))
		result <- err
	}()
	waitFor(t, "one connection stuck in the cold handshake", func() bool {
		return server.accepted.Load() == 1
	})
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("DialContext error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DialContext did not return after its context was cancelled")
	}
	waitFor(t, "the server to observe the cancelled cold socket closed", func() bool {
		return server.closedConns.Load() >= 1
	})
}

// TestClientBindContextHonoursContextCancellation pins the same contract for the
// public BindContext entry point. It dials the TCP connection and then calls the
// handshake with no context watcher and no handshake timeout, so cancelling the
// caller's context (or the configured handshake timeout expiring) leaves the call
// blocked in ClientHandshake5 until the proxy closes the socket.
func TestClientBindContextHonoursContextCancellation(t *testing.T) {
	server := newStalledSOCKS5Server(t)
	client := NewClient(directDialer{}, server.address(), Version5, "", "")
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := client.BindContext(ctx, M.ParseSocksaddrHostPort("example.test", 443))
		result <- err
	}()
	waitFor(t, "one BIND connection stuck in the handshake", func() bool {
		return server.accepted.Load() == 1
	})
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("BindContext error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("BindContext ignored context cancellation and stayed in ClientHandshake5")
	}
	waitFor(t, "the server to observe the cancelled BIND socket closed", func() bool {
		return server.closedConns.Load() >= 1
	})
}

func TestClientBindContextHonoursHandshakeTimeout(t *testing.T) {
	server := newStalledSOCKS5Server(t)
	client := NewClient(directDialer{}, server.address(), Version5, "", "")
	client.SetHandshakeTimeout(80 * time.Millisecond)
	started := time.Now()
	result := make(chan error, 1)
	go func() {
		_, err := client.BindContext(context.Background(), M.ParseSocksaddrHostPort("example.test", 443))
		result <- err
	}()
	waitFor(t, "one BIND connection stuck in the handshake", func() bool {
		return server.accepted.Load() == 1
	})
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("BindContext succeeded against a proxy that never answers")
		}
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Fatalf("BindContext took %v; the 80ms handshake timeout was not applied", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("BindContext ignored the configured handshake timeout")
	}
	waitFor(t, "the server to observe the timed-out BIND socket closed", func() bool {
		return server.closedConns.Load() >= 1
	})
}
