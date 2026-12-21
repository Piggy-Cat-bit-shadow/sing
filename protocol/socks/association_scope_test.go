package socks

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type assocTestContextKey struct{}

type assocTestScope struct {
	begins   atomic.Int32
	releases atomic.Int32
}

type assocTestDial struct {
	network       string
	destination   string
	associationID *assocTestScope
}

type assocTestDialer struct {
	state        *assocTestScope
	access       sync.Mutex
	dials        []assocTestDial
	created      []*assocTestConn
	tcpErr       error
	udpErr       error
	handshakeRep byte
	holdTCP      <-chan struct{}
	beginErr     error
}

func (d *assocTestDialer) BeginAssociation(ctx context.Context) (context.Context, func(), error) {
	d.state.begins.Add(1)
	if d.beginErr != nil {
		return nil, nil, d.beginErr
	}
	return context.WithValue(ctx, assocTestContextKey{}, d.state), func() {
		d.state.releases.Add(1)
	}, nil
}

func (d *assocTestDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	scope, _ := ctx.Value(assocTestContextKey{}).(*assocTestScope)
	d.access.Lock()
	d.dials = append(d.dials, assocTestDial{network: N.NetworkName(network), destination: destination.String(), associationID: scope})
	d.access.Unlock()
	switch N.NetworkName(network) {
	case N.NetworkTCP:
		if d.tcpErr != nil {
			return nil, d.tcpErr
		}
		if d.holdTCP != nil {
			select {
			case <-d.holdTCP:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		client, server := net.Pipe()
		go assocTestServeSOCKS(server, d.handshakeRep)
		conn := &assocTestConn{Conn: client}
		d.access.Lock()
		d.created = append(d.created, conn)
		d.access.Unlock()
		return conn, nil
	case N.NetworkUDP:
		if d.udpErr != nil {
			return nil, d.udpErr
		}
		client, server := net.Pipe()
		go func() {
			_, _ = io.Copy(io.Discard, server)
			_ = server.Close()
		}()
		conn := &assocTestConn{Conn: client}
		d.access.Lock()
		d.created = append(d.created, conn)
		d.access.Unlock()
		return conn, nil
	default:
		return nil, E.New("unexpected network: ", network)
	}
}

func (d *assocTestDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unexpected ListenPacket")
}

func (d *assocTestDialer) calls() []assocTestDial {
	d.access.Lock()
	defer d.access.Unlock()
	return append([]assocTestDial(nil), d.dials...)
}

func (d *assocTestDialer) connections() []*assocTestConn {
	d.access.Lock()
	defer d.access.Unlock()
	return append([]*assocTestConn(nil), d.created...)
}

type assocTestConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *assocTestConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func assocTestServeSOCKS(conn net.Conn, reply byte) {
	defer conn.Close()
	var greeting [3]byte
	if _, err := io.ReadFull(conn, greeting[:]); err != nil {
		return
	}
	if _, err := conn.Write([]byte{5, 0}); err != nil {
		return
	}
	var request [10]byte
	if _, err := io.ReadFull(conn, request[:]); err != nil {
		return
	}
	if _, err := conn.Write([]byte{5, reply, 0, 1, 192, 0, 2, 8, 7, 208}); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, conn)
}

func newAssocTestClient(d N.Dialer) *Client {
	client := NewClient(d, M.ParseSocksaddr("192.0.2.7:1080"), Version5, "", "")
	client.SetHandshakeTimeout(time.Second)
	return client
}

func TestClientAssociationScopeCoversOnlyUDPAssociate(t *testing.T) {
	t.Run("udp_associate_uses_one_scope_and_one_release", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state}
		client := newAssocTestClient(dialer)
		conn, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53"))
		if err != nil {
			t.Fatalf("DialContext(UDP): %v", err)
		}
		if got := state.begins.Load(); got != 1 {
			t.Fatalf("BeginAssociation calls = %d, want 1", got)
		}
		if got := state.releases.Load(); got != 0 {
			t.Fatalf("release calls before Close = %d, want 0 (owned by returned association)", got)
		}
		calls := dialer.calls()
		if len(calls) != 2 {
			t.Fatalf("dials = %+v, want TCP then UDP", calls)
		}
		if calls[0].network != N.NetworkTCP || calls[1].network != N.NetworkUDP {
			t.Fatalf("dial networks = %q, %q; want TCP then UDP", calls[0].network, calls[1].network)
		}
		if calls[0].destination != "192.0.2.7:1080" || calls[1].destination != "192.0.2.8:2000" {
			t.Fatalf("dial destinations = %q, %q", calls[0].destination, calls[1].destination)
		}
		if calls[0].associationID != state || calls[1].associationID != state {
			t.Fatalf("both association dials must carry the returned scope: %+v", calls)
		}
		for _, created := range dialer.connections() {
			if got := created.closes.Load(); got != 0 {
				t.Fatalf("socket closed before the association Close: %d", got)
			}
		}
		if err = client.Close(); err != nil {
			t.Fatalf("Client.Close: %v", err)
		}
		if got := state.releases.Load(); got != 0 {
			t.Fatalf("Client.Close released the active association scope: %d", got)
		}
		for _, created := range dialer.connections() {
			if got := created.closes.Load(); got != 0 {
				t.Fatalf("Client.Close closed an active association socket: %d", got)
			}
		}
		if err = conn.Close(); err != nil {
			t.Fatalf("Close packet connection: %v", err)
		}
		for _, created := range dialer.connections() {
			if got := created.closes.Load(); got == 0 {
				t.Fatal("Close did not close both association sockets")
			}
		}
		if err = conn.Close(); err != nil {
			t.Fatalf("repeat Close packet connection: %v", err)
		}
		if got := state.releases.Load(); got != 1 {
			t.Fatalf("Close repeated release: got %d, want 1", got)
		}
	})

	t.Run("tcp_connect_does_not_begin_association", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state}
		client := newAssocTestClient(dialer)
		conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("1.1.1.1:53"))
		if err != nil {
			t.Fatalf("DialContext(TCP): %v", err)
		}
		_ = conn.Close()
		if got := state.begins.Load(); got != 0 {
			t.Fatalf("BeginAssociation calls for CONNECT = %d, want 0", got)
		}
		if got := state.releases.Load(); got != 0 {
			t.Fatalf("release calls for CONNECT = %d, want 0", got)
		}
	})

	t.Run("bind_does_not_begin_association", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state}
		client := newAssocTestClient(dialer)
		conn, err := client.BindContext(context.Background(), M.ParseSocksaddr("1.1.1.1:53"))
		if err != nil {
			t.Fatalf("BindContext: %v", err)
		}
		_ = conn.Close()
		if got := state.begins.Load(); got != 0 {
			t.Fatalf("BeginAssociation calls for BIND = %d, want 0", got)
		}
		if got := state.releases.Load(); got != 0 {
			t.Fatalf("release calls for BIND = %d, want 0", got)
		}
	})

	t.Run("socks4_udp_is_still_unsupported_without_a_scope", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state}
		client := NewClient(dialer, M.ParseSocksaddr("192.0.2.7:1080"), Version4, "", "")
		if _, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53")); err == nil {
			t.Fatal("SOCKS4 UDP unexpectedly succeeded")
		}
		if got := state.begins.Load(); got != 0 {
			t.Fatalf("BeginAssociation calls for SOCKS4 = %d, want 0", got)
		}
	})
}

func TestClientAssociationScopeReleasesOnEverySetupExit(t *testing.T) {
	t.Run("begin_error_stops_before_any_dial", func(t *testing.T) {
		state := &assocTestScope{}
		beginErr := errors.New("scope refused")
		dialer := &assocTestDialer{state: state, beginErr: beginErr}
		client := newAssocTestClient(dialer)
		_, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53"))
		if !errors.Is(err, beginErr) {
			t.Fatalf("error = %v, want %v", err, beginErr)
		}
		if len(dialer.calls()) != 0 {
			t.Fatalf("dials after BeginAssociation error: %+v", dialer.calls())
		}
	})

	t.Run("tcp_dial_failure", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state, tcpErr: errors.New("tcp refused")}
		client := newAssocTestClient(dialer)
		if _, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53")); err == nil {
			t.Fatal("expected TCP failure")
		}
		if got := state.releases.Load(); got != 1 {
			t.Fatalf("release calls = %d, want 1", got)
		}
		if created := dialer.connections(); len(created) != 0 {
			t.Fatalf("a failed TCP dial must not create a control connection: %+v", created)
		}
	})

	t.Run("handshake_failure", func(t *testing.T) {
		state := &assocTestScope{}
		dialer := &assocTestDialer{state: state, handshakeRep: 2}
		client := newAssocTestClient(dialer)
		if _, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53")); err == nil {
			t.Fatal("expected handshake failure")
		}
		if got := state.releases.Load(); got != 1 {
			t.Fatalf("release calls = %d, want 1", got)
		}
		if created := dialer.connections(); len(created) != 1 || created[0].closes.Load() == 0 {
			t.Fatalf("handshake failure must close its control socket: %+v", created)
		}
		if len(dialer.calls()) != 1 {
			t.Fatalf("dials after handshake failure = %+v, want only TCP", dialer.calls())
		}
	})

	t.Run("udp_relay_dial_failure", func(t *testing.T) {
		state := &assocTestScope{}
		udpErr := errors.New("udp refused")
		dialer := &assocTestDialer{state: state, udpErr: udpErr}
		client := newAssocTestClient(dialer)
		_, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53"))
		if !errors.Is(err, udpErr) {
			t.Fatalf("error = %v, want %v", err, udpErr)
		}
		if got := state.releases.Load(); got != 1 {
			t.Fatalf("release calls = %d, want 1", got)
		}
		if created := dialer.connections(); len(created) != 1 || created[0].closes.Load() == 0 {
			t.Fatalf("UDP relay dial failure must close its control socket: %+v", created)
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		state := &assocTestScope{}
		hold := make(chan struct{})
		defer close(hold)
		dialer := &assocTestDialer{state: state, holdTCP: hold}
		client := newAssocTestClient(dialer)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := client.DialContext(ctx, N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53"))
			done <- err
		}()
		for {
			if len(dialer.calls()) > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancelled association did not return")
		}
		if got := state.releases.Load(); got != 1 {
			t.Fatalf("release calls = %d, want 1", got)
		}
	})
}

// assocTestWrappedDialer hides the association surface while exposing the upstream
// dialer through Upstream, matching the kernel's resolveDialer/relay wrappers.
type assocTestWrappedDialer struct {
	dialer N.Dialer
}

func (d *assocTestWrappedDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return d.dialer.DialContext(ctx, network, destination)
}

func (d *assocTestWrappedDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return d.dialer.ListenPacket(ctx, destination)
}

func (d *assocTestWrappedDialer) Upstream() any { return d.dialer }

func TestClientAssociationScopeReachesWrappedDialer(t *testing.T) {
	state := &assocTestScope{}
	base := &assocTestDialer{state: state}
	client := newAssocTestClient(&assocTestWrappedDialer{dialer: base})
	conn, err := client.DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr("1.1.1.1:53"))
	if err != nil {
		t.Fatalf("DialContext(UDP) through wrapper: %v", err)
	}
	if got := state.releases.Load(); got != 0 {
		t.Fatalf("release before Close = %d, want 0", got)
	}
	if err = conn.Close(); err != nil {
		t.Fatalf("Close packet connection: %v", err)
	}
	if state.begins.Load() != 1 || state.releases.Load() != 1 {
		t.Fatalf("Begin/Release = %d/%d, want 1/1", state.begins.Load(), state.releases.Load())
	}
	for _, call := range base.calls() {
		if call.associationID != state {
			t.Fatalf("wrapped dial lost association context: %+v", call)
		}
	}
}
