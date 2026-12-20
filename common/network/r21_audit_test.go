package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type auditTrackedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *auditTrackedConn) Close() error {
	c.closed.Store(true)
	return nil
}

type auditScriptDialer struct {
	mu       sync.Mutex
	calls    int
	dial     func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error)
	listen   func(ctx context.Context, destination M.Socksaddr, call int) (net.PacketConn, error)
	parallel atomic.Int32
}

func (d *auditScriptDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.mu.Lock()
	d.calls++
	call := d.calls
	d.mu.Unlock()
	if d.dial == nil {
		return nil, errors.New("no dial script")
	}
	return d.dial(ctx, network, destination, call)
}

func (d *auditScriptDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	d.mu.Lock()
	d.calls++
	call := d.calls
	d.mu.Unlock()
	if d.listen == nil {
		return nil, errors.New("no listen script")
	}
	return d.listen(ctx, destination, call)
}

func (d *auditScriptDialer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

type auditParallelDialer struct {
	*auditScriptDialer
}

func (d *auditParallelDialer) DialParallel(ctx context.Context, network string, destination M.Socksaddr, destinationAddresses []netip.Addr) (net.Conn, error) {
	d.parallel.Add(1)
	return DialParallel(ctx, d.auditScriptDialer, network, destination, destinationAddresses, false, time.Millisecond)
}

func auditDestination() M.Socksaddr {
	return M.ParseSocksaddr("192.0.2.1:443")
}

func auditAddresses() []netip.Addr {
	return []netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("192.0.2.3")}
}

// TestAuditDialDegenerateAndErrorAggregation covers zero/one address handling,
// immediate fallback on failure, and error aggregation across every attempt.
func TestAuditDialDegenerateAndErrorAggregation(t *testing.T) {
	dialer := &auditScriptDialer{}
	dialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		return nil, fmt.Errorf("fail-%d-%v", call, destination.Addr)
	}
	if _, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), nil, false, 0); err == nil {
		t.Fatal("zero addresses did not fail")
	}
	if dialer.callCount() != 0 {
		t.Fatalf("zero-address DialParallel made %d calls", dialer.callCount())
	}
	// One address dials directly: a long fallback delay must not matter at all.
	start := time.Now()
	if _, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), []netip.Addr{netip.MustParseAddr("192.0.2.1")}, false, time.Hour); err == nil {
		t.Fatal("single failing address did not fail")
	}
	if time.Since(start) > time.Second || dialer.callCount() != 1 {
		t.Fatalf("single address took %v calls=%d", time.Since(start), dialer.callCount())
	}
	_, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), auditAddresses(), false, time.Millisecond)
	if err == nil {
		t.Fatal("all failing addresses returned success")
	}
	for _, address := range auditAddresses() {
		if !strings.Contains(err.Error(), address.String()) {
			t.Fatalf("error %q lost address %v", err, address)
		}
	}
	if dialer.callCount() != 4 {
		t.Fatalf("calls = %d, want 4", dialer.callCount())
	}

	// DialSerial over a ParallelDialer delegates empty and non-empty lists to
	// DialParallel and never dials empty input.
	parallel := &auditParallelDialer{dialer}
	if _, err = DialSerial(context.Background(), parallel, "tcp", auditDestination(), nil); err == nil {
		t.Fatal("DialSerial with zero addresses did not fail")
	}
	if parallel.parallel.Load() != 0 {
		t.Fatal("empty DialSerial reached DialParallel")
	}
	serialDialer := &auditScriptDialer{}
	serialDialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		if call == 1 {
			return nil, errors.New("first attempt failed")
		}
		return &auditTrackedConn{}, nil
	}
	conn, err := DialSerial(context.Background(), serialDialer, "tcp", auditDestination(), []netip.Addr{
		netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2"),
	})
	if err != nil || conn == nil || serialDialer.callCount() != 2 {
		t.Fatalf("DialSerial = %v, %v calls=%d", conn, err, serialDialer.callCount())
	}
	_ = conn.Close()
}

// TestAuditListenSerialRetries checks ListenSerial tries later addresses and
// returns the address that actually succeeded.
func TestAuditListenSerialRetries(t *testing.T) {
	var opened net.PacketConn
	dialer := &auditScriptDialer{}
	dialer.listen = func(ctx context.Context, destination M.Socksaddr, call int) (net.PacketConn, error) {
		if call == 1 {
			return nil, errors.New("bind failed")
		}
		var err error
		opened, err = net.ListenPacket("udp", "127.0.0.1:0")
		return opened, err
	}
	addresses := []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("127.0.0.2")}
	conn, address, err := ListenSerial(context.Background(), dialer, auditDestination(), addresses)
	if err != nil {
		t.Fatalf("ListenSerial: %v", err)
	}
	defer conn.Close()
	if address != addresses[1] {
		t.Fatalf("returned address = %v, want %v", address, addresses[1])
	}
	if dialer.callCount() != 2 {
		t.Fatalf("calls = %d, want 2", dialer.callCount())
	}
}

// TestAuditDialParallelCancelsLoserContext checks that returning the winner
// cancels the losing attempt's context, and that the winner is left open.
func TestAuditDialParallelCancelsLoserContext(t *testing.T) {
	winner := &auditTrackedConn{}
	firstStarted := make(chan struct{})
	firstCanceled := make(chan struct{})
	dialer := &auditScriptDialer{}
	dialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		if call == 1 {
			close(firstStarted)
			<-ctx.Done()
			close(firstCanceled)
			return nil, ctx.Err()
		}
		<-firstStarted
		return winner, nil
	}
	conn, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), auditAddresses()[:2], false, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("DialParallel: %v", err)
	}
	if conn != winner {
		t.Fatalf("returned %p, want the fast winner %p", conn, winner)
	}
	if winner.closed.Load() {
		t.Fatal("winning connection was closed")
	}
	select {
	case <-firstCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("losing attempt context was not cancelled after the winner returned")
	}
	_ = winner.Close()
}

// TestAuditDialParallelClosesConnReturnedWithError is the failure-path ownership
// probe: a dialer that reports both a connection and an error used to have that
// connection dropped inside DialParallel/DialSerial without closing it.
func TestAuditDialParallelClosesConnReturnedWithError(t *testing.T) {
	loser := &auditTrackedConn{}
	dialer := &auditScriptDialer{}
	dialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		if call == 1 {
			return loser, errors.New("handshake failed")
		}
		return nil, errors.New("second failed")
	}
	if _, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), auditAddresses()[:2], false, 10*time.Millisecond); err == nil {
		t.Fatal("DialParallel returned success despite errors")
	}
	if !loser.closed.Load() {
		t.Fatal("connection returned alongside an error was leaked by DialParallel")
	}

	serialLoser := &auditTrackedConn{}
	serialDialer := &auditScriptDialer{}
	serialDialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		return serialLoser, errors.New("serial handshake failed")
	}
	if _, err := DialSerial(context.Background(), serialDialer, "tcp", auditDestination(), auditAddresses()[:2]); err == nil {
		t.Fatal("DialSerial returned success despite errors")
	}
	if !serialLoser.closed.Load() {
		t.Fatal("connection returned alongside an error was leaked by DialSerial")
	}
}

// TestAuditDialParallelConcurrent dials from many goroutines with distinct
// connections and checks every call gets its own live winner.
func TestAuditDialParallelConcurrent(t *testing.T) {
	var created atomic.Int32
	dialer := &auditScriptDialer{}
	dialer.dial = func(ctx context.Context, network string, destination M.Socksaddr, call int) (net.Conn, error) {
		created.Add(1)
		return &auditTrackedConn{}, nil
	}
	const goroutines = 32
	conns := make(chan net.Conn, goroutines)
	var wg sync.WaitGroup
	for worker := 0; worker < goroutines; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(), auditAddresses()[:2], false, time.Hour)
			if err != nil || conn == nil {
				t.Errorf("DialParallel = %v, %v", conn, err)
				return
			}
			conns <- conn
		}()
	}
	wg.Wait()
	close(conns)
	seen := make(map[net.Conn]bool)
	for conn := range conns {
		if seen[conn] {
			t.Fatal("same connection returned to two callers")
		}
		seen[conn] = true
		if conn.(*auditTrackedConn).closed.Load() {
			t.Fatal("winning connection was closed")
		}
		_ = conn.Close()
	}
	if len(seen) != goroutines {
		t.Fatalf("got %d distinct winners, want %d", len(seen), goroutines)
	}
}
