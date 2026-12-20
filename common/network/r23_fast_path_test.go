package network

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
)

type r23DirectParallelDialer struct {
	conn  net.Conn
	err   error
	calls int
}

func (d *r23DirectParallelDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("DialContext must not be called by DialSerial when the dialer is a ParallelDialer")
}

func (d *r23DirectParallelDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("ListenPacket must not be called by DialSerial")
}

func (d *r23DirectParallelDialer) DialParallel(context.Context, string, M.Socksaddr, []netip.Addr) (net.Conn, error) {
	d.calls++
	return d.conn, d.err
}

// TestAuditR23DialParallelSingleAddressClosesConnWithError is the review
// counterexample: the one-address fast path returned (conn, err) verbatim and
// bypassed the close-on-error policy used by the multi-address result loop.
func TestAuditR23DialParallelSingleAddressClosesConnWithError(t *testing.T) {
	conn := &auditTrackedConn{}
	injected := errors.New("injected single-address dial error")
	dialer := &auditScriptDialer{}
	dialer.dial = func(context.Context, string, M.Socksaddr, int) (net.Conn, error) {
		return conn, injected
	}
	got, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(),
		[]netip.Addr{netip.MustParseAddr("192.0.2.1")}, false, 0)
	if !errors.Is(err, injected) {
		t.Fatalf("DialParallel error = %v, want injected error", err)
	}
	if got != nil {
		t.Fatalf("DialParallel returned a non-nil conn alongside the dial error: %T", got)
	}
	if !conn.closed.Load() {
		t.Fatal("connection returned alongside a dial error by the single-address DialParallel path was not closed")
	}
}

// TestAuditR23DialParallelSingleAddressSuccessLive guards the normal fast path:
// a successful dial still returns the live connection untouched.
func TestAuditR23DialParallelSingleAddressSuccessLive(t *testing.T) {
	conn := &auditTrackedConn{}
	dialer := &auditScriptDialer{}
	dialer.dial = func(context.Context, string, M.Socksaddr, int) (net.Conn, error) {
		return conn, nil
	}
	got, err := DialParallel(context.Background(), dialer, "tcp", auditDestination(),
		[]netip.Addr{netip.MustParseAddr("192.0.2.1")}, false, 0)
	if err != nil || got != conn {
		t.Fatalf("DialParallel = %v, %v; want the live connection, nil", got, err)
	}
	if conn.closed.Load() {
		t.Fatal("successful single-address connection was closed")
	}
	_ = got.Close()
}

// TestAuditR23DialSerialDelegateClosesConnWithError covers the delegate path:
// DialSerial returned a ParallelDialer's (conn, err) verbatim before reaching
// any loop-level cleanup.
func TestAuditR23DialSerialDelegateClosesConnWithError(t *testing.T) {
	conn := &auditTrackedConn{}
	injected := errors.New("injected parallel delegate dial error")
	dialer := &r23DirectParallelDialer{conn: conn, err: injected}
	got, err := DialSerial(context.Background(), dialer, "tcp", auditDestination(), auditAddresses()[:2])
	if !errors.Is(err, injected) {
		t.Fatalf("DialSerial error = %v, want injected error", err)
	}
	if got != nil {
		t.Fatalf("DialSerial returned a non-nil conn alongside the dial error: %T", got)
	}
	if !conn.closed.Load() {
		t.Fatal("connection returned alongside a dial error by the DialSerial delegate path was not closed")
	}
	if dialer.calls != 1 {
		t.Fatalf("delegate called %d times, want 1", dialer.calls)
	}
}

// TestAuditR23DialSerialDelegateSuccessLive guards the delegate success path.
func TestAuditR23DialSerialDelegateSuccessLive(t *testing.T) {
	conn := &auditTrackedConn{}
	dialer := &r23DirectParallelDialer{conn: conn}
	got, err := DialSerial(context.Background(), dialer, "tcp", auditDestination(), auditAddresses()[:2])
	if err != nil || got != conn {
		t.Fatalf("DialSerial = %v, %v; want the live connection, nil", got, err)
	}
	if conn.closed.Load() {
		t.Fatal("successful delegated connection was closed")
	}
	_ = got.Close()
}

// TestAuditR23DialSerialDelegatedSingleAddressClosesConn exercises the composed
// path: DialSerial -> ParallelDialer.DialParallel -> DialParallel single address.
func TestAuditR23DialSerialDelegatedSingleAddressClosesConn(t *testing.T) {
	conn := &auditTrackedConn{}
	injected := errors.New("injected composed dial error")
	script := &auditScriptDialer{}
	script.dial = func(context.Context, string, M.Socksaddr, int) (net.Conn, error) {
		return conn, injected
	}
	dialer := &auditParallelDialer{auditScriptDialer: script}
	got, err := DialSerial(context.Background(), dialer, "tcp", auditDestination(),
		[]netip.Addr{netip.MustParseAddr("192.0.2.1")})
	if !errors.Is(err, injected) {
		t.Fatalf("DialSerial error = %v, want injected error", err)
	}
	if got != nil {
		t.Fatalf("DialSerial returned a non-nil conn alongside the dial error: %T", got)
	}
	if !conn.closed.Load() {
		t.Fatal("connection returned alongside a dial error by the composed delegate+fast path was not closed")
	}
	if dialer.parallel.Load() != 1 {
		t.Fatalf("ParallelDialer called %d times, want 1", dialer.parallel.Load())
	}
}
