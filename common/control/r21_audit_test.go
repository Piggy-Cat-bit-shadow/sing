package control_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing/common/control"
)

type fakeRawConn struct {
	controlErr error
	blockErr   error
	fd         uintptr
	calls      atomic.Int32
}

func (c *fakeRawConn) Control(block func(fd uintptr)) error {
	c.calls.Add(1)
	block(c.fd)
	return c.controlErr
}
func (c *fakeRawConn) Read(func(fd uintptr) (done bool)) error  { return nil }
func (c *fakeRawConn) Write(func(fd uintptr) (done bool)) error { return nil }

// TestAuditControlRawAndAppend covers the error propagation helpers and the
// ordering/nil contracts of Append.
func TestAuditControlRawAndAppend(t *testing.T) {
	raw := &fakeRawConn{fd: 42}
	var seen uintptr
	if err := control.Raw(raw, func(fd uintptr) error {
		seen = fd
		return nil
	}); err != nil {
		t.Fatalf("Raw: %v", err)
	}
	if seen != 42 || raw.calls.Load() != 1 {
		t.Fatalf("callback saw fd %d calls %d", seen, raw.calls.Load())
	}
	if err := control.Raw(raw, func(fd uintptr) error { return errors.New("block boom") }); err == nil || !strings.Contains(err.Error(), "block boom") {
		t.Fatalf("Raw block error = %v", err)
	}
	raw.controlErr = errors.New("control boom")
	if err := control.Raw(raw, func(fd uintptr) error { return nil }); err == nil || !strings.Contains(err.Error(), "control boom") {
		t.Fatalf("Raw control error = %v", err)
	}
	if err := control.Raw(raw, func(fd uintptr) error { return errors.New("block boom") }); err == nil || !strings.Contains(err.Error(), "block boom") || !strings.Contains(err.Error(), "control boom") {
		t.Fatalf("Raw combined error = %v", err)
	}
	raw.controlErr = nil
	value, err := control.Raw0[int](raw, func(fd uintptr) (int, error) { return 7, nil })
	if err != nil || value != 7 {
		t.Fatalf("Raw0 = %d, %v", value, err)
	}
	value, err = control.Raw0[int](raw, func(fd uintptr) (int, error) { return 9, errors.New("value boom") })
	if err == nil || value != 9 || !strings.Contains(err.Error(), "value boom") {
		t.Fatalf("Raw0 error = %d, %v", value, err)
	}

	var order []string
	old := func(string, string, syscall.RawConn) error { order = append(order, "old"); return nil }
	newFunc := func(string, string, syscall.RawConn) error { order = append(order, "new"); return nil }
	if err := control.Append(old, newFunc)("tcp", "127.0.0.1:1", nil); err != nil || strings.Join(order, ",") != "old,new" {
		t.Fatalf("Append order = %v err=%v", order, err)
	}
	order = nil
	oldFail := func(string, string, syscall.RawConn) error {
		order = append(order, "old")
		return errors.New("old fail")
	}
	if err := control.Append(oldFail, newFunc)("tcp", "127.0.0.1:1", nil); err == nil || strings.Join(order, ",") != "old" {
		t.Fatalf("failing old must short-circuit: %v", order)
	}
	if control.Append(nil, nil) != nil {
		t.Fatal("Append(nil,nil) should be nil")
	}
	onlyOld := control.Append(old, nil)
	if onlyOld == nil {
		t.Fatal("Append(old,nil) lost old")
	}
	onlyNew := control.Append(nil, newFunc)
	if onlyNew == nil {
		t.Fatal("Append(nil,new) lost new")
	}
}

// TestAuditBindToInterfaceVirtualSkip tests the early return for virtual
// destinations without needing a raw socket, and the empty interface guard.
func TestAuditBindToInterfaceVirtualSkip(t *testing.T) {
	if err := control.BindToInterface0(nil, nil, "tcp", "127.0.0.1:80", "iface", 5, false); err != nil {
		t.Fatalf("virtual IPv4 destination was not skipped: %v", err)
	}
	if err := control.BindToInterface0(nil, nil, "tcp", "[::1]:80", "iface", 5, false); err != nil {
		t.Fatalf("virtual IPv6 destination was not skipped: %v", err)
	}
	if err := control.BindToInterface0(nil, nil, "tcp", "192.0.2.1:80", "", -1, false); err == nil {
		t.Fatal("missing interface name and index must fail")
	}
}

// TestAuditSocketControlsOnRealSocket applies the Windows socket control functions
// through net.ListenConfig to a real IPv4 UDP socket.
func TestAuditSocketControlsOnRealSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := net.ListenConfig{
		Control: control.Append(
			control.Append(control.ReuseAddr(), control.UDPSocketBuffer(1<<20)),
			control.Append(control.DisableUDPNetReset(), control.DisableUDPFragment()),
		),
	}
	pc, err := cfg.ListenPacket(ctx, "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket with controls: %v", err)
	}
	defer pc.Close()

	udpConn, ok := pc.(*net.UDPConn)
	if !ok {
		t.Fatalf("packet conn type = %T", pc)
	}
	var fd uintptr
	if err = control.Conn(udpConn, func(fdValue uintptr) error {
		fd = fdValue
		return nil
	}); err != nil {
		t.Fatalf("control.Conn: %v", err)
	}
	if fd == 0 {
		t.Fatal("control.Conn handed a zero fd")
	}
	value, err := control.Conn0[int](udpConn, func(fd uintptr) (int, error) { return int(fd), nil })
	if err != nil || value != int(fd) {
		t.Fatalf("Conn0 = %d, %v (want %d)", value, err, fd)
	}

	// Reapply enable-fragment to make sure the enable direction is callable too,
	// and unbind on a concrete family.
	cfg2 := net.ListenConfig{Control: control.Append(control.EnableUDPFragment(), control.UnbindFromInterface())}
	pc2, err := cfg2.ListenPacket(ctx, "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("enable/unbind controls: %v", err)
	}
	_ = pc2.Close()

	// Non-UDP networks are a no-op for the fragment controls.
	if err = control.DisableUDPFragment()("tcp", "192.0.2.1:80", nil); err != nil {
		t.Fatalf("DisableUDPFragment on tcp: %v", err)
	}
	if err = control.EnableUDPFragment()("tcp", "192.0.2.1:80", nil); err != nil {
		t.Fatalf("EnableUDPFragment on tcp: %v", err)
	}
}

// TestAuditDefaultInterfaceFinder covers lookup, synthetic updates, callback
// register/unregister and concurrent readers/updaters.
func TestAuditDefaultInterfaceFinder(t *testing.T) {
	finder := control.NewDefaultInterfaceFinder()
	if err := finder.Update(); err != nil {
		t.Fatalf("Update: %v", err)
	}
	interfaces := finder.Interfaces()
	if len(interfaces) == 0 {
		t.Fatal("no interfaces reported")
	}
	first := interfaces[0]
	byName, err := finder.ByName(first.Name)
	if err != nil || byName.Index != first.Index {
		t.Fatalf("ByName(%q) = %v, %v", first.Name, byName, err)
	}
	byIndex, err := finder.ByIndex(first.Index)
	if err != nil || byIndex.Name != first.Name {
		t.Fatalf("ByIndex(%d) = %v, %v", first.Index, byIndex, err)
	}
	if _, err = finder.ByName("r21-no-such-interface"); err == nil {
		t.Fatal("unknown interface did not return an error")
	}
	if !first.Equals(first) {
		t.Fatal("Interface.Equals is not reflexive")
	}
	roundTrip, err := control.InterfaceFromNet(first.NetInterface())
	if err != nil || !roundTrip.Equals(first) {
		t.Fatalf("NetInterface/InterfaceFromNet round trip = %v, %v", roundTrip, err)
	}

	var callbackCalls atomic.Int32
	synthetic := []control.Interface{{Name: "synthetic0", Index: 65000, MTU: 1500}}
	var element = finder.RegisterInterfaceUpdateCallback(func(updated []control.Interface) {
		callbackCalls.Add(1)
		if len(updated) == 1 && updated[0].Name == "synthetic0" {
			// expected update
		}
	})
	finder.UpdateInterfaces(synthetic)
	if callbackCalls.Load() != 1 {
		t.Fatalf("callback calls = %d, want 1", callbackCalls.Load())
	}
	if got, err := finder.ByName("synthetic0"); err != nil || got.Index != 65000 {
		t.Fatalf("synthetic ByName = %v, %v", got, err)
	}
	finder.UnregisterInterfaceUpdateCallback(element)
	finder.UpdateInterfaces([]control.Interface{{Name: "synthetic1", Index: 65001}})
	if callbackCalls.Load() != 1 {
		t.Fatalf("unregistered callback still ran: %d", callbackCalls.Load())
	}

	// Concurrent readers and updaters: the finder has separate access/callback
	// locks and must stay race-free and never deadlock.
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for step := 0; step < 100; step++ {
				name := "concurrent" + string(rune('0'+worker))
				finder.UpdateInterfaces([]control.Interface{{Name: name, Index: 70000 + worker}})
				_ = finder.Interfaces()
				_, _ = finder.ByName(name)
				_, _ = finder.ByIndex(70000 + worker)
				if step%10 == 0 {
					registered := finder.RegisterInterfaceUpdateCallback(func([]control.Interface) {})
					finder.UnregisterInterfaceUpdateCallback(registered)
				}
			}
		}()
	}
	wg.Wait()
	_ = finder.Update()
}

// TestAuditControlPlatformStubs records the non-Linux stub contracts on this host
// so the platform dispatch can be checked without pretending it exercises Linux.
func TestAuditControlPlatformStubs(t *testing.T) {
	if control.ProtectPath("/tmp/x") != nil {
		t.Log("ProtectPath is implemented on this platform")
	}
	if control.RoutingMark(1) != nil {
		t.Log("RoutingMark is implemented on this platform")
	}
	if _, err := control.GetOriginalDestination(&net.TCPConn{}); err == nil {
		t.Log("GetOriginalDestination implemented on this platform")
	}
	if control.TProxyWriteBack() != nil {
		t.Log("TProxyWriteBack implemented on this platform")
	}
	_ = control.IsUDPEOF(0)
	_ = netip.AddrPort{}
	_ = os.ErrInvalid
}
