//go:build windows

package winiphlpapi_test

import (
	"net"
	"net/netip"
	"syscall"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/winiphlpapi"
)

// TestAuditR23FindPidIPv6IgnoresZone feeds the kernel-table lookup a zoned
// loopback source, as SocksaddrFromNet/AddrPortFromNet can now produce after
// metadata preserves IPv6 zones. Kernel rows carry no zone, so equality must
// ignore it; before this change FindPid returned "process not found".
func TestAuditR23FindPidIPv6IgnoresZone(t *testing.T) {
	udpConn, err := net.Dial("udp", "[::1]:53")
	if err != nil {
		t.Fatal(err)
	}
	defer udpConn.Close()
	_, _ = udpConn.Write([]byte("test"))
	source := M.AddrPortFromNet(udpConn.LocalAddr())
	if !source.Addr().Is6() {
		t.Fatalf("expected IPv6 source, got %v", source)
	}
	zoned := netip.AddrPortFrom(source.Addr().WithZone("12"), source.Port())
	if zoned.Addr().Zone() != "12" {
		t.Fatalf("WithZone did not keep a zone on %v", source.Addr())
	}
	pid, err := winiphlpapi.FindPid(N.NetworkUDP, zoned, netip.AddrPort{})
	if err != nil {
		t.Fatalf("FindPid(UDP, zoned %v): %v", zoned, err)
	}
	if pid != uint32(syscall.Getpid()) {
		t.Fatalf("FindPid(UDP, zoned) = %d, want %d", pid, syscall.Getpid())
	}

	listener, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go listener.Accept()
	tcpConn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcpConn.Close()
	tcpSource := M.AddrPortFromNet(tcpConn.LocalAddr())
	tcpZoned := netip.AddrPortFrom(tcpSource.Addr().WithZone("12"), tcpSource.Port())
	pid, err = winiphlpapi.FindPid(N.NetworkTCP, tcpZoned, netip.AddrPort{})
	if err != nil {
		t.Fatalf("FindPid(TCP, zoned %v): %v", tcpZoned, err)
	}
	if pid != uint32(syscall.Getpid()) {
		t.Fatalf("FindPid(TCP, zoned) = %d, want %d", pid, syscall.Getpid())
	}
}
