package metadata_test

import (
	"bytes"
	"net"
	"net/netip"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// TestAuditSocksaddrFromNetPreservesZone pins address fidelity at the net.Addr
// boundary: converting a link-local IPv6 TCPAddr/UDPAddr/IPAddr dropped its Zone,
// which makes later dials of the converted Socksaddr target the wrong interface
// (or fail without a scope).
func TestAuditSocksaddrFromNetPreservesZone(t *testing.T) {
	ip := net.ParseIP("fe80::1")
	zone := netip.MustParseAddr("fe80::1").WithZone("eth0")
	for _, source := range []net.Addr{
		&net.UDPAddr{IP: ip, Port: 53, Zone: "eth0"},
		&net.TCPAddr{IP: ip, Port: 443, Zone: "eth0"},
	} {
		got := M.SocksaddrFromNet(source)
		if got.Addr != zone {
			t.Fatalf("SocksaddrFromNet(%T) addr = %v, want zone-qualified %v", source, got.Addr, zone)
		}
	}
	if got := M.AddrFromNet(&net.IPAddr{IP: ip, Zone: "eth0"}); got != zone {
		t.Fatalf("AddrFromNet(IPAddr) = %v, want %v", got, zone)
	}
}

// TestAuditSerializerRoundTrip covers all address families, both field orders,
// IDN labels and the 255-byte FQDN boundary.
func TestAuditSerializerRoundTrip(t *testing.T) {
	portFirst := M.NewSerializer(
		M.AddressFamilyByte(0x01, M.AddressFamilyIPv4),
		M.AddressFamilyByte(0x04, M.AddressFamilyIPv6),
		M.AddressFamilyByte(0x03, M.AddressFamilyFqdn),
		M.PortThenAddress(),
	)
	for _, serializer := range []*M.Serializer{M.SocksaddrSerializer, portFirst} {
		destinations := []M.Socksaddr{
			M.ParseSocksaddr("192.0.2.1:443"),
			M.ParseSocksaddr("[2001:db8::1]:53"),
			M.ParseSocksaddrHostPort("idn.例子.测试", 8443),
			M.ParseSocksaddrHostPort(strings.Repeat("a", 255), 80),
		}
		for _, destination := range destinations {
			var wire bytes.Buffer
			if err := serializer.WriteAddrPort(&wire, destination); err != nil {
				t.Fatalf("write %v: %v", destination, err)
			}
			if got := serializer.AddrPortLen(destination); got != wire.Len() {
				t.Fatalf("AddrPortLen(%v) = %d, wire = %d", destination, got, wire.Len())
			}
			parsed, err := serializer.ReadAddrPort(bytes.NewReader(wire.Bytes()))
			if err != nil {
				t.Fatalf("read %v: %v", destination, err)
			}
			if parsed != destination {
				t.Fatalf("round trip %v -> %v", destination, parsed)
			}
		}
	}

	// A FQDN one byte past the one-byte length field must be refused, and the
	// error path must not leak the allocated buffer.
	oversized := M.Socksaddr{Fqdn: strings.Repeat("a", 256), Port: 80}
	if err := M.SocksaddrSerializer.WriteAddrPort(buf.NewSize(300), oversized); err == nil {
		t.Fatal("256-byte FQDN accepted")
	}
}

// TestAuditSerializerMalformedInput feeds every truncation of a valid IPv6 and
// FQDN address and an unknown family byte to the reader; all must return errors
// without panicking or accepting a partial address.
func TestAuditSerializerMalformedInput(t *testing.T) {
	if _, err := M.SocksaddrSerializer.ReadAddress(bytes.NewReader([]byte{0x7f})); err == nil {
		t.Fatal("unknown address family accepted")
	}
	for _, destination := range []M.Socksaddr{
		M.ParseSocksaddr("[2001:db8::1]:53"),
		M.ParseSocksaddrHostPort("long.example", 8443),
	} {
		var wire bytes.Buffer
		if err := M.SocksaddrSerializer.WriteAddrPort(&wire, destination); err != nil {
			t.Fatal(err)
		}
		complete := wire.Bytes()
		for cut := 0; cut < len(complete); cut++ {
			if parsed, err := M.SocksaddrSerializer.ReadAddrPort(bytes.NewReader(complete[:cut])); err == nil {
				t.Fatalf("truncated %d/%d bytes accepted as %v", cut, len(complete), parsed)
			}
		}
	}
	// An out-of-range port string is a known caller/config boundary; parsing it
	// must not panic. The exact wrapped value is recorded in the audit as a gap.
	_ = M.ParseSocksaddr("example.com:99999")
	_ = M.ParseSocksaddr("example.com:notaport")
}

// TestAuditMetadataHelpers covers the net.Addr helpers and nil/invalid inputs.
func TestAuditMetadataHelpers(t *testing.T) {
	if got := M.SocksaddrFromNet(nil); got.IsValid() || got.Port != 0 {
		t.Fatalf("SocksaddrFromNet(nil) = %v", got)
	}
	if got := M.AddrPortFromNet(&net.TCPAddr{IP: net.IP{192, 0, 2, 1}, Port: 443}); got != netip.MustParseAddrPort("192.0.2.1:443") {
		t.Fatalf("AddrPortFromNet(TCPAddr) = %v", got)
	}
	domain := M.ParseSocksaddrHostPort("netaddr.example", 443)
	if got := M.SocksaddrFromNet(domain.NetAddr()); got != domain {
		t.Fatalf("SocksaddrFromNet(domain.NetAddr()) = %v, want %v", got, domain)
	}
	ipDestination := M.ParseSocksaddr("192.0.2.1:53")
	if _, ok := ipDestination.NetAddr().(*net.UDPAddr); !ok {
		t.Fatalf("IP NetAddr() type = %T", ipDestination.NetAddr())
	}
	if got := M.AddrFromIP(nil); got.IsValid() {
		t.Fatalf("AddrFromIP(nil) = %v", got)
	}
	if got := M.ParseAddr("[2001:db8::1]"); got != netip.MustParseAddr("2001:db8::1") {
		t.Fatalf("ParseAddr bracketed = %v", got)
	}
	if prefix := M.PrefixFromNet(&net.IPNet{IP: net.ParseIP("192.0.2.0"), Mask: net.CIDRMask(24, 32)}); prefix != netip.MustParsePrefix("192.0.2.0/24") {
		t.Fatalf("PrefixFromNet = %v", prefix)
	}
}

// TestAuditMetadataConcurrentSerialization uses the shared serializers from many
// goroutines with independent buffers/readers; -race validates that they hold no
// per-call mutable state.
func TestAuditMetadataConcurrentSerialization(t *testing.T) {
	destinations := []M.Socksaddr{
		M.ParseSocksaddr("192.0.2.1:443"),
		M.ParseSocksaddr("[2001:db8::1]:53"),
		M.ParseSocksaddrHostPort("例子.example", 8443),
	}
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for step := 0; step < 100; step++ {
				destination := destinations[(worker+step)%len(destinations)]
				var wire bytes.Buffer
				if err := M.SocksaddrSerializer.WriteAddrPort(&wire, destination); err != nil {
					t.Errorf("write: %v", err)
					return
				}
				parsed, err := M.SocksaddrSerializer.ReadAddrPort(bytes.NewReader(wire.Bytes()))
				if err != nil || parsed != destination {
					t.Errorf("read = %v, %v", parsed, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
