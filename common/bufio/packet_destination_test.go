package bufio

import (
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// preservingPacketStub is a PacketConn (NOT a NetPacketConn): NewNetPacketConn must
// wrap it in FallbackPacketConn, whose ReadFrom started from a per-packet Socksaddr
// destination and used to throw its FQDN away at the UDPAddr() boundary.
type preservingPacketStub struct {
	N.PacketConn
	readDestination    M.Socksaddr
	readPayload        []byte
	writtenDestination M.Socksaddr
	writtenPayload     []byte
}

func (s *preservingPacketStub) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	_, _ = buffer.Write(s.readPayload)
	return s.readDestination, nil
}

func (s *preservingPacketStub) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	s.writtenDestination = destination
	s.writtenPayload = append([]byte(nil), buffer.Bytes()...)
	return nil
}

func (s *preservingPacketStub) Close() error                     { return nil }
func (s *preservingPacketStub) LocalAddr() net.Addr              { return &net.UDPAddr{} }
func (s *preservingPacketStub) SetDeadline(time.Time) error      { return nil }
func (s *preservingPacketStub) SetReadDeadline(time.Time) error  { return nil }
func (s *preservingPacketStub) SetWriteDeadline(time.Time) error { return nil }

func TestFallbackPacketConnReadFromPreservesDomain(t *testing.T) {
	destination := M.ParseSocksaddrHostPort("fallback-destination.example", 13001)
	stub := &preservingPacketStub{readDestination: destination, readPayload: []byte("payload")}
	conn := NewNetPacketConn(stub)
	p := make([]byte, 2048)
	n, addr, err := conn.ReadFrom(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(p[:n]) != "payload" {
		t.Fatalf("payload = %q", p[:n])
	}
	if got := M.SocksaddrFromNet(addr); got != destination {
		t.Fatalf("ReadFrom destination = %v (domain=%v), want %v", got, got.IsDomain(), destination)
	}
}

func TestNATPacketConnPreservesDomainOnReadAndWrite(t *testing.T) {
	origin := M.ParseSocksaddrHostPort("nat-origin.example", 13002)
	destination := M.ParseSocksaddrHostPort("nat-destination.example", 13002)
	stub := &preservingPacketStub{readDestination: origin}
	conn := NewNATPacketConn(NewNetPacketConn(stub), origin, destination)
	p := make([]byte, 2048)
	_, addr, err := conn.ReadFrom(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := M.SocksaddrFromNet(addr); got != destination {
		t.Fatalf("NAT ReadFrom destination = %v (domain=%v), want %v", got, got.IsDomain(), destination)
	}
	if _, err = conn.WriteTo([]byte("out"), destination); err != nil {
		t.Fatal(err)
	}
	if stub.writtenDestination != origin {
		t.Fatalf("NAT WriteTo destination = %v (domain=%v), want %v",
			stub.writtenDestination, stub.writtenDestination.IsDomain(), origin)
	}
}
