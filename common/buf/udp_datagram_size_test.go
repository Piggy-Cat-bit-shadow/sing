package buf

import (
	"net"
	"testing"
	"time"
)

// M13 evidence. The candidate was "tier the per-UDP-session buffer down (the reference
// project used 4 KiB)". These tests record why this product cannot: the socket API
// truncates an oversized datagram irrecoverably, and the datagram size a UDP relay has to
// carry is not bounded by the tunnel MTU.
//
// The numbers come from code, not from the reference project:
//
//	legal UDP payload maximum      65535 - 8 - 20 = 65507 (IPv4), 65535 - 8 - 40 = 65487 (IPv6)
//	Network Extension TUN MTU      4064      (JiejieBox protocol/tun/inbound.go, 4096-32)
//	unfragmented datagram over it  4064 - 20 - 8 = 4036 (IPv4), 4064 - 40 - 8 = 4016 (IPv6)
//	pooled UDP packet buffer       UDPBufferSize = 16384 (buffer_standard.go), 8192 (with_low_memory)
//	Go stack TX fragmenter limit   65535 - 8 - 20 (sing-tun stack_go_udp.go:preparePacketHeader
//	                               and stack_go_udp_socket.go:GoUDPConn.transmit reject only
//	                               payloads above that, and fragment anything over the MTU)
//	Go stack RX reassembly limit   goReassemblyHeadroom + 65535 (sing-tun stack_go_engine.go)
//
// So a UDP relay reading from a host/remote socket has to be able to hold a datagram that is
// LARGER than the tunnel MTU: the tunnel fragments it. The MTU is not a bound on this read.
func TestUDPDatagramSizeArithmetic(t *testing.T) {
	const (
		ipv4Header      = 20
		ipv6Header      = 40
		udpHeader       = 8
		ipTotalLength   = 65535
		networkExtMTU   = 4064
		legalPayloadMax = ipTotalLength - udpHeader - ipv4Header
	)
	if legalPayloadMax != 65507 {
		t.Fatalf("legal IPv4 UDP payload = %d, want 65507", legalPayloadMax)
	}
	unfragmented4 := networkExtMTU - ipv4Header - udpHeader
	unfragmented6 := networkExtMTU - ipv6Header - udpHeader
	if unfragmented4 != 4036 || unfragmented6 != 4016 {
		t.Fatalf("unfragmented payloads = %d/%d, want 4036/4016", unfragmented4, unfragmented6)
	}
	// The pooled packet buffer is four times the MTU-sized datagram and still four times
	// short of a legal jumbo datagram. Neither direction is free:
	//   - sizing it by the MTU would truncate anything the TX path can fragment;
	//   - sizing it by the legal maximum would pin 64 KiB per in-flight packet.
	if UDPBufferSize <= unfragmented4 {
		t.Fatalf("UDPBufferSize %d does not even cover one unfragmented MTU datagram", UDPBufferSize)
	}
	if UDPBufferSize > legalPayloadMax {
		t.Fatalf("UDPBufferSize %d exceeds the legal maximum %d", UDPBufferSize, legalPayloadMax)
	}
	t.Logf("UDPBufferSize=%d legalPayloadMax=%d unfragmented(MTU %d)=%d/%d",
		UDPBufferSize, legalPayloadMax, networkExtMTU, unfragmented4, unfragmented6)

	packet := NewPacket()
	defer packet.Release()
	if packet.FreeLen() != UDPBufferSize {
		t.Fatalf("NewPacket FreeLen = %d, want %d", packet.FreeLen(), UDPBufferSize)
	}
	if packet.RawCap() != UDPBufferSize {
		t.Fatalf("NewPacket RawCap = %d, want the %d bucket", packet.RawCap(), UDPBufferSize)
	}
}

// TestSocketReadTruncatesOversizeDatagram is the measurement the tiering decision has to
// answer to: once a datagram is read into too small a buffer, the bytes are gone. There is
// no "notice the truncation and re-read" recovery, which is why a smaller tier cannot be
// applied to a path that reads straight from a socket.
//
// It is also the mutation guard: setting UDPBufferSize below 8 KiB turns the 8 KiB row red.
func TestSocketReadTruncatesOversizeDatagram(t *testing.T) {
	listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal("listen udp: ", err)
	}
	defer listener.Close()
	sender, err := net.DialUDP("udp", nil, listener.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal("dial udp: ", err)
	}
	defer sender.Close()

	cases := []struct {
		size       int
		wantIntact bool
	}{
		{size: 8 * 1024, wantIntact: true},
		{size: UDPBufferSize - 1, wantIntact: true},
		{size: UDPBufferSize, wantIntact: true},
		{size: UDPBufferSize + 1, wantIntact: false},
	}
	for _, testCase := range cases {
		payload := testPayload(testCase.size)
		if _, err = sender.Write(payload); err != nil {
			t.Fatalf("send %d B: %v", testCase.size, err)
		}
		buffer := NewPacket()
		if err = listener.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			buffer.Release()
			t.Fatal("set deadline: ", err)
		}
		n, _, readErr := buffer.ReadPacketFrom(listener)
		if readErr != nil {
			buffer.Release()
			if testCase.wantIntact {
				t.Fatalf("read %d B into a %d B buffer failed: %v", testCase.size, UDPBufferSize, readErr)
			}
			// A platform that reports an error instead of a short count discards the
			// datagram; either way it is not delivered.
			t.Logf("%d B into a %d B buffer: rejected by the platform (%v), datagram lost",
				testCase.size, UDPBufferSize, readErr)
			continue
		}
		delivered := buffer.Len()
		buffer.Release()
		if int(n) != delivered {
			t.Fatalf("ReadPacketFrom n = %d, buffer Len = %d", n, delivered)
		}
		if testCase.wantIntact {
			if delivered != testCase.size {
				t.Fatalf("%d B datagram delivered as %d B", testCase.size, delivered)
			}
			continue
		}
		if delivered == testCase.size {
			t.Fatalf("%d B datagram was delivered complete into a %d B buffer", testCase.size, UDPBufferSize)
		}
		t.Logf("%d B into a %d B buffer: TRUNCATED to %d B, remainder unrecoverable",
			testCase.size, UDPBufferSize, delivered)
	}
}
