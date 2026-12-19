package uot

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio/deadline"
	"github.com/sagernet/sing/common/canceler"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var (
	uotFirstDomain   = M.ParseSocksaddrHostPort("first.example", 11001)
	uotSecondIP      = M.ParseSocksaddrHostPort("192.0.2.77", 11002)
	uotThirdDomain   = M.ParseSocksaddrHostPort("third.example", 11003)
	uotFirstPayload  = "first-payload"
	uotSecondPayload = "second-payload"
	uotThirdPayload  = "third-payload"
)

// encodeUOTDatagram builds one unconNECTed UoT datagram: destination address
// (uot.AddrParser), two-byte payload length, payload.
func encodeUOTDatagram(t *testing.T, destination M.Socksaddr, payload string) []byte {
	t.Helper()
	var frame bytes.Buffer
	if err := AddrParser.WriteAddrPort(&frame, destination); err != nil {
		t.Fatalf("encode destination: %v", err)
	}
	var length [2]byte
	binary.BigEndian.PutUint16(length[:], uint16(len(payload)))
	frame.Write(length[:])
	frame.WriteString(payload)
	return frame.Bytes()
}

func encodeUOTConnectedDatagram(payload string) []byte {
	frame := make([]byte, 2+len(payload))
	binary.BigEndian.PutUint16(frame, uint16(len(payload)))
	copy(frame[2:], payload)
	return frame
}

// newUOTStream returns a UoT connection reading from a net.Pipe whose other end
// receives the encoded frames. net.Pipe blocks until the reader consumes the
// bytes, which is what lets the deadline tests hold the next packet back.
func newUOTStream(t *testing.T, request Request, frames [][]byte) (*Conn, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	if len(frames) > 0 {
		data := bytes.Join(frames, nil)
		go func() {
			_, _ = server.Write(data)
		}()
	}
	return NewConn(client, request), server
}

type readThroughResult struct {
	destination M.Socksaddr
	payload     []byte
	n           int
	err         error
}

func readThrough(conn N.NetPacketConn, method string) readThroughResult {
	if method == "ReadPacket" {
		buffer := buf.NewSize(2048)
		destination, err := conn.ReadPacket(buffer)
		payload := append([]byte(nil), buffer.Bytes()...)
		n := buffer.Len()
		buffer.Release()
		return readThroughResult{destination: destination, payload: payload, n: n, err: err}
	}
	p := make([]byte, 2048)
	n, addr, err := conn.ReadFrom(p)
	var destination M.Socksaddr
	if err == nil {
		destination = M.SocksaddrFromNet(addr)
	}
	return readThroughResult{destination: destination, payload: append([]byte(nil), p[:n]...), n: n, err: err}
}

// TestUOTWrapperChainsPreserveEveryDestination is the cross-product the deadline
// commit missed: the armed and unarmed fallback readers, the always-piping packet
// reader and the raw UoT connection must all report the SAME per-packet destination
// for ReadPacket and ReadFrom. Two different FQDNs and an IP must survive in order;
// a conversion through UDPAddr() shows up as an empty FQDN (and a zero IP) for the
// FQDN packets.
func TestUOTWrapperChainsPreserveEveryDestination(t *testing.T) {
	type chainCase struct {
		name string
		wrap func(N.NetPacketConn) N.NetPacketConn
		arm  bool
	}
	chains := []chainCase{
		{"raw", func(conn N.NetPacketConn) N.NetPacketConn { return conn }, false},
		{"deadline", deadline.NewPacketConn, false},
		{"deadline-armed", deadline.NewPacketConn, true},
		{"fallback", deadline.NewFallbackPacketConn, false},
		{"fallback-armed", deadline.NewFallbackPacketConn, true},
	}
	modes := []struct {
		name       string
		connected  bool
		request    Request
		frames     [][]byte
		first      M.Socksaddr
		second     M.Socksaddr
		firstBody  string
		secondBody string
	}{
		{
			name:       "unconnected",
			request:    Request{},
			frames:     [][]byte{encodeUOTDatagram(t, uotFirstDomain, uotFirstPayload), encodeUOTDatagram(t, uotSecondIP, uotSecondPayload)},
			first:      uotFirstDomain,
			second:     uotSecondIP,
			firstBody:  uotFirstPayload,
			secondBody: uotSecondPayload,
		},
		{
			name:       "connected",
			connected:  true,
			request:    Request{IsConnect: true, Destination: uotThirdDomain},
			frames:     [][]byte{encodeUOTConnectedDatagram(uotFirstPayload), encodeUOTConnectedDatagram(uotSecondPayload)},
			first:      uotThirdDomain,
			second:     uotThirdDomain,
			firstBody:  uotFirstPayload,
			secondBody: uotSecondPayload,
		},
	}
	for _, mode := range modes {
		mode := mode
		for _, chain := range chains {
			chain := chain
			for _, method := range []string{"ReadPacket", "ReadFrom"} {
				method := method
				t.Run(mode.name+"/"+chain.name+"/"+method, func(t *testing.T) {
					uotConn, _ := newUOTStream(t, mode.request, mode.frames)
					conn := chain.wrap(uotConn)
					if chain.arm {
						if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
							t.Fatalf("SetReadDeadline: %v", err)
						}
						t.Cleanup(func() { _ = conn.SetReadDeadline(time.Time{}) })
					}
					first := readThrough(conn, method)
					if first.err != nil {
						t.Fatalf("first %s: %v", method, first.err)
					}
					if first.destination != mode.first {
						t.Fatalf("first %s destination = %v (domain=%v), want %v", method, first.destination, first.destination.IsDomain(), mode.first)
					}
					if string(first.payload) != mode.firstBody || first.n != len(mode.firstBody) {
						t.Fatalf("first %s payload = %q (n=%d), want %q", method, first.payload, first.n, mode.firstBody)
					}
					second := readThrough(conn, method)
					if second.err != nil {
						t.Fatalf("second %s: %v", method, second.err)
					}
					if second.destination != mode.second {
						t.Fatalf("second %s destination = %v (domain=%v), want %v", method, second.destination, second.destination.IsDomain(), mode.second)
					}
					if string(second.payload) != mode.secondBody || second.n != len(mode.secondBody) {
						t.Fatalf("second %s payload = %q (n=%d), want %q", method, second.payload, second.n, mode.secondBody)
					}
				})
			}
		}
	}
}

// TestFallbackDeadlineTimeoutThenNextPacket checks that expiring the deadline (which
// leaves the background pipe read owning the next packet) does not turn the next
// packet's destination into a UDPAddr or lose it.
func TestFallbackDeadlineTimeoutThenNextPacket(t *testing.T) {
	for _, method := range []string{"ReadPacket", "ReadFrom"} {
		method := method
		t.Run(method, func(t *testing.T) {
			uotConn, peer := newUOTStream(t, Request{}, nil)
			conn := deadline.NewFallbackPacketConn(uotConn)
			if err := conn.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			timeout := readThrough(conn, method)
			if !errors.Is(timeout.err, os.ErrDeadlineExceeded) {
				t.Fatalf("first %s error = %v, want os.ErrDeadlineExceeded", method, timeout.err)
			}
			if timeout.n != 0 || timeout.destination.IsValid() {
				t.Fatalf("timed out %s returned data: n=%d destination=%v", method, timeout.n, timeout.destination)
			}
			if err := conn.SetReadDeadline(time.Time{}); err != nil {
				t.Fatalf("clear deadline: %v", err)
			}
			data := append(encodeUOTDatagram(t, uotFirstDomain, uotFirstPayload),
				encodeUOTDatagram(t, uotSecondIP, uotSecondPayload)...)
			go func() {
				_, _ = peer.Write(data)
			}()
			first := readThrough(conn, method)
			if first.err != nil {
				t.Fatalf("first packet after timeout: %v", first.err)
			}
			if first.destination != uotFirstDomain || string(first.payload) != uotFirstPayload {
				t.Fatalf("first packet after timeout = (%v, %q), want (%v, %q)",
					first.destination, first.payload, uotFirstDomain, uotFirstPayload)
			}
			second := readThrough(conn, method)
			if second.err != nil {
				t.Fatalf("second packet after timeout: %v", second.err)
			}
			if second.destination != uotSecondIP || string(second.payload) != uotSecondPayload {
				t.Fatalf("second packet after timeout = (%v, %q), want (%v, %q)",
					second.destination, second.payload, uotSecondIP, uotSecondPayload)
			}
		})
	}
}

// TestCancelerWrappedUOTReadPacketPreservesDestinations is the production-shaped
// chain: the UoT packet connection, the deadline fallback reader, and the idle
// canceler wrapper that route/conn.go installs around UDP sessions.
func TestCancelerWrappedUOTReadPacketPreservesDestinations(t *testing.T) {
	uotConn, _ := newUOTStream(t, Request{}, [][]byte{
		encodeUOTDatagram(t, uotFirstDomain, uotFirstPayload),
		encodeUOTDatagram(t, uotThirdDomain, uotThirdPayload),
		encodeUOTDatagram(t, uotSecondIP, uotSecondPayload),
	})
	deadlineConn := deadline.NewFallbackPacketConn(uotConn)
	_, wrapped := canceler.NewPacketConn(context.Background(), deadlineConn, 5*time.Second)
	t.Cleanup(func() { _ = wrapped.Close() })

	check := func(index int, destination M.Socksaddr, payload string) {
		t.Helper()
		buffer := buf.NewSize(2048)
		got, err := wrapped.ReadPacket(buffer)
		if err != nil {
			t.Fatalf("packet %d: %v", index, err)
		}
		if got != destination || string(buffer.Bytes()) != payload {
			t.Fatalf("packet %d = (%v, %q), want (%v, %q)", index, got, buffer.Bytes(), destination, payload)
		}
		buffer.Release()
	}
	check(0, uotFirstDomain, uotFirstPayload)
	check(1, uotThirdDomain, uotThirdPayload)
	check(2, uotSecondIP, uotSecondPayload)
}
