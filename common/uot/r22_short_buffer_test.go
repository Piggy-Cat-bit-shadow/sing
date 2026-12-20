package uot

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func r22FramedPayload(payload string) []byte {
	frame := make([]byte, 2+len(payload))
	binary.BigEndian.PutUint16(frame, uint16(len(payload)))
	copy(frame[2:], payload)
	return frame
}

// TestAuditR22UOTShortReadBufferKeepsNextPacket reproduces the AnyTLS R11-F04-02
// probe: ReadFrom consumed the address/length header, returned io.ErrShortBuffer
// without consuming the payload, so the next read parsed payload bytes as a header
// and every following datagram was lost. The short read may drop its own datagram
// (net.PacketConn contract) but must leave the next frame aligned.
func TestAuditR22UOTShortReadBufferKeepsNextPacket(t *testing.T) {
	wire := append(r22FramedPayload("abcd"), r22FramedPayload("z")...)
	reader := bytes.NewReader(wire)
	conn := NewConn(&r21BytesConn{Reader: reader}, Request{IsConnect: true})

	small := make([]byte, 2)
	n, _, err := conn.ReadFrom(small)
	if n != 0 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short read = %d, %v; want 0, io.ErrShortBuffer", n, err)
	}
	if reader.Len() != len(r22FramedPayload("z")) {
		t.Fatalf("short read left %d bytes on the stream, want exactly the next frame (%d)", reader.Len(), len(r22FramedPayload("z")))
	}
	next := make([]byte, 16)
	n, _, err = conn.ReadFrom(next)
	if err != nil || n != 1 || string(next[:n]) != "z" {
		t.Fatalf("next packet after a short read = %d, %q, %v", n, next[:n], err)
	}
}

// TestAuditR22UOTShortReadBufferUnconnectedKeepsDestination covers the same drain
// with an unconnected (per-datagram address) frame: the second destination must
// survive after the first datagram is dropped for being too large for the buffer.
func TestAuditR22UOTShortReadBufferUnconnectedKeepsDestination(t *testing.T) {
	firstDestination := M.ParseSocksaddr("first.example:53")
	secondDestination := M.ParseSocksaddr("192.0.2.9:5353")
	var wire bytes.Buffer
	if err := AddrParser.WriteAddrPort(&wire, firstDestination); err != nil {
		t.Fatal(err)
	}
	wire.Write(r22FramedPayload("too-large-for-two"))
	if err := AddrParser.WriteAddrPort(&wire, secondDestination); err != nil {
		t.Fatal(err)
	}
	wire.Write(r22FramedPayload("ok"))

	reader := bytes.NewReader(wire.Bytes())
	conn := NewConn(&r21BytesConn{Reader: reader}, Request{})
	small := make([]byte, 2)
	if _, _, err := conn.ReadFrom(small); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short read error = %v, want io.ErrShortBuffer", err)
	}
	next := make([]byte, 16)
	n, addr, err := conn.ReadFrom(next)
	if err != nil || n != 2 || string(next[:n]) != "ok" {
		t.Fatalf("next unconnected packet = %d, %q, %v", n, next[:n], err)
	}
	if got := M.SocksaddrFromNet(addr); got != secondDestination {
		t.Fatalf("next unconnected destination = %v, want %v", got, secondDestination)
	}
}

// TestAuditR22UOTShortReadPacketBufferKeepsNextPacket covers the *buf.Buffer
// entry point, which had the same framing bug through Buffer.ReadFullFrom's
// capacity pre-check (it returns io.ErrShortBuffer without reading).
func TestAuditR22UOTShortReadPacketBufferKeepsNextPacket(t *testing.T) {
	wire := append(r22FramedPayload("abcd"), r22FramedPayload("z")...)
	conn := NewConn(&r21BytesConn{Reader: bytes.NewReader(wire)}, Request{IsConnect: true})
	small := buf.NewSize(2)
	if _, err := conn.ReadPacket(small); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short ReadPacket error = %v, want io.ErrShortBuffer", err)
	}
	small.Release()
	next := buf.NewSize(16)
	destination, err := conn.ReadPacket(next)
	if err != nil || string(next.Bytes()) != "z" {
		t.Fatalf("next ReadPacket = %q, %v", next.Bytes(), err)
	}
	if destination != (M.Socksaddr{}) {
		// connected requests use the request destination, which is empty here
		t.Fatalf("unexpected destination %v", destination)
	}
	next.Release()
}

// TestAuditR22UOTShortReadWaiterBufferKeepsNextPacket covers the read-waiter
// path: NewPacketBuffer is bounded by the configured MTU, so a larger framed
// datagram can also hit the short-buffer branch there. It must drain and leave
// the next frame readable too.
func TestAuditR22UOTShortReadWaiterBufferKeepsNextPacket(t *testing.T) {
	wire := append(r22FramedPayload("0123456789"), r22FramedPayload("z")...)
	conn := NewConn(&r21BytesConn{Reader: bytes.NewReader(wire)}, Request{IsConnect: true})
	conn.InitializeReadWaiter(N.ReadWaitOptions{MTU: 8})
	buffer, _, err := conn.WaitReadPacket()
	if !errors.Is(err, io.ErrShortBuffer) || buffer != nil {
		t.Fatalf("short WaitReadPacket = %v, %v; want nil, io.ErrShortBuffer", buffer, err)
	}
	buffer, _, err = conn.WaitReadPacket()
	if err != nil || buffer == nil || string(buffer.Bytes()) != "z" {
		t.Fatalf("next WaitReadPacket = %v, %v", buffer, err)
	}
	buffer.Release()
}
