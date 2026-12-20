package deadline

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type round25BlockingPacketReader struct {
	started     chan struct{}
	release     chan struct{}
	payload     []byte
	destination M.Socksaddr
}

func (r *round25BlockingPacketReader) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	select {
	case <-r.started:
	default:
		close(r.started)
	}
	<-r.release
	_, err := buffer.Write(r.payload)
	return r.destination, err
}

func (r *round25BlockingPacketReader) ReadFrom(p []byte) (int, net.Addr, error) {
	<-r.release
	return copy(p, r.payload), r.destination, nil
}

func (r *round25BlockingPacketReader) SetReadDeadline(time.Time) error { return nil }

// TestRound25PacketReaderDoesNotSplitCachedDatagram pins the packet boundary of
// pipeReturnFromBuffer. A timed-out ReadPacket leaves a completed pipeReadFrom
// result buffered with the buffer size of the original caller. The next caller
// may pass a smaller buffer. The old code wrote as much as fit, pushed the
// remaining bytes back as if they were another datagram, and returned nil:
// one 10-byte datagram came back as three "packets" (4+4+2) with the same
// destination. A datagram must instead fit whole or yield io.ErrShortBuffer
// without consuming it, so a larger retry still returns the full datagram once.
func TestRound25PacketReaderDoesNotSplitCachedDatagram(t *testing.T) {
	destination := M.ParseSocksaddrHostPort("datagram.example", 5353)
	payload := []byte("0123456789")
	fake := &round25BlockingPacketReader{
		started:     make(chan struct{}),
		release:     make(chan struct{}),
		payload:     payload,
		destination: destination,
	}
	reader := NewPacketReader(fake).(*packetReader)
	if err := reader.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	large := buf.NewSize(len(payload))
	_, err := reader.ReadPacket(large)
	large.Release()
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("first ReadPacket error = %v, want deadline exceeded", err)
	}
	select {
	case <-fake.started:
	case <-time.After(time.Second):
		t.Fatal("pipe read did not start")
	}
	close(fake.release)
	deadline := time.Now().Add(time.Second)
	for len(reader.result) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("completed datagram never reached the result channel")
		}
		time.Sleep(time.Millisecond)
	}
	if err = reader.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}

	small := buf.NewSize(4)
	gotDestination, err := reader.ReadPacket(small)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("small ReadPacket error = %v (destination=%v, bytes=%q), want io.ErrShortBuffer",
			err, gotDestination, small.Bytes())
	}
	if small.Len() != 0 {
		t.Fatalf("short ReadPacket wrote %q into the caller buffer instead of rejecting the datagram", small.Bytes())
	}
	small.Release()

	full := buf.NewSize(len(payload))
	defer full.Release()
	gotDestination, err = reader.ReadPacket(full)
	if err != nil {
		t.Fatalf("retry ReadPacket with large buffer: %v", err)
	}
	if gotDestination != destination {
		t.Fatalf("retry destination = %v, want %v", gotDestination, destination)
	}
	if string(full.Bytes()) != string(payload) {
		t.Fatalf("retry payload = %q, want %q (a short buffer must not consume a prefix)", full.Bytes(), payload)
	}
}

// TestRound25PacketReaderReadFromDoesNotSplitCachedDatagram is the same-root
// attack for the byte-slice ReadFrom entry. net.PacketConn.ReadFrom may truncate
// a datagram, but it must never hand the unconsumed tail out as the next
// datagram; the old pipeReturnFrom pushed the remainder back into r.result.
func TestRound25PacketReaderReadFromDoesNotSplitCachedDatagram(t *testing.T) {
	destination := M.ParseSocksaddrHostPort("readfrom.example", 5353)
	payload := []byte("0123456789")
	fake := &round25BlockingPacketReader{
		started:     make(chan struct{}),
		release:     make(chan struct{}),
		payload:     payload,
		destination: destination,
	}
	reader := NewPacketReader(fake).(*packetReader)
	if err := reader.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	large := buf.NewSize(len(payload))
	_, err := reader.ReadPacket(large)
	large.Release()
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("first ReadPacket error = %v, want deadline exceeded", err)
	}
	<-fake.started
	close(fake.release)
	deadline := time.Now().Add(time.Second)
	for len(reader.result) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("completed datagram never reached the result channel")
		}
		time.Sleep(time.Millisecond)
	}
	if err = reader.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	small := make([]byte, 4)
	n, addr, err := reader.ReadFrom(small)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("small ReadFrom = (%d, %v, %v), want io.ErrShortBuffer", n, addr, err)
	}
	if n != 0 {
		t.Fatalf("short ReadFrom consumed %d bytes (%q) instead of rejecting the datagram", n, small[:n])
	}
	full := make([]byte, len(payload))
	n, addr, err = reader.ReadFrom(full)
	if err != nil {
		t.Fatalf("retry ReadFrom: %v", err)
	}
	if string(full[:n]) != string(payload) {
		t.Fatalf("retry ReadFrom payload = %q, want %q", full[:n], payload)
	}
	if got := M.SocksaddrFromNet(addr); got != destination {
		t.Fatalf("retry ReadFrom destination = %v, want %v", got, destination)
	}
}
