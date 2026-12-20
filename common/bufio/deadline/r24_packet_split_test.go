package deadline

import (
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type r24PacketSource struct {
	mu          sync.Mutex
	queue       [][]byte
	ready       chan struct{}
	destination M.Socksaddr
}

func newR24PacketSource() *r24PacketSource {
	return &r24PacketSource{ready: make(chan struct{}, 1), destination: M.ParseSocksaddr("192.0.2.1:53")}
}

func (s *r24PacketSource) push(data []byte) {
	s.mu.Lock()
	s.queue = append(s.queue, append([]byte(nil), data...))
	s.mu.Unlock()
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (s *r24PacketSource) next() []byte {
	<-s.ready
	s.mu.Lock()
	defer s.mu.Unlock()
	data := s.queue[0]
	s.queue = s.queue[1:]
	return data
}

func (s *r24PacketSource) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	data := s.next()
	_, err := buffer.Write(data)
	return s.destination, err
}

func (s *r24PacketSource) ReadFrom(p []byte) (int, net.Addr, error) {
	data := s.next()
	return copy(p, data), s.destination.NetAddr(), nil
}

func (s *r24PacketSource) SetReadDeadline(time.Time) error { return nil }

func r24WaitResultQueued(t *testing.T, reader *packetReader) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(reader.result) == 1 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("deadline read result was not queued")
}

// TestAuditR24PacketReaderReadFromDoesNotSplitDatagram pins the Round21
// residual: after a deadline-expired big read finishes, a later ReadFrom with a
// smaller buffer copied the prefix and re-enqueued the tail as another packet
// with the same destination. net.PacketConn semantics discard the excess.
func TestAuditR24PacketReaderReadFromDoesNotSplitDatagram(t *testing.T) {
	source := newR24PacketSource()
	reader := NewPacketReader(source).(*packetReader)
	if err := reader.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 16)
	if n, _, err := reader.ReadFrom(first); !errors.Is(err, os.ErrDeadlineExceeded) || n != 0 {
		t.Fatalf("deadline ReadFrom = %d, %v; want 0, os.ErrDeadlineExceeded", n, err)
	}
	if err := reader.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	source.push([]byte("abcdefghijkl"))
	r24WaitResultQueued(t, reader)

	small := make([]byte, 4)
	n, _, err := reader.ReadFrom(small)
	if err != nil || n != 4 || string(small) != "abcd" {
		t.Fatalf("short ReadFrom = %d, %q, %v; want 4, abcd, nil", n, small[:n], err)
	}
	source.push([]byte("NEXT"))
	next := make([]byte, 16)
	n, _, err = reader.ReadFrom(next)
	if err != nil {
		t.Fatalf("next ReadFrom: %v", err)
	}
	if string(next[:n]) != "NEXT" {
		t.Fatalf("ReadFrom after short buffer returned %q, want the next datagram NEXT (no split tail)", next[:n])
	}
}

// TestAuditR24PacketReaderReadPacketDoesNotSplitDatagram is the ReadPacket twin.
func TestAuditR24PacketReaderReadPacketDoesNotSplitDatagram(t *testing.T) {
	source := newR24PacketSource()
	reader := NewPacketReader(source).(*packetReader)
	if err := reader.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	big := buf.NewSize(16)
	if _, err := reader.ReadPacket(big); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("deadline ReadPacket = %v; want os.ErrDeadlineExceeded", err)
	}
	big.Release()
	if err := reader.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	source.push([]byte("abcdefghijkl"))
	r24WaitResultQueued(t, reader)

	small := buf.NewSize(4)
	if _, err := reader.ReadPacket(small); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("short ReadPacket = %v; want io.ErrShortBuffer", err)
	}
	if small.Len() != 0 {
		t.Fatalf("short ReadPacket filled %d bytes, want none on error", small.Len())
	}
	small.Release()
	source.push([]byte("NEXT"))
	next := buf.NewSize(16)
	if _, err := reader.ReadPacket(next); err != nil {
		t.Fatalf("next ReadPacket: %v", err)
	}
	if string(next.Bytes()) != "NEXT" {
		t.Fatalf("ReadPacket after short buffer returned %q, want the next datagram NEXT (no split tail)", next.Bytes())
	}
	next.Release()
}
