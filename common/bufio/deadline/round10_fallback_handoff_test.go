package deadline

import (
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

var round10PacketDestination = M.ParseSocksaddrHostPort("handoff.example", 443)

// round10PacketReader is a minimal TimeoutPacketReader over a net.Pipe: its Read
// blocks until data or whatever deadline was set on the conn. No deadline
// translation happens behind its back, so a fallback reader that only armed its
// own pipe timer will leave this read blocked forever.
type round10PacketReader struct {
	conn net.Conn
}

func (r *round10PacketReader) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	n, err := r.conn.Read(buffer.FreeBytes())
	if n > 0 {
		buffer.Truncate(n)
	}
	return round10PacketDestination, err
}

func (r *round10PacketReader) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := r.conn.Read(p)
	return n, round10PacketDestination, err
}

func (r *round10PacketReader) SetReadDeadline(t time.Time) error {
	return r.conn.SetReadDeadline(t)
}

// TestFallbackReaderDeadlineHandoffWindow pauses a fallback reader at the exact
// point where it has chosen the unarmed direct read (done token restored) but has
// not yet marked inRead. SetReadDeadline is issued while it is parked there.
//
// Before the fix SetReadDeadline saw inRead=false and only armed the internal pipe
// timer; the direct read blocked on the underlying net.Pipe forever because its
// deadline was never set. The read must instead return os.ErrDeadlineExceeded in
// bounded time. After clearing the deadline, later reads must keep working: the
// handoff sets disablePipe, whose direct path also used to consume the done token
// without restoring it, hanging the read after next.
func TestFallbackReaderDeadlineHandoffWindow(t *testing.T) {
	for _, method := range []string{"Read", "ReadBuffer"} {
		method := method
		t.Run(method, func(t *testing.T) {
			client, peer := net.Pipe()
			t.Cleanup(func() {
				_ = client.Close()
				_ = peer.Close()
			})
			fallback := NewFallbackReader(client).(*fallbackReader)
			entered := make(chan struct{})
			release := make(chan struct{})
			var enterOnce sync.Once
			fallback.directReadHook = func() {
				enterOnce.Do(func() { close(entered) })
				<-release
			}
			t.Cleanup(func() { fallback.directReadHook = nil })

			readOnce := func() ([]byte, error) {
				if method == "Read" {
					p := make([]byte, 64)
					n, err := fallback.Read(p)
					return append([]byte(nil), p[:n]...), err
				}
				buffer := buf.NewSize(64)
				defer buffer.Release()
				err := fallback.ReadBuffer(buffer)
				return append([]byte(nil), buffer.Bytes()...), err
			}

			firstResult := make(chan error, 1)
			go func() {
				_, err := readOnce()
				firstResult <- err
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("reader never reached the direct-read handoff barrier")
			}

			setResult := make(chan error, 1)
			go func() {
				setResult <- fallback.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
			}()
			var setErr error
			setReturned := false
			select {
			case setErr = <-setResult:
				setReturned = true
			case <-time.After(50 * time.Millisecond):
			}
			close(release)

			var firstErr error
			select {
			case firstErr = <-firstResult:
			case <-time.After(1 * time.Second):
				_ = client.Close()
				_ = peer.Close()
				select {
				case <-firstResult:
				case <-time.After(time.Second):
				}
				t.Fatalf("read stayed blocked after SetReadDeadline at the direct-read handoff window (SetReadDeadline returned inside the window: %v)", setReturned)
			}
			if !setReturned {
				setErr = <-setResult
			}
			if setErr != nil {
				t.Fatalf("SetReadDeadline: %v", setErr)
			}
			if !errors.Is(firstErr, os.ErrDeadlineExceeded) {
				t.Fatalf("first read error = %v, want os.ErrDeadlineExceeded", firstErr)
			}

			if err := fallback.SetReadDeadline(time.Time{}); err != nil {
				t.Fatalf("clear deadline: %v", err)
			}
			for index, payload := range []string{"after-timeout-1", "after-timeout-2"} {
				writeErr := make(chan error, 1)
				go func(data string) {
					_, err := peer.Write([]byte(data))
					writeErr <- err
				}(payload)
				result := make(chan struct {
					data []byte
					err  error
				}, 1)
				go func() {
					data, err := readOnce()
					result <- struct {
						data []byte
						err  error
					}{data, err}
				}()
				select {
				case got := <-result:
					if got.err != nil {
						t.Fatalf("read %d after clearing deadline: %v", index, got.err)
					}
					if string(got.data) != payload {
						t.Fatalf("read %d after clearing deadline = %q, want %q", index, got.data, payload)
					}
				case <-time.After(time.Second):
					t.Fatalf("read %d after clearing deadline blocked (done-token handoff state lost)", index)
				}
				if err := <-writeErr; err != nil {
					t.Fatalf("write %d: %v", index, err)
				}
			}
		})
	}
}

type round10PacketResult struct {
	data        []byte
	destination M.Socksaddr
	err         error
}

// TestFallbackPacketReaderDeadlineHandoffWindow is the packet counterpart for
// ReadPacket and ReadFrom.
func TestFallbackPacketReaderDeadlineHandoffWindow(t *testing.T) {
	for _, method := range []string{"ReadPacket", "ReadFrom"} {
		method := method
		t.Run(method, func(t *testing.T) {
			client, peer := net.Pipe()
			t.Cleanup(func() {
				_ = client.Close()
				_ = peer.Close()
			})
			fallback := NewFallbackPacketReader(&round10PacketReader{conn: client}).(*fallbackPacketReader)
			entered := make(chan struct{})
			release := make(chan struct{})
			var enterOnce sync.Once
			fallback.directReadHook = func() {
				enterOnce.Do(func() { close(entered) })
				<-release
			}
			t.Cleanup(func() { fallback.directReadHook = nil })

			readOnce := func() round10PacketResult {
				if method == "ReadPacket" {
					buffer := buf.NewSize(64)
					defer buffer.Release()
					destination, err := fallback.ReadPacket(buffer)
					return round10PacketResult{
						data:        append([]byte(nil), buffer.Bytes()...),
						destination: destination,
						err:         err,
					}
				}
				p := make([]byte, 64)
				n, addr, err := fallback.ReadFrom(p)
				var destination M.Socksaddr
				if err == nil {
					destination = M.SocksaddrFromNet(addr)
				}
				return round10PacketResult{
					data:        append([]byte(nil), p[:n]...),
					destination: destination,
					err:         err,
				}
			}

			firstResult := make(chan error, 1)
			go func() {
				firstResult <- readOnce().err
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("packet reader never reached the direct-read handoff barrier")
			}

			setResult := make(chan error, 1)
			go func() {
				setResult <- fallback.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
			}()
			var setErr error
			setReturned := false
			select {
			case setErr = <-setResult:
				setReturned = true
			case <-time.After(50 * time.Millisecond):
			}
			close(release)

			var firstErr error
			select {
			case firstErr = <-firstResult:
			case <-time.After(1 * time.Second):
				_ = client.Close()
				_ = peer.Close()
				select {
				case <-firstResult:
				case <-time.After(time.Second):
				}
				t.Fatalf("packet read stayed blocked after SetReadDeadline at the direct-read handoff window (SetReadDeadline returned inside the window: %v)", setReturned)
			}
			if !setReturned {
				setErr = <-setResult
			}
			if setErr != nil {
				t.Fatalf("SetReadDeadline: %v", setErr)
			}
			if !errors.Is(firstErr, os.ErrDeadlineExceeded) {
				t.Fatalf("first packet read error = %v, want os.ErrDeadlineExceeded", firstErr)
			}

			if err := fallback.SetReadDeadline(time.Time{}); err != nil {
				t.Fatalf("clear deadline: %v", err)
			}
			for index, payload := range []string{"after-timeout-1", "after-timeout-2"} {
				writeErr := make(chan error, 1)
				go func(data string) {
					_, err := peer.Write([]byte(data))
					writeErr <- err
				}(payload)
				result := make(chan round10PacketResult, 1)
				go func() { result <- readOnce() }()
				select {
				case got := <-result:
					if got.err != nil {
						t.Fatalf("packet read %d after clearing deadline: %v", index, got.err)
					}
					if string(got.data) != payload {
						t.Fatalf("packet read %d after clearing deadline = %q, want %q", index, got.data, payload)
					}
					if got.destination != round10PacketDestination {
						t.Fatalf("packet read %d destination = %v, want %v", index, got.destination, round10PacketDestination)
					}
				case <-time.After(time.Second):
					t.Fatalf("packet read %d after clearing deadline blocked (done-token handoff state lost)", index)
				}
				if err := <-writeErr; err != nil {
					t.Fatalf("write %d: %v", index, err)
				}
			}
		})
	}
}
