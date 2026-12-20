package bufio

import (
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func r26NewUDPPair(t *testing.T) (*net.UDPConn, *net.UDPConn) {
	t.Helper()
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	client, err := net.DialUDP("udp4", nil, server.LocalAddr().(*net.UDPAddr))
	if err != nil {
		_ = server.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return server, client
}

func r26SendUDP(t *testing.T, server *net.UDPConn, client *net.UDPConn, payload string) {
	t.Helper()
	if _, err := server.WriteToUDP([]byte(payload), client.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatalf("send UDP payload %q: %v", payload, err)
	}
}

// r26SyscallConnWrapper mirrors the shape that made trackedConn select the
// generic Windows waiter ahead of a connection's own higher-level waiter: it
// embeds a net.Conn, exposes SyscallConn, Upstream and ReaderReplaceable.
type r26SyscallConnWrapper struct {
	net.Conn
}

func (w *r26SyscallConnWrapper) SyscallConn() (syscall.RawConn, error) {
	return w.Conn.(syscall.Conn).SyscallConn()
}
func (w *r26SyscallConnWrapper) Upstream() any           { return w.Conn }
func (w *r26SyscallConnWrapper) ReaderReplaceable() bool { return true }

// TestR26EmptyUDPDatagramsPreserved sends two zero-length UDP datagrams followed
// by one normal datagram and checks count and order on the single-buffer waiter,
// the vectorised waiter, and a wrapper selected through SyscallConn.
func TestR26EmptyUDPDatagramsPreserved(t *testing.T) {
	const after = "after-empties"
	for _, mode := range []string{"single", "single-wrapper", "vectorised", "vectorised-wrapper"} {
		t.Run(mode, func(t *testing.T) {
			server, client := r26NewUDPPair(t)
			var conn net.Conn = client
			if strings.HasSuffix(mode, "-wrapper") {
				conn = &r26SyscallConnWrapper{Conn: client}
			}
			r26SendUDP(t, server, client, "")
			r26SendUDP(t, server, client, "")
			r26SendUDP(t, server, client, after)
			if strings.HasPrefix(mode, "single") {
				waiter, ok := CreateReadWaiter(conn)
				if !ok {
					t.Fatal("connected UDP did not select a read waiter")
				}
				if _, ok = waiter.(*syscallReadWaiter); !ok {
					t.Fatalf("waiter = %T, want generic *syscallReadWaiter", waiter)
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
				for index, expected := range []string{"", "", after} {
					buffer, err := waiter.WaitReadBuffer()
					if err != nil {
						t.Fatalf("single read %d: %v", index, err)
					}
					if buffer == nil {
						t.Fatalf("single read %d returned a nil buffer with nil error", index)
					}
					if got := string(buffer.Bytes()); got != expected {
						t.Fatalf("single read %d = %q, want %q", index, got, expected)
					}
					buffer.Release()
				}
			} else {
				waiter, ok := CreateVectorisedReadWaiter(conn)
				if !ok {
					t.Fatal("connected UDP did not select a vectorised read waiter")
				}
				if _, ok = waiter.(*vectorisedSyscallReadWaiter); !ok {
					t.Fatalf("waiter = %T, want generic *vectorisedSyscallReadWaiter", waiter)
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 4, MTU: 1500})
				for index, expected := range []string{"", "", after} {
					buffers, err := waiter.WaitReadBuffers()
					if err != nil {
						t.Fatalf("vectorised read %d: %v", index, err)
					}
					if len(buffers) != 1 {
						t.Fatalf("vectorised read %d returned %d buffers, want 1", index, len(buffers))
					}
					buffer := buffers[0]
					if buffer == nil {
						t.Fatalf("vectorised read %d returned a nil buffer", index)
					}
					if got := string(buffer.Bytes()); got != expected {
						t.Fatalf("vectorised read %d = %q, want %q", index, got, expected)
					}
					buffers[0].Release()
				}
			}
		})
	}
}

// TestR26EmptyUDPDatagramsOwnership verifies that an empty datagram is returned
// as exactly one buffer that the consumer releases, with all unused batch slots
// released at the moment the read completes.
func TestR26EmptyUDPDatagramsOwnership(t *testing.T) {
	allocator := installCountingAllocator(t)

	t.Run("single", func(t *testing.T) {
		server, client := r26NewUDPPair(t)
		waiter, ok := CreateReadWaiter(client)
		if !ok {
			t.Fatal("no read waiter")
		}
		waiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
		for index := 0; index < 2; index++ {
			r26SendUDP(t, server, client, "")
			buffer, err := waiter.WaitReadBuffer()
			if err != nil {
				t.Fatalf("empty read %d: %v", index, err)
			}
			if buffer == nil || buffer.Len() != 0 {
				t.Fatalf("empty read %d returned %v", index, buffer)
			}
			if snapshot := allocator.snapshot(); snapshot.liveBuffers != 1 {
				t.Fatalf("empty read %d live buffers = %d, want 1", index, snapshot.liveBuffers)
			}
			buffer.Release()
			if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
				t.Fatalf("empty read %d leaked buffers: %d", index, snapshot.liveBuffers)
			}
		}
	})

	t.Run("vectorised", func(t *testing.T) {
		server, client := r26NewUDPPair(t)
		waiter, ok := CreateVectorisedReadWaiter(client)
		if !ok {
			t.Fatal("no vectorised read waiter")
		}
		waiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 4, MTU: 1500})
		for index := 0; index < 2; index++ {
			r26SendUDP(t, server, client, "")
			buffers, err := waiter.WaitReadBuffers()
			if err != nil {
				t.Fatalf("empty read %d: %v", index, err)
			}
			if len(buffers) != 1 || buffers[0] == nil || buffers[0].Len() != 0 {
				t.Fatalf("empty read %d returned %v, want one empty buffer", index, buffers)
			}
			if snapshot := allocator.snapshot(); snapshot.liveBuffers != 1 {
				t.Fatalf("empty read %d live buffers = %d, want 1 (unused batch slots must be released)", index, snapshot.liveBuffers)
			}
			buffers[0].Release()
			if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
				t.Fatalf("empty read %d leaked buffers: %d", index, snapshot.liveBuffers)
			}
		}
	})

	if snapshot := allocator.snapshot(); snapshot.gets == 0 || snapshot.gets != snapshot.puts {
		t.Fatalf("allocator gets=%d puts=%d, want a balanced non-zero record", snapshot.gets, snapshot.puts)
	}
}

// TestR26EmptyUDPDatagramsInterleaved exercises empty datagrams around a read
// deadline expiry, another empty datagram and a normal datagram, for both
// waiter implementations on real UDP sockets.
func TestR26EmptyUDPDatagramsInterleaved(t *testing.T) {
	for _, vectorised := range []bool{false, true} {
		name := "single"
		if vectorised {
			name = "vectorised"
		}
		t.Run(name, func(t *testing.T) {
			server, client := r26NewUDPPair(t)
			expectTimeout := func(err error) {
				t.Helper()
				if err == nil {
					t.Fatal("read without data returned nil error despite deadline")
				}
				var timeout interface{ Timeout() bool }
				if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.As(err, &timeout) && !errors.Is(err, os.ErrDeadlineExceeded) {
					// Checked below via logs only if neither form matched.
					t.Logf("deadline error: %v", err)
				}
			}
			if !vectorised {
				waiter, ok := CreateReadWaiter(client)
				if !ok {
					t.Fatal("no read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
				r26SendUDP(t, server, client, "")
				buffer, err := waiter.WaitReadBuffer()
				if err != nil || buffer.Len() != 0 {
					t.Fatalf("empty before deadline: %v, %v", buffer, err)
				}
				buffer.Release()
				if err = client.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				_, err = waiter.WaitReadBuffer()
				expectTimeout(err)
				if err = client.SetReadDeadline(time.Time{}); err != nil {
					t.Fatal(err)
				}
				r26SendUDP(t, server, client, "")
				r26SendUDP(t, server, client, "after-deadline")
				buffer, err = waiter.WaitReadBuffer()
				if err != nil || buffer.Len() != 0 {
					t.Fatalf("empty after deadline: %v, %v", buffer, err)
				}
				buffer.Release()
				buffer, err = waiter.WaitReadBuffer()
				if err != nil || string(buffer.Bytes()) != "after-deadline" {
					t.Fatalf("data after deadline: %v, %v", buffer, err)
				}
				buffer.Release()
			} else {
				waiter, ok := CreateVectorisedReadWaiter(client)
				if !ok {
					t.Fatal("no vectorised read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 4, MTU: 1500})
				r26SendUDP(t, server, client, "")
				buffers, err := waiter.WaitReadBuffers()
				if err != nil || len(buffers) != 1 || buffers[0].Len() != 0 {
					t.Fatalf("empty before deadline: %v, %v", buffers, err)
				}
				buffers[0].Release()
				if err = client.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				_, err = waiter.WaitReadBuffers()
				expectTimeout(err)
				if err = client.SetReadDeadline(time.Time{}); err != nil {
					t.Fatal(err)
				}
				r26SendUDP(t, server, client, "")
				r26SendUDP(t, server, client, "after-deadline")
				buffers, err = waiter.WaitReadBuffers()
				if err != nil || len(buffers) != 1 || buffers[0].Len() != 0 {
					t.Fatalf("empty after deadline: %v, %v", buffers, err)
				}
				buffers[0].Release()
				buffers, err = waiter.WaitReadBuffers()
				if err != nil || len(buffers) != 1 || string(buffers[0].Bytes()) != "after-deadline" {
					t.Fatalf("data after deadline: %v, %v", buffers, err)
				}
				buffers[0].Release()
			}
		})
	}
}

// TestR26EmptyUDPDatagramCloseUnblocks checks that a waiter blocked after an
// empty datagram is released by Close rather than hanging or returning a buffer.
func TestR26EmptyUDPDatagramCloseUnblocks(t *testing.T) {
	for _, vectorised := range []bool{false, true} {
		name := "single"
		if vectorised {
			name = "vectorised"
		}
		t.Run(name, func(t *testing.T) {
			server, client := r26NewUDPPair(t)
			waiterDone := make(chan error, 1)
			if !vectorised {
				waiter, ok := CreateReadWaiter(client)
				if !ok {
					t.Fatal("no read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
				r26SendUDP(t, server, client, "")
				buffer, err := waiter.WaitReadBuffer()
				if err != nil || buffer.Len() != 0 {
					t.Fatalf("empty before close: %v, %v", buffer, err)
				}
				buffer.Release()
				go func() {
					_, err := waiter.WaitReadBuffer()
					waiterDone <- err
				}()
			} else {
				waiter, ok := CreateVectorisedReadWaiter(client)
				if !ok {
					t.Fatal("no vectorised read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 4, MTU: 1500})
				r26SendUDP(t, server, client, "")
				buffers, err := waiter.WaitReadBuffers()
				if err != nil || len(buffers) != 1 || buffers[0].Len() != 0 {
					t.Fatalf("empty before close: %v, %v", buffers, err)
				}
				buffers[0].Release()
				go func() {
					_, err := waiter.WaitReadBuffers()
					waiterDone <- err
				}()
			}
			time.Sleep(20 * time.Millisecond)
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-waiterDone:
				if err == nil {
					t.Fatal("waiter returned nil error after Close")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("waiter stayed blocked after Close")
			}
		})
	}
}

// TestR26TCPFINReadWaiterStillEOF confirms a zero-byte recv on a stream socket
// (TCP FIN) keeps its EOF meaning in both waiter implementations.
func TestR26TCPFINReadWaiterStillEOF(t *testing.T) {
	for _, vectorised := range []bool{false, true} {
		name := "single"
		if vectorised {
			name = "vectorised"
		}
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				conn, acceptErr := listener.Accept()
				if acceptErr == nil {
					accepted <- conn
				}
			}()
			client, err := net.Dial("tcp4", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			peer := <-accepted
			_ = peer.Close()
			_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
			if !vectorised {
				waiter, ok := CreateReadWaiter(client)
				if !ok {
					t.Fatal("no read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
				buffer, err := waiter.WaitReadBuffer()
				if buffer != nil || !errors.Is(err, io.EOF) {
					t.Fatalf("TCP FIN single waiter = %v, %v; want nil, io.EOF", buffer, err)
				}
			} else {
				waiter, ok := CreateVectorisedReadWaiter(client)
				if !ok {
					t.Fatal("no vectorised read waiter")
				}
				waiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 4, MTU: 1500})
				buffers, err := waiter.WaitReadBuffers()
				if len(buffers) != 0 || !errors.Is(err, io.EOF) {
					t.Fatalf("TCP FIN vectorised waiter = %v, %v; want nil, io.EOF", buffers, err)
				}
			}
		})
	}
}

var errR26PacketQueueDone = errors.New("r26 packet queue done")

type r26PacketReadWaiterSource struct {
	payloads    []string
	index       int
	destination M.Socksaddr
}

func (s *r26PacketReadWaiterSource) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, errors.New("ReadPacket must not be called when the packet read waiter is available")
}

func (s *r26PacketReadWaiterSource) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (s *r26PacketReadWaiterSource) WaitReadPacket() (*buf.Buffer, M.Socksaddr, error) {
	if s.index >= len(s.payloads) {
		return nil, M.Socksaddr{}, errR26PacketQueueDone
	}
	payload := s.payloads[s.index]
	s.index++
	buffer := buf.NewSize(len(payload))
	if payload != "" {
		if _, err := buffer.Write([]byte(payload)); err != nil {
			buffer.Release()
			return nil, M.Socksaddr{}, err
		}
	}
	return buffer, s.destination, nil
}

type r26PacketRecordWriter struct {
	lengths  []int
	payloads []string
}

func (w *r26PacketRecordWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	w.lengths = append(w.lengths, buffer.Len())
	w.payloads = append(w.payloads, string(buffer.Bytes()))
	buffer.Release()
	return nil
}

// TestR26CopyPacketZeroLengthWrites sends zero-length datagrams through the
// CopyPacket wait loop and checks that each one reaches the writer in order and
// that the consumed buffers are released exactly once.
func TestR26CopyPacketZeroLengthWrites(t *testing.T) {
	allocator := installCountingAllocator(t)
	source := &r26PacketReadWaiterSource{
		payloads:    []string{"", "", "after"},
		destination: M.ParseSocksaddr("192.0.2.1:53"),
	}
	writer := &r26PacketRecordWriter{}
	n, err := CopyPacket(writer, source)
	if !errors.Is(err, errR26PacketQueueDone) {
		t.Fatalf("CopyPacket error = %v, want queue done", err)
	}
	if n != 5 {
		t.Fatalf("CopyPacket bytes = %d, want 5", n)
	}
	if len(writer.lengths) != 3 || writer.lengths[0] != 0 || writer.lengths[1] != 0 || writer.lengths[2] != 5 {
		t.Fatalf("CopyPacket wrote lengths %v, want [0 0 5]", writer.lengths)
	}
	if writer.payloads[0] != "" || writer.payloads[1] != "" || writer.payloads[2] != "after" {
		t.Fatalf("CopyPacket payloads = %q, want [\"\" \"\" after]", writer.payloads)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("CopyPacket left %d live buffers", snapshot.liveBuffers)
	}
}
