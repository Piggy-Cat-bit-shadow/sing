//go:build windows

package bufio

import (
	"errors"
	"net"
	"syscall"
	"testing"

	N "github.com/sagernet/sing/common/network"
	"golang.org/x/sys/windows"
)

func r26NewRawConnectedUDP(t *testing.T) (uintptr, *net.UDPConn, *net.UDPAddr) {
	t.Helper()
	fd := newNonBlockingTestSocket(t)
	sockaddr, err := syscall.Getsockname(syscall.Handle(fd))
	if err != nil {
		t.Fatal(err)
	}
	local, ok := sockaddr.(*syscall.SockaddrInet4)
	if !ok {
		t.Fatalf("raw socket address = %T", sockaddr)
	}
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	serverAddr := server.LocalAddr().(*net.UDPAddr)
	err = syscall.Connect(syscall.Handle(fd), &syscall.SockaddrInet4{Port: serverAddr.Port, Addr: [4]byte{127, 0, 0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	return fd, server, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: local.Port}
}

// TestR26WindowsEmptyUDPAfterWouldBlock drives the real Windows read functions
// on a non-blocking connected UDP socket: WSAEWOULDBLOCK must own no buffers,
// then a zero-length datagram must complete the read with one empty buffer, and
// a following normal datagram must still be delivered.
func TestR26WindowsEmptyUDPAfterWouldBlock(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		allocator := installCountingAllocator(t)
		fd, server, clientAddr := r26NewRawConnectedUDP(t)
		waiter, ok := CreateReadWaiter(testSyscallConn{})
		if !ok {
			t.Fatal("no read waiter")
		}
		single, ok := waiter.(*syscallReadWaiter)
		if !ok {
			t.Fatalf("waiter = %T", waiter)
		}
		single.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
		if single.readFunc(fd) {
			t.Fatal("the first read-function call must only arm readiness")
		}
		if single.readFunc(fd) {
			t.Fatal("an empty non-blocking socket reported a completed read instead of would-block")
		}
		if !errors.Is(single.readErr, windows.WSAEWOULDBLOCK) {
			t.Fatalf("would-block error = %v, want WSAEWOULDBLOCK", single.readErr)
		}
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
			t.Fatalf("WSAEWOULDBLOCK leaked %d buffers", snapshot.liveBuffers)
		}
		if _, err := server.WriteToUDP([]byte{}, clientAddr); err != nil {
			t.Fatal(err)
		}
		if !single.readFunc(fd) {
			t.Fatal("a zero-length datagram did not complete the read")
		}
		if single.readErr != nil || single.buffer == nil || single.buffer.Len() != 0 {
			t.Fatalf("empty datagram single read = %v, %v", single.buffer, single.readErr)
		}
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 1 {
			t.Fatalf("empty single read live buffers = %d, want 1", snapshot.liveBuffers)
		}
		single.buffer.Release()
		single.buffer = nil
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
			t.Fatalf("empty single read leaked buffers: %d", snapshot.liveBuffers)
		}
		if _, err := server.WriteToUDP([]byte("after"), clientAddr); err != nil {
			t.Fatal(err)
		}
		if single.readFunc(fd) {
			t.Fatal("the first call after a completed read must only arm readiness")
		}
		if !single.readFunc(fd) {
			t.Fatal("normal datagram after the empty one did not complete")
		}
		if single.readErr != nil || single.buffer == nil || string(single.buffer.Bytes()) != "after" {
			t.Fatalf("single read after empty = %v, %v", single.buffer, single.readErr)
		}
		single.buffer.Release()
		single.buffer = nil
	})

	t.Run("vectorised", func(t *testing.T) {
		allocator := installCountingAllocator(t)
		fd, server, clientAddr := r26NewRawConnectedUDP(t)
		waiter := newSyntheticVectorisedReadWaiter(t)
		if waiter.readFunc(fd) {
			t.Fatal("the first read-function call must only arm readiness")
		}
		if waiter.readFunc(fd) {
			t.Fatal("an empty non-blocking socket reported a completed read instead of would-block")
		}
		if !errors.Is(waiter.readErr, windows.WSAEWOULDBLOCK) {
			t.Fatalf("would-block error = %v, want WSAEWOULDBLOCK", waiter.readErr)
		}
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
			t.Fatalf("WSAEWOULDBLOCK leaked %d buffers", snapshot.liveBuffers)
		}
		if _, err := server.WriteToUDP([]byte{}, clientAddr); err != nil {
			t.Fatal(err)
		}
		if !waiter.readFunc(fd) {
			t.Fatal("a zero-length datagram did not complete the vectorised read")
		}
		if waiter.readErr != nil || waiter.readBuffers != 1 || len(waiter.buffers) == 0 || waiter.buffers[0] == nil || waiter.buffers[0].Len() != 0 {
			t.Fatalf("empty datagram vectorised read = buffers=%v readBuffers=%d err=%v", waiter.buffers, waiter.readBuffers, waiter.readErr)
		}
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 1 {
			t.Fatalf("empty vectorised read live buffers = %d, want exactly the delivered buffer", snapshot.liveBuffers)
		}
		empty := waiter.buffers[0]
		waiter.buffers[0] = nil
		waiter.readBuffers = 0
		empty.Release()
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
			t.Fatalf("empty vectorised read leaked buffers: %d", snapshot.liveBuffers)
		}
		if _, err := server.WriteToUDP([]byte("after"), clientAddr); err != nil {
			t.Fatal(err)
		}
		if waiter.readFunc(fd) {
			t.Fatal("the first call after a completed read must only arm readiness")
		}
		if !waiter.readFunc(fd) {
			t.Fatal("normal datagram after the empty one did not complete")
		}
		if waiter.readErr != nil || waiter.readBuffers != 1 || waiter.buffers[0] == nil || string(waiter.buffers[0].Bytes()) != "after" {
			t.Fatalf("vectorised read after empty = buffers=%v readBuffers=%d err=%v", waiter.buffers, waiter.readBuffers, waiter.readErr)
		}
		waiter.buffers[0].Release()
		waiter.buffers[0] = nil
		waiter.readBuffers = 0
		waiter.releaseBuffers()
		if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
			t.Fatalf("vectorised test ended with %d live buffers", snapshot.liveBuffers)
		}
	})
}

// TestR26WindowsZeroCapacityRecvSeparate documents the separate zero-capacity
// read case on Windows: recv(..., nil, 0) reports would-block on an idle socket
// and 0,nil for a queued zero-length datagram, but hands no buffer to any
// consumer. The read waiter's positive-capacity receive buffer is what turns the
// second 0,nil into a delivered zero-length buffer.
func TestR26WindowsZeroCapacityRecvSeparate(t *testing.T) {
	fd, server, clientAddr := r26NewRawConnectedUDP(t)
	n, err := recv(windows.Handle(fd), nil, 0)
	if n != -1 || !errors.Is(err, windows.WSAEWOULDBLOCK) {
		t.Fatalf("zero-capacity recv on an idle socket = %d, %v; want -1, WSAEWOULDBLOCK", n, err)
	}
	positive := make([]byte, 8)
	n, err = recv(windows.Handle(fd), positive, 0)
	if n != -1 || !errors.Is(err, windows.WSAEWOULDBLOCK) {
		t.Fatalf("positive-capacity recv on an idle socket = %d, %v; want -1, WSAEWOULDBLOCK", n, err)
	}
	if _, err = server.WriteToUDP([]byte{}, clientAddr); err != nil {
		t.Fatal(err)
	}
	n, err = recv(windows.Handle(fd), nil, 0)
	if n != 0 || err != nil {
		t.Fatalf("zero-capacity recv of an empty datagram = %d, %v; want 0, nil", n, err)
	}
	n, err = recv(windows.Handle(fd), positive, 0)
	if n != -1 || !errors.Is(err, windows.WSAEWOULDBLOCK) {
		t.Fatalf("the zero-capacity recv did not consume the queued empty datagram: %d, %v", n, err)
	}

	// A fresh empty datagram is delivered by the real single waiter with its
	// normal positive-capacity buffer.
	if _, err = server.WriteToUDP([]byte{}, clientAddr); err != nil {
		t.Fatal(err)
	}
	waiter, ok := CreateReadWaiter(testSyscallConn{})
	if !ok {
		t.Fatal("no read waiter")
	}
	single := waiter.(*syscallReadWaiter)
	single.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1500})
	if single.readFunc(fd) {
		t.Fatal("the first read-function call must only arm readiness")
	}
	if !single.readFunc(fd) {
		t.Fatal("positive-capacity waiter did not deliver the empty datagram")
	}
	if single.readErr != nil || single.buffer == nil || single.buffer.Len() != 0 {
		t.Fatalf("waiter empty datagram = %v, %v", single.buffer, single.readErr)
	}
	single.buffer.Release()
	single.buffer = nil
}
