//go:build windows

package bufio

import (
	"syscall"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

const fionbio = 0x8004667E

var ioctlsocket = syscall.NewLazyDLL("ws2_32.dll").NewProc("ioctlsocket")

// newNonBlockingTestSocket opens a raw socket in non-blocking mode, outside Go's net package.
//
// # Why not a net.Conn
//
// Go's Windows poller uses overlapped I/O, and the sockets net creates are blocking-mode: a
// synchronous WSARecv on an empty one blocks until data arrives instead of returning
// WSAEWOULDBLOCK. The read waiter is normally driven through rawConn.Read, which first waits
// for readiness with a zero-byte overlapped read, so the "would block" branch is a defensive
// path there. To exercise that branch deterministically (and to prove the buffers are given
// back on it) the test needs an fd that really returns WSAEWOULDBLOCK: a plain non-blocking
// datagram socket, bound to loopback and holding no datagrams.
//
// syscall.SetNonblock is a no-op on Windows (it exists only for the os package's file API),
// so the non-blocking mode has to be set with ioctlsocket(FIONBIO) directly.
func newNonBlockingTestSocket(t testing.TB) uintptr {
	t.Helper()
	handle, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM, 0)
	require.NoError(t, err)
	require.NoError(t, syscall.Bind(handle, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	var mode uint32 = 1
	result, _, callErr := ioctlsocket.Call(uintptr(handle), uintptr(fionbio), uintptr(unsafe.Pointer(&mode)))
	require.Equal(t, uintptr(0), result, "ioctlsocket(FIONBIO) failed: %v", callErr)
	t.Cleanup(func() {
		syscall.Closesocket(handle)
	})
	return uintptr(handle)
}
