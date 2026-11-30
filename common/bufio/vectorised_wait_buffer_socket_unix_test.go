//go:build !windows

package bufio

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// newNonBlockingTestSocket opens a raw socket in non-blocking mode, outside Go's net package.
// A Go net socket is non-blocking on these platforms, but going through the poller would make
// the test depend on scheduler timing; a plain fd returns EAGAIN immediately and is the same
// state the poller parks in.
func newNonBlockingTestSocket(t testing.TB) uintptr {
	t.Helper()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
	require.NoError(t, err)
	require.NoError(t, unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	require.NoError(t, unix.SetNonblock(fd, true))
	t.Cleanup(func() {
		unix.Close(fd)
	})
	return uintptr(fd)
}
