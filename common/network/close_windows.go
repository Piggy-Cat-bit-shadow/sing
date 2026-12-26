package network

import (
	"sync"
	"syscall"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/internal/winsock"
)

// AFD does not report a reset following a TCP FIN.
const tcpCloseCheckInterval = 30 * time.Second

func notifySocketClose(conn syscall.Conn, callback func()) func() {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		if E.IsClosed(err) {
			callback()
		}
		return nil
	}
	var access sync.Mutex
	var timer *time.Timer
	var check func()
	check = func() {
		access.Lock()
		notify := callback
		if notify == nil {
			access.Unlock()
			return
		}
		var info *winsock.TcpInfoV0
		var queryErr error
		err := rawConn.Control(func(fd uintptr) {
			info, queryErr = winsock.GetTcpInfo(fd)
		})
		if info != nil && info.State != 0 {
			if timer == nil {
				timer = time.AfterFunc(tcpCloseCheckInterval, check)
			} else {
				timer.Reset(tcpCloseCheckInterval)
			}
			access.Unlock()
			return
		}
		access.Unlock()
		if info != nil || E.IsClosed(err) || E.IsClosed(queryErr) {
			notify()
		}
	}
	check()
	if timer == nil {
		return nil
	}
	return func() {
		access.Lock()
		callback = nil
		timer.Stop()
		access.Unlock()
	}
}

// notifyUnixSocketClose only reports a local socket that is already closed.
// Windows AF_UNIX reports a hang-up at the peer's FIN (half-close), but gives
// no distinct event, state or error for a later full close without local I/O.
// Do not route an active AF_UNIX socket through notifySocketClose: SIO_TCP_INFO
// is TCP-only, and polling it here cannot observe the full close. See README.md.
func notifyUnixSocketClose(conn syscall.Conn, callback func()) func() {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		if E.IsClosed(err) {
			callback()
		}
		return nil
	}
	// Preserve the synchronous notification for a local socket that is already
	// closed without issuing the unsupported TCP_INFO query.
	err = rawConn.Control(func(uintptr) {})
	if E.IsClosed(err) {
		callback()
	}
	return nil
}
