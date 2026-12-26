//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package network

import (
	"sync"
	"syscall"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
)

func notifySocketClose(conn syscall.Conn, callback func()) func() {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		if E.IsClosed(err) {
			callback()
		}
		return nil
	}
	var doneOnce sync.Once
	done := make(chan struct{})
	closeDone := func() {
		doneOnce.Do(func() {
			close(done)
		})
	}
	var access sync.Mutex
	active := true
	finish := func(fire bool) {
		access.Lock()
		if !active {
			access.Unlock()
			return
		}
		active = false
		access.Unlock()
		closeDone()
		if fire {
			callback()
		}
	}
	stop := func() {
		access.Lock()
		active = false
		access.Unlock()
		closeDone()
	}
	go func() {
		for {
			err := rawConn.Read(socketClosed)
			if err == nil || E.IsClosed(err) {
				finish(true)
				return
			}
			// Application read deadlines make RawConn.Read return timeout even
			// while the socket is still connected. The deadline may later be
			// cleared, so rearm after a short bounded wait instead of exiting the
			// watcher and losing the eventual peer close/reset notification.
			closed := false
			controlErr := rawConn.Control(func(fd uintptr) {
				closed = socketClosed(fd)
			})
			if closed || controlErr != nil && E.IsClosed(controlErr) {
				finish(true)
				return
			}
			// rawConn.Read may also return transient poll errors. Wait before
			// rearming to avoid spinning; while a read deadline remains expired
			// this also bounds polling to one check per interval.
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-done:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return stop
}

func notifyUnixSocketClose(conn syscall.Conn, callback func()) func() {
	return notifySocketClose(conn, callback)
}
