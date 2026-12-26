//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd && !windows

package network

import "syscall"

func notifySocketClose(conn syscall.Conn, callback func()) func() {
	return nil
}

func notifyUnixSocketClose(conn syscall.Conn, callback func()) func() {
	return notifySocketClose(conn, callback)
}
