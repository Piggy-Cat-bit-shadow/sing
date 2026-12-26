//go:build windows

package network

import (
	"net"
	"path/filepath"
	"testing"
)

func TestM02WindowsUnixAlreadyClosedNotifiesSynchronously(t *testing.T) {
	addr := filepath.Join(t.TempDir(), "m02.sock")
	listener, err := net.Listen("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if err = server.Close(); err != nil {
		t.Fatal(err)
	}
	called := false
	stop := NotifyClose(server, func() { called = true })
	if stop != nil {
		t.Fatal("already-closed UnixConn returned a stop function")
	}
	if !called {
		t.Fatal("already-closed UnixConn did not notify synchronously")
	}
}

func TestM02WindowsUnixActiveSocketDoesNotNotify(t *testing.T) {
	addr := filepath.Join(t.TempDir(), "m02.sock")
	listener, err := net.Listen("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	called := false
	stop := NotifyClose(server, func() { called = true })
	if stop != nil {
		t.Fatal("active Windows UnixConn unexpectedly returned a stop function")
	}
	if called {
		t.Fatal("active Windows UnixConn notified synchronously")
	}
}

type m02NotifierConn struct {
	net.Conn
	notifications int
}

func (c *m02NotifierConn) NotifyClose(callback func()) {
	c.notifications++
	callback()
}

func TestM02NotifyCloseCustomNotifierPrecedence(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	notifier := &m02NotifierConn{Conn: client}
	called := 0
	stop := NotifyClose(notifier, func() { called++ })
	if stop != nil {
		t.Fatal("custom CloseNotifier returned a stop function")
	}
	if notifier.notifications != 1 || called != 1 {
		t.Fatalf("custom CloseNotifier calls=%d callbacks=%d, want 1/1", notifier.notifications, called)
	}
}
