//go:build linux

package network

import (
	"errors"
	"net"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"
)

type watched struct {
	syscall.RawConn
	result chan error
}

func (w watched) Read(f func(uintptr) bool) error {
	err := w.RawConn.Read(f)
	w.result <- err
	return err
}

type observed struct{ raw watched }

func (o observed) SyscallConn() (syscall.RawConn, error) { return o.raw, nil }
func TestM02WatcherDeadline(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux read deadline")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	a, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	a.(*net.TCPConn).CloseWrite()
	if n, err := b.Read(make([]byte, 1)); n != 0 || err == nil {
		t.Fatal(n, err)
	}
	b.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	raw, err := b.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	w := watched{raw, make(chan error, 1)}
	fired := make(chan struct{})
	notifySocketClose(observed{w}, func() { close(fired) })
	select {
	case err := <-w.result:
		t.Logf("RawConn.Read returned %v", err)
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("no return")
	}
	a.(*net.TCPConn).SetLinger(0)
	a.Close()
	time.Sleep(100 * time.Millisecond)
	var closed bool
	if err := raw.Control(func(fd uintptr) { closed = socketClosed(fd) }); err != nil {
		t.Fatal(err)
	}
	if !closed {
		t.Fatal("no hangup on socket")
	}
	t.Log("socketClosed returned true after reset")
	select {
	case <-fired:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("no callback after reset")
	}
}
