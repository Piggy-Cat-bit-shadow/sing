//go:build linux

package bufio_test

import (
	"context"
	"errors"
	B "github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/pipe"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func pair(t *testing.T, kind string) (net.Conn, net.Conn) {
	t.Helper()
	var a, b net.Conn
	if kind == "pipe" {
		a, b = pipe.Pipe()
	} else if kind == "plain" {
		a, b = net.Pipe()
	} else {
		addr := "127.0.0.1:0"
		if kind == "unix" {
			addr = filepath.Join(t.TempDir(), "sock")
		}
		l, err := net.Listen(kind, addr)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		a, err = net.Dial(kind, l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		b, err = l.Accept()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}
func relay(t *testing.T, kind string) (net.Conn, net.Conn, chan error, context.CancelFunc) {
	a, x := pair(t, kind)
	b, y := pair(t, kind)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- B.CopyConn(ctx, x, y) }()
	for _, c := range []net.Conn{a, b} {
		c.SetDeadline(time.Now().Add(5 * time.Second))
	}
	return a, b, done, cancel
}
func finish(t *testing.T, done chan error, want error, limit time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("relay result %v, want %v", err, want)
		}
	case <-time.After(limit):
		t.Fatalf("relay still blocked after %v", limit)
	}
}
func send(t *testing.T, a, b net.Conn, data string) {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		_, err := io.WriteString(a, data)
		if err == nil {
			err = N.CloseWrite(a)
		}
		result <- err
	}()
	got, err := io.ReadAll(b)
	if err != nil || string(got) != data {
		t.Fatalf("received %q, %v", got, err)
	}
	if err = <-result; err != nil {
		t.Fatal(err)
	}
}
func TestM02Exchange(t *testing.T) {
	for _, kind := range []string{"tcp", "pipe", "unix"} {
		t.Run(kind, func(t *testing.T) {
			a, b, done, _ := relay(t, kind)
			send(t, a, b, "request")
			select {
			case err := <-done:
				t.Fatalf("early close: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			send(t, b, a, "reply")
			finish(t, done, nil, time.Second)
		})
	}
}
func TestM02Cancel(t *testing.T) {
	for _, kind := range []string{"tcp", "pipe", "unix"} {
		t.Run(kind, func(t *testing.T) {
			a, b, done, cancel := relay(t, kind)
			send(t, b, a, "request")
			cancel()
			finish(t, done, context.Canceled, time.Second)
		})
	}
}
func TestM02Fallback(t *testing.T) {
	a, b, done, _ := relay(t, "plain")
	a.Close()
	got, err := io.ReadAll(b)
	if err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	finish(t, done, nil, time.Second)
}
func TestM02Reset(t *testing.T) {
	a, b, done, _ := relay(t, "tcp")
	send(t, a, b, "request")
	time.Sleep(150 * time.Millisecond)
	if err := a.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatal(err)
	}
	a.Close()
	limit := time.Second
	if runtime.GOOS == "windows" {
		limit = 33 * time.Second
	}
	finish(t, done, nil, limit)
}
func TestM02UnixPeerClose(t *testing.T) {
	a, b, done, _ := relay(t, "unix")
	send(t, a, b, "request")
	time.Sleep(150 * time.Millisecond)
	a.Close()
	finish(t, done, nil, time.Second)
}
func TestM02DeadlineReset(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Unix RawConn.Read test")
	}
	a, x := pair(t, "tcp")
	b, y := pair(t, "tcp")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- B.CopyConn(ctx, x, y) }()
	b.SetReadDeadline(time.Now().Add(2 * time.Second))
	x.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	send(t, a, b, "request")
	time.Sleep(500 * time.Millisecond)
	a.(*net.TCPConn).SetLinger(0)
	a.Close()
	finish(t, done, nil, time.Second)
}

type counted struct {
	net.Conn
	closes atomic.Int32
}

func (c *counted) Upstream() any           { return c.Conn }
func (c *counted) WriterReplaceable() bool { return true }
func (c *counted) Close() error            { c.closes.Add(1); return c.Conn.Close() }
func TestM02Concurrent(t *testing.T) {
	for i := 0; i < 100; i++ {
		a, x := pipe.Pipe()
		b, y := pipe.Pipe()
		p, q := &counted{Conn: x}, &counted{Conn: y}
		var calls atomic.Int32
		r := B.NewConnRelay(p, q, func(error) { calls.Add(1) })
		var wg sync.WaitGroup
		for _, fn := range []func(){func() { r.Finish(false, nil) }, func() { r.Finish(true, nil) }, func() { r.Close(context.Canceled) }, func() { r.Close(nil) }} {
			wg.Add(1)
			go func() { defer wg.Done(); fn() }()
		}
		wg.Wait()
		a.Close()
		b.Close()
		if p.closes.Load() != 1 || q.closes.Load() != 1 || calls.Load() != 1 {
			t.Fatal("duplicate close")
		}
	}
}
func TestM02Handshake(t *testing.T) {
	e := errors.New("first write")
	if N.ReportHandshakeFailure(nil, e) != e {
		t.Fatal("error suppressed")
	}
	a, b := pipe.Pipe()
	defer a.Close()
	defer b.Close()
	b.Close()
	_, err := B.Copy(b, oneReader{})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write failure: %v", err)
	}
}

type oneReader struct{}

func (oneReader) Read(b []byte) (int, error) { b[0] = 1; return 1, nil }

type failingWriter struct {
	net.Conn
	err error
}

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }
func (w failingWriter) CloseWrite() error         { return w.err }
func TestM02Failure(t *testing.T) {
	for _, write := range []bool{true, false} {
		a, x := pair(t, "pipe")
		_, y := pair(t, "pipe")
		want := errors.New("failure")
		done := make(chan error, 1)
		go func() {
			done <- B.CopyConn(context.Background(), B.NewCounterConn(x, nil, nil), failingWriter{y, want})
		}()
		if write {
			a.Write([]byte("test"))
		} else {
			N.CloseWrite(a)
		}
		finish(t, done, want, time.Second)
	}
}
func TestM02Wrapped(t *testing.T) {
	a, x := pair(t, "tcp")
	b, y := pair(t, "tcp")
	done := make(chan error, 1)
	go func() {
		done <- B.CopyConn(context.Background(), B.NewCounterConn(x, nil, nil), B.NewCounterConn(y, nil, nil))
	}()
	a.SetDeadline(time.Now().Add(2 * time.Second))
	b.SetDeadline(time.Now().Add(2 * time.Second))
	send(t, a, b, "test")
	send(t, b, a, "return")
	finish(t, done, nil, time.Second)
}
func TestM02PeerPipeClose(t *testing.T) {
	a, b, done, _ := relay(t, "pipe")
	send(t, a, b, "test")
	a.Close()
	finish(t, done, nil, time.Second)
}
