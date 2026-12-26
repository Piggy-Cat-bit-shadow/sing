//go:build windows

package bufio_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"
	"unsafe"

	B "github.com/sagernet/sing/common/bufio"
	"golang.org/x/sys/windows"
)

const (
	m02FIONREAD   = 0x4004667F
	m02SIOTCPINFO = 0xD8000027
)

type m02TCPInfoV0 struct {
	State             uint32
	Mss               uint32
	ConnectionTimeMs  uint64
	TimestampsEnabled uint8
	RttUs             uint32
	MinRttUs          uint32
	BytesInFlight     uint32
	Cwnd              uint32
	SndWnd            uint32
	RcvWnd            uint32
	RcvBuf            uint32
	BytesOut          uint64
	BytesIn           uint64
	BytesReordered    uint32
	BytesRetrans      uint32
	FastRetrans       uint32
	DupAcksIn         uint32
	TimeoutEpisodes   uint32
	SynRetrans        uint8
}

// relayTCPWithAccepted is relay("tcp") plus the accepted socket, so tests can
// confirm reset delivery with SIO_TCP_INFO without reading from the relay.
func relayTCPWithAccepted(t *testing.T) (a, b, x net.Conn, done chan error, cancel context.CancelFunc) {
	t.Helper()
	a, x = pair(t, "tcp")
	b, y := pair(t, "tcp")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done = make(chan error, 1)
	go func() { done <- B.CopyConn(ctx, x, y) }()
	for _, c := range []net.Conn{a, b} {
		if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	return a, b, x, done, cancel
}

// unreadTCPBytes returns FIONREAD for conn, without consuming the buffered data.
func unreadTCPBytes(conn net.Conn) (int, error) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return 0, fmt.Errorf("unreadTCPBytes: not a TCP connection: %T", conn)
	}
	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var available uint32
	var queryErr error
	if err := rawConn.Control(func(fd uintptr) {
		var returned uint32
		queryErr = windows.WSAIoctl(
			windows.Handle(fd),
			m02FIONREAD,
			nil,
			0,
			(*byte)(unsafe.Pointer(&available)),
			uint32(unsafe.Sizeof(available)),
			&returned,
			nil,
			0,
		)
	}); err != nil {
		return 0, err
	}
	return int(available), queryErr
}

func waitUnreadTCPBytes(t *testing.T, conn net.Conn, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		available, err := unreadTCPBytes(conn)
		if err != nil {
			t.Fatal(err)
		}
		if available == want {
			return
		}
		if available > want {
			t.Fatalf("unread TCP bytes = %d, want %d before linger close", available, want)
		}
		if time.Now().After(deadline) {
			t.Fatalf("unread TCP bytes = %d, want %d before linger close", available, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func tcpInfoState(conn net.Conn) (uint32, error) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return 0, fmt.Errorf("tcpInfoState: not a TCP connection: %T", conn)
	}
	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var state uint32
	var queryErr error
	if err := rawConn.Control(func(fd uintptr) {
		version := uint32(0)
		var info m02TCPInfoV0
		var returned uint32
		queryErr = windows.WSAIoctl(
			windows.Handle(fd),
			m02SIOTCPINFO,
			(*byte)(unsafe.Pointer(&version)),
			uint32(unsafe.Sizeof(version)),
			(*byte)(unsafe.Pointer(&info)),
			uint32(unsafe.Sizeof(info)),
			&returned,
			nil,
			0,
		)
		state = info.State
	}); err != nil {
		return 0, err
	}
	if queryErr != nil {
		return 0, queryErr
	}
	return state, nil
}

// waitTCPReset polls SIO_TCP_INFO until the accepted peer reaches state 0
// (CLOSED), which confirms the reset was observed by the socket provider.
func waitTCPReset(t *testing.T, conn net.Conn) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		state, err := tcpInfoState(conn)
		if err != nil {
			t.Fatal(err)
		}
		if state == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer TCP state = %d, want 0 (CLOSED) after reset", state)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestM02Reset(t *testing.T) {
	a, b, x, done, _ := relayTCPWithAccepted(t)
	send(t, a, b, "request")
	// After a's FIN, leave a response unread on the closing socket. Without
	// unread data, Windows may leave the connection in FIN_WAIT_2 and never
	// emit the reset this test needs.
	reply := []byte("response left unread")
	if n, err := b.Write(reply); err != nil || n != len(reply) {
		t.Fatalf("write reverse reply: n=%d err=%v", n, err)
	}
	waitUnreadTCPBytes(t, a, len(reply))
	if err := a.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatal(err)
	}
	a.Close()
	waitTCPReset(t, x)
	finish(t, done, nil, 33*time.Second)
}

func TestM02WindowsResetWithoutUnreadData(t *testing.T) {
	a, b, x, done, cancel := relayTCPWithAccepted(t)
	send(t, a, b, "request")
	time.Sleep(150 * time.Millisecond)
	available, err := unreadTCPBytes(a)
	if err != nil {
		t.Fatal(err)
	}
	if available != 0 {
		t.Fatalf("unread TCP bytes = %d, want 0 for negative control", available)
	}
	if err := a.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatal(err)
	}
	a.Close()
	time.Sleep(250 * time.Millisecond)
	state, err := tcpInfoState(x)
	if err != nil {
		t.Fatal(err)
	}
	if state == 0 {
		t.Fatalf("peer TCP state = 0 without unread data; Windows reset semantics changed (observed environment: Windows build 19044)")
	}
	select {
	case err := <-done:
		t.Fatalf("relay completed without a reset: %v", err)
	default:
	}
	time.Sleep(750 * time.Millisecond)
	state, err = tcpInfoState(x)
	if err != nil {
		t.Fatal(err)
	}
	if state == 0 {
		t.Fatalf("peer TCP state = 0 without unread data after 1s; Windows reset semantics changed (observed environment: Windows build 19044)")
	}
	select {
	case err := <-done:
		t.Fatalf("relay completed without a reset: %v", err)
	default:
	}
	cancel()
	finish(t, done, context.Canceled, time.Second)
}

func TestM02WindowsUnixIdlePeerFullClose(t *testing.T) {
	a, b, done, cancel := relay(t, "unix")
	send(t, a, b, "request")
	select {
	case err := <-done:
		t.Fatalf("relay completed from a one-way FIN: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	a.Close()
	select {
	case err := <-done:
		t.Fatalf("relay completed after idle Windows AF_UNIX peer full close: %v; revisit the documented limitation", err)
	case <-time.After(time.Second):
	}
	// Cancellation must promptly release the otherwise idle relay.
	cancel()
	finish(t, done, context.Canceled, time.Second)
}
