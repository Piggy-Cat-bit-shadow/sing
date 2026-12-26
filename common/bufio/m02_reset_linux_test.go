//go:build linux

package bufio_test

import (
	"net"
	"testing"
	"time"
)

func TestM02Reset(t *testing.T) {
	a, b, done, _ := relay(t, "tcp")
	send(t, a, b, "request")
	time.Sleep(150 * time.Millisecond)
	if err := a.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatal(err)
	}
	a.Close()
	finish(t, done, nil, time.Second)
}
