//go:build linux

package bufio_test

import (
	"testing"
	"time"
)

func TestM02UnixPeerClose(t *testing.T) {
	a, b, done, _ := relay(t, "unix")
	send(t, a, b, "request")
	time.Sleep(150 * time.Millisecond)
	a.Close()
	finish(t, done, nil, time.Second)
}
