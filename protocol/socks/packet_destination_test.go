package socks

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio/deadline"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func encodeAssociateDatagram(t *testing.T, destination M.Socksaddr, payload string) []byte {
	t.Helper()
	var frame bytes.Buffer
	frame.Write([]byte{0, 0, 0}) // RSV, RSV, FRAG
	if err := M.SocksaddrSerializer.WriteAddrPort(&frame, destination); err != nil {
		t.Fatalf("encode destination: %v", err)
	}
	frame.WriteString(payload)
	return frame.Bytes()
}

// frameReaderConn is a net.Conn whose Read returns ONE framed datagram per call.
// A SOCKS5 UDP ASSOCIATE association carries datagram boundaries on its stream, so a
// plain bytes.Reader (which would merge all frames into one read) is the wrong shape.
type frameReaderConn struct {
	access sync.Mutex
	frames [][]byte
}

func (c *frameReaderConn) Read(p []byte) (int, error) {
	c.access.Lock()
	defer c.access.Unlock()
	if len(c.frames) == 0 {
		return 0, io.EOF
	}
	frame := c.frames[0]
	n := copy(p, frame)
	if n == len(frame) {
		c.frames = c.frames[1:]
	} else {
		c.frames[0] = frame[n:]
	}
	return n, nil
}

func (c *frameReaderConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *frameReaderConn) Close() error                     { return nil }
func (c *frameReaderConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *frameReaderConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *frameReaderConn) SetDeadline(time.Time) error      { return nil }
func (c *frameReaderConn) SetReadDeadline(time.Time) error  { return nil }
func (c *frameReaderConn) SetWriteDeadline(time.Time) error { return nil }

func newAssociateStream(t *testing.T, frames [][]byte) *AssociatePacketConn {
	t.Helper()
	conn := &frameReaderConn{frames: frames}
	return NewAssociatePacketConn(conn, M.Socksaddr{}, conn)
}

func readAssociateThrough(conn N.NetPacketConn, method string) (M.Socksaddr, []byte, int, error) {
	if method == "ReadPacket" {
		buffer := buf.NewSize(2048)
		destination, err := conn.ReadPacket(buffer)
		payload := append([]byte(nil), buffer.Bytes()...)
		n := buffer.Len()
		buffer.Release()
		return destination, payload, n, err
	}
	p := make([]byte, 2048)
	n, addr, err := conn.ReadFrom(p)
	if err != nil {
		return M.Socksaddr{}, nil, n, err
	}
	return M.SocksaddrFromNet(addr), append([]byte(nil), p[:n]...), n, nil
}

// TestAssociatePacketConnPreservesDestinations covers the SOCKS5 UDP ASSOCIATE
// datagram parser both directly and under the deadline wrappers. The domain
// destination has to survive ReadFrom's net.Addr boundary as well as ReadPacket:
// the fallback reader delegates ReadFrom straight to this connection when no
// deadline is armed.
func TestAssociatePacketConnPreservesDestinations(t *testing.T) {
	domain := M.ParseSocksaddrHostPort("associate-first.example", 12001)
	ip := M.ParseSocksaddrHostPort("192.0.2.88", 12002)
	secondDomain := M.ParseSocksaddrHostPort("associate-second.example", 12003)
	type chainCase struct {
		name string
		wrap func(N.NetPacketConn) N.NetPacketConn
		arm  bool
	}
	chains := []chainCase{
		{"raw", func(conn N.NetPacketConn) N.NetPacketConn { return conn }, false},
		{"deadline-armed", deadline.NewPacketConn, true},
		{"fallback", deadline.NewFallbackPacketConn, false},
		{"fallback-armed", deadline.NewFallbackPacketConn, true},
	}
	for _, chain := range chains {
		chain := chain
		for _, method := range []string{"ReadPacket", "ReadFrom"} {
			method := method
			t.Run(chain.name+"/"+method, func(t *testing.T) {
				associate := newAssociateStream(t, [][]byte{
					encodeAssociateDatagram(t, domain, "first"),
					encodeAssociateDatagram(t, ip, "second"),
					encodeAssociateDatagram(t, secondDomain, "third"),
				})
				conn := chain.wrap(associate)
				if chain.arm {
					if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
						t.Fatalf("SetReadDeadline: %v", err)
					}
					t.Cleanup(func() { _ = conn.SetReadDeadline(time.Time{}) })
				}
				for index, want := range []struct {
					destination M.Socksaddr
					payload     string
				}{{domain, "first"}, {ip, "second"}, {secondDomain, "third"}} {
					got, payload, n, err := readAssociateThrough(conn, method)
					if err != nil {
						t.Fatalf("packet %d %s: %v", index, method, err)
					}
					if got != want.destination {
						t.Fatalf("packet %d %s destination = %v (domain=%v), want %v",
							index, method, got, got.IsDomain(), want.destination)
					}
					if string(payload) != want.payload || n != len(want.payload) {
						t.Fatalf("packet %d %s payload = %q (n=%d), want %q",
							index, method, payload, n, want.payload)
					}
				}
			})
		}
	}
}
