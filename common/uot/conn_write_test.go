package uot

import (
	"net"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// countingConn records the bytes written through it so a test can assert that two packets produce two
// framed sends without the writer being rebuilt in between.
type countingConn struct {
	net.Conn
	writes [][]byte
}

func (c *countingConn) Write(p []byte) (int, error) {
	copied := make([]byte, len(p))
	copy(copied, p)
	c.writes = append(c.writes, copied)
	return len(p), nil
}

func (c *countingConn) Read(_ []byte) (int, error) { return 0, nil }

func (c *countingConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}

func (c *countingConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 2}
}

// connectPayloadBuffer is the shape the copy engine hands to WritePacket: the
// destination's advertised FrontHeadroom (2 bytes for the length prefix on a
// connected UoT connection) is already reserved. WritePacket writes that header in
// place; a bare buf.As has zero front headroom and violates the contract.
func connectPayloadBuffer(payload []byte) *buf.Buffer {
	buffer := buf.NewSize(uotConnFrontHeadroomConnected + len(payload))
	buffer.Resize(uotConnFrontHeadroomConnected, 0)
	_, _ = buffer.Write(payload)
	return buffer
}

const uotConnFrontHeadroomConnected = 2

// TestWritePacketReusesOneVectorisedWriter guards the change that kept vectorised writes alive over a
// lazily created connection: the writer must be built once and reused, not rebuilt per packet.
//
// Why it matters beyond tidiness: bufio.NewVectorisedWriter inspects the underlying conn to decide
// whether it can use writev. Rebuilding it per packet re-runs that inspection and, on the wrapper this
// package is handed, silently downgrades to separate writes - the exact regression the upstream commit
// was fixing. Before this test the package had no test files at all, so nothing would have noticed.
func TestWritePacketReusesOneVectorisedWriter(t *testing.T) {
	conn := &countingConn{}
	uotConn := NewConn(conn, Request{IsConnect: true})

	if err := uotConn.WritePacket(connectPayloadBuffer([]byte("first")), M.Socksaddr{}); err != nil {
		t.Fatalf("first WritePacket: %v", err)
	}
	if uotConn.writer == nil {
		t.Fatal("WritePacket returned without creating the vectorised writer")
	}
	firstWriter := uotConn.writer
	writesAfterFirst := len(conn.writes)

	if err := uotConn.WritePacket(connectPayloadBuffer([]byte("second")), M.Socksaddr{}); err != nil {
		t.Fatalf("second WritePacket: %v", err)
	}
	if uotConn.writer != firstWriter {
		t.Fatal("the vectorised writer was rebuilt for the second packet; it must be created once")
	}
	if len(conn.writes) <= writesAfterFirst {
		t.Fatalf("the second packet produced no write (%d before, %d after)", writesAfterFirst, len(conn.writes))
	}

	// Both payloads must actually reach the connection, framed by the two-byte length header.
	all := make([]byte, 0, 32)
	for _, write := range conn.writes {
		all = append(all, write...)
	}
	for _, payload := range []string{"first", "second"} {
		found := false
		for index := 0; index+len(payload) <= len(all); index++ {
			if string(all[index:index+len(payload)]) == payload {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("payload %q never reached the connection; got %q", payload, all)
		}
	}
}

// TestWritePacketFramesAConnectPayload pins the on-wire shape for a connect request: a two-byte length
// header followed by the payload, with no address field. Address framing for the non-connect case is
// covered indirectly by the destination round-trip; this one exists so a header regression fails here
// rather than in a live tunnel.
func TestWritePacketFramesAConnectPayload(t *testing.T) {
	conn := &countingConn{}
	uotConn := NewConn(conn, Request{IsConnect: true})

	payload := []byte("abcd")
	if err := uotConn.WritePacket(connectPayloadBuffer(payload), M.Socksaddr{}); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}

	framed := make([]byte, 0, 8)
	for _, write := range conn.writes {
		framed = append(framed, write...)
	}
	if len(framed) < 2 {
		t.Fatalf("nothing framed on the wire: %q", framed)
	}
	length := int(framed[0])<<8 | int(framed[1])
	if length != len(payload) {
		t.Fatalf("the length header says %d, want %d (wire %q)", length, len(payload), framed)
	}
	if len(framed) < 2+len(payload) || string(framed[2:2+len(payload)]) != string(payload) {
		t.Fatalf("the payload does not follow its header: wire %q", framed)
	}
}
