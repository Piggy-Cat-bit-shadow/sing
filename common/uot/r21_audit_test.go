package uot

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// r21RecordingConn is a net.Conn whose writes are captured under a lock so concurrent
// tests can inspect every byte handed to the transport.
type r21RecordingConn struct {
	net.Conn
	mu     sync.Mutex
	writes [][]byte
}

// r21BytesConn supplies a byte reader as the net.Conn read side.
type r21BytesConn struct {
	io.Reader
	net.Conn
}

func (c *r21BytesConn) Read(p []byte) (int, error) { return c.Reader.Read(p) }

func (c *r21RecordingConn) Write(p []byte) (int, error) {
	copied := append([]byte(nil), p...)
	c.mu.Lock()
	c.writes = append(c.writes, copied)
	c.mu.Unlock()
	return len(p), nil
}

func (c *r21RecordingConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *r21RecordingConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}
func (c *r21RecordingConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 2}
}
func (c *r21RecordingConn) SetDeadline(time.Time) error      { return nil }
func (c *r21RecordingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *r21RecordingConn) SetWriteDeadline(time.Time) error { return nil }
func (c *r21RecordingConn) Close() error                     { return nil }

func (c *r21RecordingConn) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var joined []byte
	for _, write := range c.writes {
		joined = append(joined, write...)
	}
	return joined
}

func r21PacketBuffer(t *testing.T, frontHeadroom int, payload []byte) *buf.Buffer {
	t.Helper()
	buffer := buf.NewSize(frontHeadroom + len(payload))
	buffer.Resize(frontHeadroom, 0)
	if _, err := buffer.Write(payload); err != nil {
		t.Fatal(err)
	}
	return buffer
}

// TestAuditUOTRejectsPayloadOverflowingTheLengthField pins the 16-bit frame length
// boundary: a payload of 65536 used to wrap the header to zero while still writing the
// full payload, returning success and leaving the peer unable to find the next frame.
func TestAuditUOTRejectsPayloadOverflowingTheLengthField(t *testing.T) {
	recorder := &r21RecordingConn{}
	conn := NewConn(recorder, Request{IsConnect: true})

	oversized := r21PacketBuffer(t, conn.FrontHeadroom(), make([]byte, 65536))
	err := conn.WritePacket(oversized, M.Socksaddr{})
	if err == nil {
		t.Fatal("WritePacket accepted a 65536 byte payload whose length cannot be encoded")
	}
	if got := len(recorder.bytes()); got != 0 {
		t.Fatalf("oversized packet wrote %d bytes before failing", got)
	}
	if oversized.Len() != 0 {
		t.Fatalf("rejected packet buffer was not released; len=%d", oversized.Len())
	}

	maxPayload := bytes.Repeat([]byte{'q'}, 65535)
	if err = conn.WritePacket(r21PacketBuffer(t, conn.FrontHeadroom(), maxPayload), M.Socksaddr{}); err != nil {
		t.Fatalf("maximum payload rejected: %v", err)
	}
	wire := recorder.bytes()
	if len(wire) != 2+len(maxPayload) {
		t.Fatalf("wire length = %d, want %d", len(wire), 2+len(maxPayload))
	}
	if declared := binary.BigEndian.Uint16(wire[:2]); int(declared) != len(maxPayload) {
		t.Fatalf("declared length = %d, want %d", declared, len(maxPayload))
	}

	// Batch writers must reject the whole batch before any write and release every
	// buffer they own.
	batchRecorder := &r21RecordingConn{}
	batchConn := NewConn(batchRecorder, Request{IsConnect: true})
	first := r21PacketBuffer(t, batchConn.FrontHeadroom(), []byte("ok"))
	second := r21PacketBuffer(t, batchConn.FrontHeadroom(), make([]byte, 65536))
	err = batchConn.WriteConnectedPacketBatch([]*buf.Buffer{first, second})
	if err == nil {
		t.Fatal("WriteConnectedPacketBatch accepted an oversized packet")
	}
	if got := len(batchRecorder.bytes()); got != 0 {
		t.Fatalf("failed batch wrote %d bytes", got)
	}
	if first.Len() != 0 || second.Len() != 0 {
		t.Fatalf("failed batch leaked buffers: %d %d", first.Len(), second.Len())
	}
}

// TestAuditUOTServerConnMalformedRequestCloses pins the lifecycle of the request
// preamble: on a malformed request the input loop returned without closing the pipes or
// the packet connection, so the session stayed alive and blocked forever.
func TestAuditUOTServerConnMalformedRequestCloses(t *testing.T) {
	packetConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverConn := NewServerConn(packetConn, Version)
	t.Cleanup(func() { _ = serverConn.Close() })

	writeDone := make(chan error, 1)
	go func() {
		// IsConnect=true followed by an unknown address family byte.
		_, writeErr := serverConn.Write([]byte{1, 0x7f})
		writeDone <- writeErr
	}()
	select {
	case <-writeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("request write blocked")
	}

	readDone := make(chan error, 1)
	go func() {
		_, readErr := serverConn.Read(make([]byte, 8))
		readDone <- readErr
	}()
	select {
	case readErr := <-readDone:
		if readErr == nil {
			t.Fatal("Read returned nil error after malformed request")
		}
	case <-time.After(2 * time.Second):
		_ = serverConn.Close()
		t.Fatal("Read stayed blocked after a malformed UoT request; session was not closed")
	}
	if _, writeErr := serverConn.Write([]byte("x")); writeErr == nil {
		t.Fatal("Write succeeded after the session closed")
	}
}

// TestAuditUOTServerConnSkipsUnresolvableDatagram feeds an unconnected session a
// datagram whose destination cannot be resolved, followed by a valid datagram. The
// failed resolution must still consume that datagram's length and payload; otherwise
// the next address parser reads the length as a family byte and the stream is lost.
func TestAuditUOTServerConnSkipsUnresolvableDatagram(t *testing.T) {
	outbound, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		_ = outbound.Close()
		t.Fatal(err)
	}
	defer peer.Close()
	serverConn := NewServerConn(outbound, Version)
	t.Cleanup(func() { _ = serverConn.Close() })

	var stream bytes.Buffer
	request, err := EncodeRequest(Request{Destination: M.ParseSocksaddr("127.0.0.1:53")})
	if err != nil {
		t.Fatal(err)
	}
	stream.Write(request.Bytes())
	request.Release()

	// The NUL in the hostname makes ResolveUDPAddr fail immediately without DNS.
	badDestination := M.Socksaddr{Fqdn: "\x00bad", Port: 53}
	if err = AddrParser.WriteAddrPort(&stream, badDestination); err != nil {
		t.Fatal(err)
	}
	_ = binary.Write(&stream, binary.BigEndian, uint16(4))
	stream.WriteString("drop")

	goodDestination := M.SocksaddrFromNet(peer.LocalAddr())
	if err = AddrParser.WriteAddrPort(&stream, goodDestination); err != nil {
		t.Fatal(err)
	}
	_ = binary.Write(&stream, binary.BigEndian, uint16(5))
	stream.WriteString("alive")

	writeDone := make(chan struct{})
	go func() {
		_, _ = serverConn.Write(stream.Bytes())
		close(writeDone)
	}()
	if err = peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	received := make([]byte, 64)
	n, _, readErr := peer.ReadFrom(received)
	if readErr != nil {
		_ = serverConn.Close()
		t.Fatalf("valid datagram after an unresolvable one was lost (framing desynced): %v", readErr)
	}
	if string(received[:n]) != "alive" {
		t.Fatalf("received %q, want alive", received[:n])
	}
	select {
	case <-writeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("input write blocked")
	}
}

// TestAuditUOTConcurrentWritesStayFramed drives many writers through the conn's write
// lock and parses the result back: every frame must carry exactly one length header and
// one whole payload, with no interleaving.
func TestAuditUOTConcurrentWritesStayFramed(t *testing.T) {
	recorder := &r21RecordingConn{}
	conn := NewConn(recorder, Request{IsConnect: true})
	const writers = 16
	const perWriter = 4
	var wg sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		writer := writer
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := 0; index < perWriter; index++ {
				payload := []byte(strings.Repeat(string(rune('a'+writer)), 64+index))
				if err := conn.WritePacket(r21PacketBuffer(t, conn.FrontHeadroom(), payload), M.Socksaddr{}); err != nil {
					t.Errorf("writer %d: %v", writer, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	wire := recorder.bytes()
	frames := 0
	for len(wire) > 0 {
		if len(wire) < 2 {
			t.Fatalf("truncated frame header at frame %d", frames)
		}
		length := int(binary.BigEndian.Uint16(wire[:2]))
		wire = wire[2:]
		if length < 64 || length >= 64+perWriter || len(wire) < length {
			t.Fatalf("corrupt frame %d: length %d, remaining %d", frames, length, len(wire))
		}
		wire = wire[length:]
		frames++
	}
	if frames != writers*perWriter {
		t.Fatalf("parsed %d frames, want %d", frames, writers*perWriter)
	}
}

// TestAuditUOTLazyRequestWrittenOnce checks the lazy handshake: the request preamble is
// sent exactly once, before the first datagram, under concurrent writers.
func TestAuditUOTLazyRequestWrittenOnce(t *testing.T) {
	recorder := &r21RecordingConn{}
	destination := M.ParseSocksaddr("lazy.example:5353")
	conn := NewLazyConn(recorder, Request{IsConnect: true, Destination: destination})
	const writers = 8
	var wg sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		writer := writer
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := []byte{byte(writer)}
			if err := conn.WritePacket(r21PacketBuffer(t, conn.FrontHeadroom(), payload), destination); err != nil {
				t.Errorf("writer %d: %v", writer, err)
			}
		}()
	}
	wg.Wait()
	wire := recorder.bytes()
	requestBuffer, err := EncodeRequest(Request{IsConnect: true, Destination: destination})
	if err != nil {
		t.Fatal(err)
	}
	requestBytes := requestBuffer.Bytes()
	if !bytes.HasPrefix(wire, requestBytes) {
		t.Fatalf("wire does not start with the UoT request: %x", wire)
	}
	if got := bytes.Count(wire, requestBytes); got != 1 {
		t.Fatalf("request preamble appears %d times, want once", got)
	}
	rest := wire[len(requestBytes):]
	for got := 0; got < writers; got++ {
		if len(rest) < 3 {
			t.Fatalf("truncated datagram %d: %x", got, rest)
		}
		length := int(binary.BigEndian.Uint16(rest[:2]))
		if length != 1 || len(rest) < 2+length {
			t.Fatalf("corrupt datagram %d: length=%d remaining=%d", got, length, len(rest))
		}
		rest = rest[2+length:]
	}
	if len(rest) != 0 {
		t.Fatalf("trailing bytes after frames: %x", rest)
	}
}

// TestAuditUOTReadClosesWhileHandshakeBlocked covers cancellation: a reader blocked on
// a stream that never delivers a frame must be released by Close.
func TestAuditUOTReadClosesWhileHandshakeBlocked(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	conn := NewConn(client, Request{IsConnect: true})
	readDone := make(chan error, 1)
	go func() {
		_, err := conn.ReadPacket(buf.NewPacket())
		readDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err := conn.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("read returned nil error after close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked ReadPacket did not return after Close")
	}
}

// TestAuditUOTUnconnectedDestinationRoundTrip composes the public writer and reader:
// a domain destination survives the frame, in order, for both ReadPacket and ReadFrom.
func TestAuditUOTUnconnectedDestinationRoundTrip(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	writerConn := NewConn(client, Request{})
	readerConn := NewConn(server, Request{})
	destination := M.ParseSocksaddr("idn.例子.example:443")
	payload := []byte("payload")
	go func() {
		_ = writerConn.WritePacket(r21PacketBuffer(t, writerConn.FrontHeadroom(), payload), destination)
	}()
	received := buf.NewSize(256)
	gotDestination, err := readerConn.ReadPacket(received)
	if err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if gotDestination != destination || !bytes.Equal(received.Bytes(), payload) {
		t.Fatalf("round trip = (%v, %q), want (%v, %q)", gotDestination, received.Bytes(), destination, payload)
	}
	received.Release()

	// Larger-than-address payload in an unconnected WriteTo must carry a valid
	// address header and length.
	recorder := &r21RecordingConn{}
	writer := NewConn(recorder, Request{})
	if _, err = writer.WriteTo([]byte("abc"), destination.NetAddr()); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	reader := NewConn(&r21BytesConn{Reader: bytes.NewReader(recorder.bytes())}, Request{})
	packet := buf.NewSize(64)
	parsed, err := reader.ReadPacket(packet)
	if err != nil {
		t.Fatalf("parse written frame: %v", err)
	}
	if parsed != destination || string(packet.Bytes()) != "abc" {
		t.Fatalf("WriteTo frame = (%v, %q)", parsed, packet.Bytes())
	}
	packet.Release()
}
