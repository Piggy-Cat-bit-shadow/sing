// M-04 production-path regressions absorbed from the independent review probes.

package uot

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type m04UOTAllocator struct {
	access sync.Mutex
	inner  buf.Allocator
	gets   int
	puts   int
}

func (a *m04UOTAllocator) Get(size int) []byte {
	data := a.inner.Get(size)
	if data != nil {
		a.access.Lock()
		a.gets++
		a.access.Unlock()
	}
	return data
}

func (a *m04UOTAllocator) Put(data []byte) error {
	err := a.inner.Put(data)
	if err == nil && data != nil {
		a.access.Lock()
		a.puts++
		a.access.Unlock()
	}
	return err
}

func (a *m04UOTAllocator) snapshot() (live, gets, puts int) {
	a.access.Lock()
	defer a.access.Unlock()
	return a.gets - a.puts, a.gets, a.puts
}

func m04UOTInstallCounting(t *testing.T) *m04UOTAllocator {
	t.Helper()
	tracker := &m04UOTAllocator{inner: buf.DefaultAllocator}
	buf.DefaultAllocator = tracker
	t.Cleanup(func() { buf.DefaultAllocator = tracker.inner })
	return tracker
}

func m04UOTBuffer(payload string) *buf.Buffer {
	buffer := buf.NewSize(2 + len(payload))
	buffer.Resize(2, 0)
	if payload != "" {
		if _, err := buffer.WriteString(payload); err != nil {
			panic(err)
		}
	}
	return buffer
}

func m04UOTWire(payloads ...string) []byte {
	var wire []byte
	for _, payload := range payloads {
		size := len(payload)
		wire = append(wire, byte(size>>8), byte(size))
		wire = append(wire, payload...)
	}
	return wire
}

func m04UOTTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	type acceptResult struct {
		conn *net.TCPConn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := listener.AcceptTCP()
		accepted <- acceptResult{conn: conn, err: err}
	}()
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-accepted:
		if result.err != nil {
			client.Close()
			t.Fatal(result.err)
		}
		t.Cleanup(func() {
			_ = client.Close()
			_ = result.conn.Close()
		})
		return client, result.conn
	case <-time.After(3 * time.Second):
		client.Close()
		t.Fatal("local TCP accept timed out")
		return nil, nil
	}
}

func m04UOTLegacyBound(t *testing.T, conn *net.TCPConn) N.ConnectedPacketBatchWriter {
	t.Helper()
	destination := M.ParseSocksaddr("192.0.2.1:5353")
	uotConn := NewConn(conn, Request{IsConnect: true, Destination: destination})
	bound := bufio.NewBindPacketConn(uotConn, destination)
	unbound := bufio.NewUnbindPacketConn(bound)
	creator, ok := unbound.(N.ConnectedPacketBatchWriteCreator)
	if !ok {
		t.Fatalf("legacy bound writer lost creator: %T", unbound)
	}
	writer, created := creator.CreateConnectedPacketBatchWriter()
	if !created || writer == nil {
		t.Fatalf("legacy UOT bound batch writer unavailable: created=%v writer=%T", created, writer)
	}
	return writer
}

func m04UOTLegacyUnbound(t *testing.T, conn *net.TCPConn) N.NetPacketConn {
	t.Helper()
	destination := M.ParseSocksaddr("192.0.2.1:5353")
	uotConn := NewConn(conn, Request{IsConnect: true, Destination: destination})
	bound := bufio.NewBindPacketConn(uotConn, destination)
	return bufio.NewUnbindPacketConn(bound)
}

type m04UOTBatchSource struct {
	payloads []string
	used     bool
}

func (s *m04UOTBatchSource) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, io.EOF
}

func (s *m04UOTBatchSource) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (s *m04UOTBatchSource) WaitReadPackets() ([]*buf.Buffer, []M.Socksaddr, error) {
	if s.used {
		return nil, nil, io.EOF
	}
	s.used = true
	buffers := make([]*buf.Buffer, len(s.payloads))
	destinations := make([]M.Socksaddr, len(s.payloads))
	for index, payload := range s.payloads {
		buffers[index] = m04UOTBuffer(payload)
		destinations[index] = M.ParseSocksaddr("192.0.2.1:5353")
	}
	return buffers, destinations, nil
}

func TestM04ProdPathUOTLegacyBoundZeroDatagrams(t *testing.T) {
	t.Run("mixed", func(t *testing.T) {
		tracker := m04UOTInstallCounting(t)
		live, _, _ := tracker.snapshot()
		if live != 0 {
			t.Fatalf("baseline live=%d", live)
		}
		client, server := m04UOTTCPPair(t)
		writer := m04UOTLegacyBound(t, client)
		payloads := []string{"", "a", "", "", "zz"}
		_, beforeGets, beforePuts := tracker.snapshot()
		buffers := make([]*buf.Buffer, len(payloads))
		for index, payload := range payloads {
			buffers[index] = m04UOTBuffer(payload)
		}
		want := m04UOTWire(payloads...)
		server.SetReadDeadline(time.Now().Add(3 * time.Second))
		type readResult struct {
			data []byte
			err  error
		}
		readDone := make(chan readResult, 1)
		go func() {
			data := make([]byte, len(want))
			_, err := io.ReadFull(server, data)
			readDone <- readResult{data: data, err: err}
		}()
		if err := writer.WriteConnectedPacketBatch(buffers); err != nil {
			t.Fatalf("bound legacy UOT batch: %v", err)
		}
		result := <-readDone
		if result.err != nil {
			t.Fatalf("framed UOT read: %v (got %x, want %x)", result.err, result.data, want)
		}
		if !bytes.Equal(result.data, want) {
			t.Fatalf("UOT wire=%x, want %x", result.data, want)
		}
		live, afterGets, afterPuts := tracker.snapshot()
		if live != 0 || afterGets-beforeGets != len(payloads) || afterPuts-beforePuts != len(payloads) {
			t.Fatalf("ownership live=%d gets=%d puts=%d, want 0/%d/%d", live, afterGets-beforeGets, afterPuts-beforePuts, len(payloads), len(payloads))
		}
		for index, buffer := range buffers {
			if buffer.Cap() != 0 {
				t.Fatalf("after UOT batch buffer %d still has cap=%d", index, buffer.Cap())
			}
		}
	})

	t.Run("all-empty", func(t *testing.T) {
		tracker := m04UOTInstallCounting(t)
		client, server := m04UOTTCPPair(t)
		writer := m04UOTLegacyBound(t, client)
		payloads := []string{"", "", "", ""}
		_, beforeGets, beforePuts := tracker.snapshot()
		buffers := make([]*buf.Buffer, len(payloads))
		for index := range buffers {
			buffers[index] = m04UOTBuffer("")
		}
		want := m04UOTWire(payloads...)
		server.SetReadDeadline(time.Now().Add(2 * time.Second))
		type readResult struct {
			data []byte
			err  error
		}
		readDone := make(chan readResult, 1)
		go func() {
			data := make([]byte, len(want))
			_, err := io.ReadFull(server, data)
			readDone <- readResult{data: data, err: err}
		}()
		err := writer.WriteConnectedPacketBatch(buffers)
		if err != nil {
			t.Fatalf("all-empty legacy UOT batch: %v", err)
		}
		result := <-readDone
		if result.err != nil {
			t.Fatalf("all-empty UOT wire missing: %v (got %x, want %x)", result.err, result.data, want)
		}
		if !bytes.Equal(result.data, want) {
			t.Fatalf("UOT wire=%x, want %x", result.data, want)
		}
		live, afterGets, afterPuts := tracker.snapshot()
		if live != 0 || afterGets-beforeGets != len(payloads) || afterPuts-beforePuts != len(payloads) {
			t.Fatalf("ownership live=%d gets=%d puts=%d, want 0/%d/%d", live, afterGets-beforeGets, afterPuts-beforePuts, len(payloads), len(payloads))
		}
		for index, buffer := range buffers {
			if buffer.Cap() != 0 {
				t.Fatalf("after all-empty UOT batch buffer %d still has cap=%d", index, buffer.Cap())
			}
		}
	})
}

func TestM04ProdPathUOTLegacyBoundFailureAfterClose(t *testing.T) {
	tracker := m04UOTInstallCounting(t)
	live, _, _ := tracker.snapshot()
	if live != 0 {
		t.Fatalf("baseline live=%d", live)
	}
	client, _ := m04UOTTCPPair(t)
	writer := m04UOTLegacyBound(t, client)
	_, beforeGets, beforePuts := tracker.snapshot()
	buffers := []*buf.Buffer{m04UOTBuffer(""), m04UOTBuffer("closed"), m04UOTBuffer("")}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	err := writer.WriteConnectedPacketBatch(buffers)
	if err == nil {
		t.Fatal("batch after close returned nil")
	}
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("batch after close error=%v (%T), want net.ErrClosed semantics", err, err)
	}
	for index, buffer := range buffers {
		if buffer.Cap() != 0 {
			t.Fatalf("closed UOT batch leaked buffer %d cap=%d", index, buffer.Cap())
		}
	}
	afterLive, afterGets, afterPuts := tracker.snapshot()
	if afterLive != 0 || afterGets-beforeGets != len(buffers) || afterPuts-beforePuts != len(buffers) {
		t.Fatalf("after closed UOT batch live=%d gets=%d puts=%d, want 0/%d/%d", afterLive, afterGets-beforeGets, afterPuts-beforePuts, len(buffers), len(buffers))
	}
}

func TestM04ProdPathUOTLegacyBoundEncodeFailureOwnership(t *testing.T) {
	tracker := m04UOTInstallCounting(t)
	live, _, _ := tracker.snapshot()
	if live != 0 {
		t.Fatalf("baseline live=%d", live)
	}
	client, _ := m04UOTTCPPair(t)
	writer := m04UOTLegacyBound(t, client)
	_, beforeGets, beforePuts := tracker.snapshot()
	buffers := []*buf.Buffer{m04UOTBuffer(""), m04UOTBuffer(strings.Repeat("x", 65536)), m04UOTBuffer("")}
	for index, buffer := range buffers {
		if buffer.Cap() == 0 {
			t.Fatalf("buffer %d was released before inner encode", index)
		}
	}
	err := writer.WriteConnectedPacketBatch(buffers)
	if err == nil || !strings.Contains(fmt.Sprint(err), "UoT payload too large") {
		t.Fatalf("oversize batch error=%v, want UOT payload-too-large", err)
	}
	for index, buffer := range buffers {
		if buffer.Cap() != 0 {
			t.Fatalf("encode-failure batch leaked buffer %d cap=%d", index, buffer.Cap())
		}
	}
	afterLive, afterGets, afterPuts := tracker.snapshot()
	if afterLive != 0 || afterGets-beforeGets != len(buffers) || afterPuts-beforePuts != len(buffers) {
		t.Fatalf("after encode failure live=%d gets=%d puts=%d, want 0/%d/%d", afterLive, afterGets-beforeGets, afterPuts-beforePuts, len(buffers), len(buffers))
	}
}

func TestM04ProdPathUOTLegacyThroughCopyPacket(t *testing.T) {
	tracker := m04UOTInstallCounting(t)
	live, _, _ := tracker.snapshot()
	if live != 0 {
		t.Fatalf("baseline live=%d", live)
	}
	client, server := m04UOTTCPPair(t)
	destination := m04UOTLegacyUnbound(t, client)
	payloads := []string{"", "a", "", "", "zz"}
	source := &m04UOTBatchSource{payloads: payloads}
	want := m04UOTWire(payloads...)
	_, beforeGets, beforePuts := tracker.snapshot()
	server.SetReadDeadline(time.Now().Add(3 * time.Second))
	type readResult struct {
		data []byte
		err  error
	}
	readDone := make(chan readResult, 1)
	go func() {
		data := make([]byte, len(want))
		_, err := io.ReadFull(server, data)
		readDone <- readResult{data: data, err: err}
	}()
	var readBytes, writeBytes int64
	n, err := bufio.CopyPacketWithCounters(
		destination,
		source,
		source,
		[]N.CountFunc{func(value int64) { readBytes += value }},
		[]N.CountFunc{func(value int64) { writeBytes += value }},
	)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("CopyPacketWithCounters error=%v, want io.EOF at batch source end", err)
	}
	result := <-readDone
	if result.err != nil {
		t.Fatalf("copy-loop UOT wire missing: %v (read %x, want %x)", result.err, result.data, want)
	}
	if !bytes.Equal(result.data, want) {
		t.Fatalf("copy-loop UOT wire=%x, want %x", result.data, want)
	}
	if n != 3 || readBytes != 3 || writeBytes != 3 {
		t.Fatalf("copy counts n/read/write=%d/%d/%d, want 3/3/3 (zero-length frames carry no bytes but must be sent)", n, readBytes, writeBytes)
	}
	live, afterGets, afterPuts := tracker.snapshot()
	if live != 0 || afterGets-beforeGets != len(payloads) || afterPuts-beforePuts != len(payloads) {
		t.Fatalf("copy-loop ownership live=%d gets=%d puts=%d, want 0/%d/%d", live, afterGets-beforeGets, afterPuts-beforePuts, len(payloads), len(payloads))
	}
}
