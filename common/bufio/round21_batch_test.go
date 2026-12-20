package bufio

import (
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// round21DetailedBatchError is a deliberately test-local implementation of the
// per-packet result a batch writer may attach to an error. The production copy
// loop must use it when deciding which lengths were delivered.
type round21DetailedBatchError struct {
	cause     error
	delivered []bool
}

func (e *round21DetailedBatchError) Error() string                { return e.cause.Error() }
func (e *round21DetailedBatchError) Unwrap() error                { return e.cause }
func (e *round21DetailedBatchError) packetBatchDelivered() []bool { return e.delivered }

type round21BatchBehavior struct {
	calls       int
	payloads    [][]byte
	rawErr      error
	detailedErr error
	delivered   []bool
}

func (b *round21BatchBehavior) write(buffers []*buf.Buffer) error {
	b.calls++
	for _, buffer := range buffers {
		b.payloads = append(b.payloads, append([]byte(nil), buffer.Bytes()...))
	}
	// Batch writers own the buffers and release them on success and on error.
	buf.ReleaseMulti(buffers)
	if b.detailedErr != nil {
		return &round21DetailedBatchError{cause: b.detailedErr, delivered: append([]bool(nil), b.delivered...)}
	}
	return b.rawErr
}

type round21BatchWriter struct {
	behavior *round21BatchBehavior
}

func (w *round21BatchWriter) WritePacket(*buf.Buffer, M.Socksaddr) error {
	return errors.New("round21: single WritePacket must not be used on the batch path")
}

func (w *round21BatchWriter) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	return w.behavior.write(buffers)
}

type round21ConnectedBatchWriter struct {
	behavior *round21BatchBehavior
}

func (w *round21ConnectedBatchWriter) WritePacket(*buf.Buffer, M.Socksaddr) error {
	return errors.New("round21: single WritePacket must not be used on the batch path")
}

func (w *round21ConnectedBatchWriter) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
	return w.behavior.write(buffers)
}

type round21BatchSource struct {
	payloads []string
	used     bool
}

func (s *round21BatchSource) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, io.ErrUnexpectedEOF
}

func (s *round21BatchSource) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (s *round21BatchSource) WaitReadPackets() ([]*buf.Buffer, []M.Socksaddr, error) {
	if s.used {
		return nil, nil, io.EOF
	}
	s.used = true
	buffers := make([]*buf.Buffer, len(s.payloads))
	destinations := make([]M.Socksaddr, len(s.payloads))
	destination := M.ParseSocksaddr("192.0.2.1:53")
	for index, payload := range s.payloads {
		buffer := buf.NewSize(len(payload))
		_, _ = buffer.WriteString(payload)
		buffers[index] = buffer
		destinations[index] = destination
	}
	return buffers, destinations, nil
}

type round21ConnectedBatchSource struct {
	payloads []string
	used     bool
}

func (s *round21ConnectedBatchSource) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, io.ErrUnexpectedEOF
}

func (s *round21ConnectedBatchSource) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (s *round21ConnectedBatchSource) WaitReadConnectedPackets() ([]*buf.Buffer, M.Socksaddr, error) {
	if s.used {
		return nil, M.Socksaddr{}, io.EOF
	}
	s.used = true
	buffers := make([]*buf.Buffer, len(s.payloads))
	for index, payload := range s.payloads {
		buffer := buf.NewSize(len(payload))
		_, _ = buffer.WriteString(payload)
		buffers[index] = buffer
	}
	return buffers, M.ParseSocksaddr("192.0.2.1:53"), nil
}

type round21BatchCase struct {
	name             string
	connectedRead    bool
	connectedWrite   bool
	rawErr           error
	detailedErr      error
	delivered        []bool
	wantN            int64
	wantErr          error
	expectedPayloads []string
}

func round21RunBatchCase(t *testing.T, testCase round21BatchCase) {
	t.Helper()
	allocator := installCountingAllocator(t)
	payloads := []string{"first", "second", "third"}
	behavior := &round21BatchBehavior{
		rawErr:      testCase.rawErr,
		detailedErr: testCase.detailedErr,
		delivered:   testCase.delivered,
	}
	var source N.PacketReader
	if testCase.connectedRead {
		source = &round21ConnectedBatchSource{payloads: payloads}
	} else {
		source = &round21BatchSource{payloads: payloads}
	}
	var destination N.PacketWriter
	if testCase.connectedWrite {
		destination = &round21ConnectedBatchWriter{behavior: behavior}
	} else {
		destination = &round21BatchWriter{behavior: behavior}
	}
	before := allocator.snapshot()
	var readCount, writeCount int64
	n, err := CopyPacketWithCounters(
		destination,
		source,
		source,
		[]N.CountFunc{func(value int64) { readCount += value }},
		[]N.CountFunc{func(value int64) { writeCount += value }},
	)
	wantErr := testCase.wantErr
	if wantErr == nil {
		// The batch copy loops propagate the reader's io.EOF (existing contract,
		// pinned by TestCopyPacketUsesBatchPath); the single-packet loop is the
		// one that translates EOF to nil.
		wantErr = io.EOF
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("CopyPacket error = %v, want %v", err, wantErr)
	}
	if n != testCase.wantN {
		t.Fatalf("CopyPacket bytes = %d, want %d", n, testCase.wantN)
	}
	if readCount != testCase.wantN || writeCount != testCase.wantN {
		t.Fatalf("counters = read %d, write %d; want both %d", readCount, writeCount, testCase.wantN)
	}
	if behavior.calls != 1 {
		t.Fatalf("batch writer calls = %d, want 1", behavior.calls)
	}
	if len(behavior.payloads) != len(testCase.expectedPayloads) {
		t.Fatalf("writer saw %q, want %q", behavior.payloads, testCase.expectedPayloads)
	}
	for index := range behavior.payloads {
		if string(behavior.payloads[index]) != testCase.expectedPayloads[index] {
			t.Fatalf("writer saw %q, want %q", behavior.payloads, testCase.expectedPayloads)
		}
	}
	after := allocator.snapshot()
	if after.liveBuffers != 0 {
		t.Fatalf("after CopyPacket %d pooled buffers are still live", after.liveBuffers)
	}
	if after.gets-before.gets != after.puts-before.puts {
		t.Fatalf("Get/Put mismatch: %d gets, %d puts", after.gets-before.gets, after.puts-before.puts)
	}
}

func TestRound21BatchPacketTooBigIsNotCounted(t *testing.T) {
	for _, connectedRead := range []bool{false, true} {
		for _, connectedWrite := range []bool{false, true} {
			name := "readbatch=" + boolName(connectedRead) + "/writeconnected=" + boolName(connectedWrite)
			t.Run(name+"/raw-error", func(t *testing.T) {
				round21RunBatchCase(t, round21BatchCase{
					connectedRead:  connectedRead,
					connectedWrite: connectedWrite,
					rawErr:         N.ErrPacketTooBig,
					wantN:          0,
					// A plain error cannot identify which packet was dropped.
					expectedPayloads: []string{"first", "second", "third"},
				})
			})
			t.Run(name+"/partial", func(t *testing.T) {
				round21RunBatchCase(t, round21BatchCase{
					connectedRead:    connectedRead,
					connectedWrite:   connectedWrite,
					detailedErr:      N.ErrPacketTooBig,
					delivered:        []bool{true, false, true},
					wantN:            int64(len("first") + len("third")),
					expectedPayloads: []string{"first", "second", "third"},
				})
			})
		}
	}
}

func TestRound21BatchPartialFatalStillCountsDeliveredPackets(t *testing.T) {
	var fatal = errors.New("round21 fatal batch error")
	for _, connectedRead := range []bool{false, true} {
		for _, connectedWrite := range []bool{false, true} {
			name := "readbatch=" + boolName(connectedRead) + "/writeconnected=" + boolName(connectedWrite)
			t.Run(name, func(t *testing.T) {
				round21RunBatchCase(t, round21BatchCase{
					connectedRead:    connectedRead,
					connectedWrite:   connectedWrite,
					detailedErr:      fatal,
					delivered:        []bool{true, false, true},
					wantN:            int64(len("first") + len("third")),
					wantErr:          fatal,
					expectedPayloads: []string{"first", "second", "third"},
				})
			})
		}
	}
}

func boolName(value bool) string {
	if value {
		return "connected"
	}
	return "unconnected"
}

// A single-packet writer used behind the real fallback batch writer. It follows
// the single-packet convention: on success it releases the buffer itself, on
// error it leaves it for the caller (fallback Leak).
type round21SinglePacketWriter struct {
	calls    int
	failAt   map[int]error
	payloads [][]byte
}

func (w *round21SinglePacketWriter) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	index := w.calls
	w.calls++
	if err := w.failAt[index]; err != nil {
		return err
	}
	w.payloads = append(w.payloads, append([]byte(nil), buffer.Bytes()...))
	buffer.Release()
	return nil
}

type round21FallbackBatchDestination struct {
	single    *round21SinglePacketWriter
	connected bool
}

func (w *round21FallbackBatchDestination) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	return w.single.WritePacket(buffer, destination)
}

func (w *round21FallbackBatchDestination) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	return (&fallbackPacketBatchWriter{writer: w.single}).WritePacketBatch(buffers, destinations)
}

func (w *round21FallbackBatchDestination) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
	return (&fallbackConnectedPacketBatchWriter{writer: w.single}).WriteConnectedPacketBatch(buffers)
}

func TestRound21FallbackBatchPacketTooBigReportsDelivered(t *testing.T) {
	allocator := installCountingAllocator(t)
	single := &round21SinglePacketWriter{failAt: map[int]error{0: N.ErrPacketTooBig}}
	destination := &round21FallbackBatchDestination{single: single}
	source := &round21BatchSource{payloads: []string{"first", "second", "third"}}
	var readCount, writeCount int64
	n, err := CopyPacketWithCounters(
		destination,
		source,
		source,
		[]N.CountFunc{func(value int64) { readCount += value }},
		[]N.CountFunc{func(value int64) { writeCount += value }},
	)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("CopyPacket error = %v, want io.EOF", err)
	}
	want := int64(len("second") + len("third"))
	if n != want || readCount != want || writeCount != want {
		t.Fatalf("n/read/write = %d/%d/%d, want %d (oversize first packet is not delivered)", n, readCount, writeCount, want)
	}
	if len(single.payloads) != 2 || string(single.payloads[0]) != "second" || string(single.payloads[1]) != "third" {
		t.Fatalf("single writer delivered %q, want [second third]", single.payloads)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("fallback PTB path leaked %d buffers", snapshot.liveBuffers)
	}
}

func TestRound21FallbackBatchFatalReportsDelivered(t *testing.T) {
	var fatal = errors.New("round21 fallback fatal")
	allocator := installCountingAllocator(t)
	single := &round21SinglePacketWriter{failAt: map[int]error{1: fatal}}
	destination := &round21FallbackBatchDestination{single: single}
	source := &round21BatchSource{payloads: []string{"first", "second", "third"}}
	n, err := CopyPacketWithCounters(destination, source, source, nil, nil)
	if !errors.Is(err, fatal) {
		t.Fatalf("CopyPacket error = %v, want %v", err, fatal)
	}
	if want := int64(len("first")); n != want {
		t.Fatalf("CopyPacket bytes = %d, want %d (only the first packet was delivered)", n, want)
	}
	if len(single.payloads) != 1 || string(single.payloads[0]) != "first" {
		t.Fatalf("single writer delivered %q, want [first]", single.payloads)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("fallback fatal path leaked %d buffers", snapshot.liveBuffers)
	}
}
