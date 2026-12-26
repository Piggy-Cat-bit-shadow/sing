package bufio

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// m04BatchTarget records the datagrams the bound wrapper actually hands to
// its inner batch writer, including zero-length ones. Like a real batch
// writer it consumes/releases every passed buffer, on both success and error.
type m04BatchTarget struct {
	calls       int
	lengths     []int
	payloads    []string
	detailedErr error
	delivered   []bool
	rawErr      error
}

func (w *m04BatchTarget) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	w.calls++
	for _, buffer := range buffers {
		w.lengths = append(w.lengths, buffer.Len())
		w.payloads = append(w.payloads, string(buffer.Bytes()))
	}
	buf.ReleaseMulti(buffers)
	if w.detailedErr != nil {
		return &round21DetailedBatchError{cause: w.detailedErr, delivered: append([]bool(nil), w.delivered...)}
	}
	return w.rawErr
}

func newM04BoundWriter(target N.PacketBatchWriter) *boundConnectedPacketBatchWriter {
	destination := M.ParseSocksaddr("192.0.2.1:53")
	return &boundConnectedPacketBatchWriter{
		writer:      target,
		destination: func() M.Socksaddr { return destination },
	}
}

func m04Buffer(payload string) *buf.Buffer {
	value := buf.NewSize(len(payload) + 8)
	if payload != "" {
		_, _ = value.WriteString(payload)
	}
	return value
}

func m04EqualInts(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func m04EqualBools(left, right []bool) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// TestM04BoundBatchDeliversZeroLengthDatagram is the original M-04
// counterexample: the wrapper used to Release empty buffers and skip the inner
// writer, so a zero-length UDP datagram never reached the socket. The inner
// batch writer must receive it in its original position, and every buffer must
// still be released exactly once.
func TestM04BoundBatchDeliversZeroLengthDatagram(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04BatchTarget{}
	writer := newM04BoundWriter(target)
	firstEmpty := m04Buffer("")
	payload := m04Buffer("payload")
	lastEmpty := m04Buffer("")
	if err := writer.WriteConnectedPacketBatch([]*buf.Buffer{firstEmpty, payload, lastEmpty}); err != nil {
		t.Fatalf("WriteConnectedPacketBatch: %v", err)
	}
	if target.calls != 1 {
		t.Fatalf("inner WritePacketBatch calls=%d, want 1", target.calls)
	}
	if want := []int{0, len("payload"), 0}; !m04EqualInts(target.lengths, want) {
		t.Fatalf("inner received datagram lengths %v, want %v (zero-length datagrams must be delivered in order)", target.lengths, want)
	}
	if want := []string{"", "payload", ""}; strings.Join(target.payloads, ",") != strings.Join(want, ",") {
		t.Fatalf("inner received payloads %q, want %q", target.payloads, want)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("M04 success leaked %d buffers", snapshot.liveBuffers)
	}
}

// TestM04BoundBatchEmptyOnlyBatchReallyWrites covers the all-empty batch that
// the old wrapper acknowledged without writing anything. A failure from the
// inner batch must be returned with its real delivered mask.
func TestM04BoundBatchEmptyOnlyBatchReallyWrites(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04BatchTarget{detailedErr: N.ErrPacketTooBig, delivered: []bool{true, false}}
	writer := newM04BoundWriter(target)
	buffers := []*buf.Buffer{m04Buffer(""), m04Buffer("")}
	err := writer.WriteConnectedPacketBatch(buffers)
	if !errors.Is(err, N.ErrPacketTooBig) {
		t.Fatalf("all-empty batch error=%v, want ErrPacketTooBig from the actually attempted send", err)
	}
	if target.calls != 1 || !m04EqualInts(target.lengths, []int{0, 0}) {
		t.Fatalf("inner calls=%d lengths=%v, want one call with [0 0]", target.calls, target.lengths)
	}
	delivered, ok := packetBatchDelivered(err, len(buffers))
	if !ok || !m04EqualBools(delivered, []bool{true, false}) {
		t.Fatalf("all-empty delivered mask=%v ok=%v, want [true false] ok=true", delivered, ok)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("M04 empty-only failure leaked %d buffers", snapshot.liveBuffers)
	}
}

// TestM04BoundBatchPreservesNonContiguousDeliveredMask checks that a partial
// send result is mapped to the caller's original positions, with zero-length
// and non-empty datagrams interleaved and successes non-contiguous.
func TestM04BoundBatchPreservesNonContiguousDeliveredMask(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04BatchTarget{detailedErr: N.ErrPacketTooBig, delivered: []bool{false, true, false, true, false}}
	writer := newM04BoundWriter(target)
	buffers := []*buf.Buffer{m04Buffer(""), m04Buffer("a"), m04Buffer(""), m04Buffer("bb"), m04Buffer("ccc")}
	err := writer.WriteConnectedPacketBatch(buffers)
	if !errors.Is(err, N.ErrPacketTooBig) {
		t.Fatalf("error=%v, want ErrPacketTooBig", err)
	}
	if want := []int{0, 1, 0, 2, 3}; !m04EqualInts(target.lengths, want) {
		t.Fatalf("inner lengths=%v, want %v", target.lengths, want)
	}
	delivered, ok := packetBatchDelivered(err, len(buffers))
	if !ok || !m04EqualBools(delivered, []bool{false, true, false, true, false}) {
		t.Fatalf("delivered mask=%v ok=%v, want [false true false true false] ok=true", delivered, ok)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("M04 partial failure leaked %d buffers", snapshot.liveBuffers)
	}
}

// TestM04BoundBatchFailureDoesNotMarkUndeliveredEmptyDatagramsSuccessful: an
// error before any delivery must not turn empty datagrams into successes.
func TestM04BoundBatchFailureDoesNotMarkUndeliveredEmptyDatagramsSuccessful(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04BatchTarget{detailedErr: io.ErrClosedPipe, delivered: []bool{false, false}}
	writer := newM04BoundWriter(target)
	buffers := []*buf.Buffer{m04Buffer(""), m04Buffer("never")}
	err := writer.WriteConnectedPacketBatch(buffers)
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("error=%v, want io.ErrClosedPipe", err)
	}
	if want := []int{0, len("never")}; !m04EqualInts(target.lengths, want) {
		t.Fatalf("inner lengths=%v, want %v", target.lengths, want)
	}
	delivered, ok := packetBatchDelivered(err, len(buffers))
	if !ok || !m04EqualBools(delivered, []bool{false, false}) {
		t.Fatalf("delivered mask=%v ok=%v, want [false false] ok=true", delivered, ok)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("M04 failed batch leaked %d buffers", snapshot.liveBuffers)
	}
}

// TestM04BoundBatchRawFailureWording checks the legacy bare-error path is not
// given a fabricated delivered mask: callers treat a bare error as "bill
// nothing", and all buffers, including empty ones, are still released once.
func TestM04BoundBatchRawFailureWording(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04BatchTarget{rawErr: io.ErrClosedPipe}
	writer := newM04BoundWriter(target)
	buffers := []*buf.Buffer{m04Buffer(""), m04Buffer("abc")}
	err := writer.WriteConnectedPacketBatch(buffers)
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("error=%v, want bare io.ErrClosedPipe", err)
	}
	if _, ok := packetBatchDelivered(err, len(buffers)); ok {
		t.Fatal("bare error unexpectedly fabricated a delivered mask")
	}
	if want := []int{0, 3}; !m04EqualInts(target.lengths, want) {
		t.Fatalf("inner lengths=%v, want %v", target.lengths, want)
	}
	if snapshot := allocator.snapshot(); snapshot.liveBuffers != 0 {
		t.Fatalf("M04 raw failure leaked %d buffers", snapshot.liveBuffers)
	}
}
