// M-04 production-path regressions absorbed from the independent review probes.

package bufio

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// m04ProbeDetail is deliberately independent of the candidate's test helper.
type m04ProbeDetail struct {
	cause     error
	delivered []bool
}

func (e *m04ProbeDetail) Error() string                { return e.cause.Error() }
func (e *m04ProbeDetail) Unwrap() error                { return e.cause }
func (e *m04ProbeDetail) packetBatchDelivered() []bool { return e.delivered }

type m04ProbeRecord struct {
	payloads  []string
	lengths   []int
	caps      []int
	dests     []M.Socksaddr
	destsLate []M.Socksaddr
}

type m04ProbeTarget struct {
	mu           sync.Mutex
	calls        int
	records      []*m04ProbeRecord
	overlaps     int
	active       atomic.Int32
	rawErr       error
	detailed     bool
	delivered    []bool
	deliveredFor func(int) []bool
	entered      chan struct{}
	hold         <-chan struct{}
}

func (w *m04ProbeTarget) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	if w.active.Add(1) > 1 {
		w.mu.Lock()
		w.overlaps++
		w.mu.Unlock()
	}
	defer w.active.Add(-1)
	record := &m04ProbeRecord{}
	for _, buffer := range buffers {
		record.payloads = append(record.payloads, string(buffer.Bytes()))
		record.lengths = append(record.lengths, buffer.Len())
		record.caps = append(record.caps, buffer.Cap())
	}
	for _, destination := range destinations {
		record.dests = append(record.dests, destination)
	}
	w.mu.Lock()
	w.calls++
	w.records = append(w.records, record)
	w.mu.Unlock()
	if w.entered != nil {
		w.entered <- struct{}{}
	}
	if w.hold != nil {
		<-w.hold
	}
	for _, destination := range destinations {
		record.destsLate = append(record.destsLate, destination)
	}
	buf.ReleaseMulti(buffers)
	if w.detailed {
		delivered := w.delivered
		if w.deliveredFor != nil {
			delivered = w.deliveredFor(len(buffers))
		}
		return &m04ProbeDetail{cause: w.rawErr, delivered: append([]bool(nil), delivered...)}
	}
	return w.rawErr
}

// m04ProbeNetPacketConn is a PacketConn that offers the real generic batch
// creator that a legacy UoT-style bound connection relies on.
type m04ProbeNetPacketConn struct {
	access       sync.Mutex
	remote       net.Addr
	target       N.PacketBatchWriter
	creatorCalls int
}

func (c *m04ProbeNetPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, io.EOF
}
func (c *m04ProbeNetPacketConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	buffer.Release()
	return nil
}
func (c *m04ProbeNetPacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	c.access.Lock()
	defer c.access.Unlock()
	return 0, c.remote, nil
}
func (c *m04ProbeNetPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (c *m04ProbeNetPacketConn) Close() error                              { return nil }
func (c *m04ProbeNetPacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10000}
}
func (c *m04ProbeNetPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *m04ProbeNetPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *m04ProbeNetPacketConn) SetWriteDeadline(time.Time) error { return nil }
func (c *m04ProbeNetPacketConn) CreatePacketBatchWriter() (N.PacketBatchWriter, bool) {
	c.access.Lock()
	c.creatorCalls++
	c.access.Unlock()
	return c.target, true
}
func (c *m04ProbeNetPacketConn) setRemote(addr net.Addr) {
	c.access.Lock()
	c.remote = addr
	c.access.Unlock()
}

func m04ProbeBuffers(payloads ...string) []*buf.Buffer {
	buffers := make([]*buf.Buffer, len(payloads))
	for index, payload := range payloads {
		buffer := buf.NewSize(len(payload) + 8)
		if payload != "" {
			_, _ = buffer.WriteString(payload)
		}
		buffers[index] = buffer
	}
	return buffers
}

func m04ProbeMask(value, count int) []bool {
	mask := make([]bool, count)
	for index := range mask {
		mask[index] = value&(1<<index) != 0
	}
	return mask
}

func m04ProbeEqualInts(left, right []int) bool {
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

func m04ProbeEqualBools(left, right []bool) bool {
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

func m04ProbeEqualStrings(left, right []string) bool {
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

func m04ProbeCreateBound(t *testing.T, remote *net.UDPAddr, target N.PacketBatchWriter) (*m04ProbeNetPacketConn, N.ConnectedPacketBatchWriter, *boundConnectedPacketBatchWriter) {
	t.Helper()
	upstream := &m04ProbeNetPacketConn{remote: remote, target: target}
	unbound := NewUnbindPacketConn(NewBindPacketConn(upstream, remote))
	creator, ok := unbound.(N.ConnectedPacketBatchWriteCreator)
	if !ok {
		t.Fatalf("UnbindPacketConn lost ConnectedPacketBatchWriteCreator: %T", unbound)
	}
	writer, created := creator.CreateConnectedPacketBatchWriter()
	if !created || writer == nil {
		t.Fatalf("CreateConnectedPacketBatchWriter created=%v writer=%v", created, writer)
	}
	boundWriter, ok := writer.(*boundConnectedPacketBatchWriter)
	if !ok {
		t.Fatalf("writer type=%T, want *boundConnectedPacketBatchWriter", writer)
	}
	if upstream.creatorCalls != 1 {
		t.Fatalf("upstream CreatePacketBatchWriter calls=%d, want 1", upstream.creatorCalls)
	}
	return upstream, writer, boundWriter
}

func TestM04ProdPathActualBindCreatorOwnership(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04ProbeTarget{}
	remote := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 5353}
	_, writer, boundWriter := m04ProbeCreateBound(t, remote, target)
	if boundWriter.destination() != M.SocksaddrFromNet(remote).Unwrap() {
		t.Fatalf("bound destination=%v", boundWriter.destination())
	}
	before := allocator.snapshot()
	payloads := []string{"", "a", "", "bc", ""}
	buffers := m04ProbeBuffers(payloads...)
	if err := writer.WriteConnectedPacketBatch(buffers); err != nil {
		t.Fatalf("WriteConnectedPacketBatch: %v", err)
	}
	after := allocator.snapshot()
	if target.calls != 1 || len(target.records) != 1 {
		t.Fatalf("inner calls=%d records=%d, want one", target.calls, len(target.records))
	}
	record := target.records[0]
	if !m04ProbeEqualStrings(record.payloads, payloads) {
		t.Fatalf("inner payloads=%q, want %q", record.payloads, payloads)
	}
	if want := []int{0, 1, 0, 2, 0}; !m04ProbeEqualInts(record.lengths, want) {
		t.Fatalf("inner lengths=%v, want %v", record.lengths, want)
	}
	for _, capacity := range record.caps {
		if capacity == 0 {
			t.Fatalf("inner received an already released buffer: caps=%v", record.caps)
		}
	}
	if len(record.dests) != len(payloads) {
		t.Fatalf("destinations=%d, want %d", len(record.dests), len(payloads))
	}
	wantDestination := M.SocksaddrFromNet(remote).Unwrap()
	for _, destination := range record.dests {
		if destination != wantDestination {
			t.Fatalf("inner destination=%v, want %v", destination, wantDestination)
		}
	}
	if after.liveBuffers != 0 || after.gets-before.gets != len(buffers) || after.puts-before.puts != len(buffers) {
		t.Fatalf("ownership before=%+v after=%+v, want %d gets/%d puts/live 0", before, after, len(buffers), len(buffers))
	}
}

func TestM04ProdPathActualServerCreatorDynamicDestination(t *testing.T) {
	allocator := installCountingAllocator(t)
	target := &m04ProbeTarget{}
	remoteOne := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 10), Port: 6001}
	remoteTwo := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 20), Port: 6002}
	upstream := &m04ProbeNetPacketConn{remote: remoteOne, target: target}
	serverConn, ok := NewServerPacketConn(upstream).(*serverPacketConn)
	if !ok {
		t.Fatalf("NewServerPacketConn type=%T", NewServerPacketConn(upstream))
	}
	if _, err := serverConn.Read(make([]byte, 1)); err != nil {
		t.Fatalf("serverConn.Read: %v", err)
	}
	unbound := NewUnbindPacketConn(serverConn)
	creator, ok := unbound.(N.ConnectedPacketBatchWriteCreator)
	if !ok {
		t.Fatalf("server UnbindPacketConn creator type=%T", unbound)
	}
	writer, created := creator.CreateConnectedPacketBatchWriter()
	if !created || writer == nil {
		t.Fatalf("created=%v writer=%v", created, writer)
	}
	if _, ok := writer.(*boundConnectedPacketBatchWriter); !ok {
		t.Fatalf("writer type=%T", writer)
	}
	if upstream.creatorCalls != 1 {
		t.Fatalf("creator calls=%d", upstream.creatorCalls)
	}
	before := allocator.snapshot()
	first := m04ProbeBuffers("first", "")
	if err := writer.WriteConnectedPacketBatch(first); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	upstream.setRemote(remoteTwo)
	if _, err := serverConn.Read(make([]byte, 1)); err != nil {
		t.Fatalf("serverConn.Read after remote change: %v", err)
	}
	second := m04ProbeBuffers("", "second", "")
	if err := writer.WriteConnectedPacketBatch(second); err != nil {
		t.Fatalf("second batch: %v", err)
	}
	after := allocator.snapshot()
	if target.calls != 2 || len(target.records) != 2 {
		t.Fatalf("calls=%d records=%d, want 2", target.calls, len(target.records))
	}
	if !m04ProbeEqualStrings(target.records[0].payloads, []string{"first", ""}) ||
		!m04ProbeEqualStrings(target.records[1].payloads, []string{"", "second", ""}) {
		t.Fatalf("payload records=%q/%q", target.records[0].payloads, target.records[1].payloads)
	}
	for index, record := range target.records {
		want := M.SocksaddrFromNet(remoteOne).Unwrap()
		if index == 1 {
			want = M.SocksaddrFromNet(remoteTwo).Unwrap()
		}
		for _, destination := range record.dests {
			if destination != want {
				t.Fatalf("batch %d destination=%v, want %v (all=%v)", index, destination, want, record.dests)
			}
		}
	}
	total := len(first) + len(second)
	if after.liveBuffers != 0 || after.gets-before.gets != total || after.puts-before.puts != total {
		t.Fatalf("ownership before=%+v after=%+v, want %d each", before, after, total)
	}
}

func TestM04ProdPathFullMaskMatrix(t *testing.T) {
	allocator := installCountingAllocator(t)
	for _, scheme := range []string{"mixed", "all-empty"} {
		for count := 1; count <= 6; count++ {
			for bits := 0; bits < 1<<count; bits++ {
				name := fmt.Sprintf("%s/n%d/mask%d", scheme, count, bits)
				t.Run(name, func(t *testing.T) {
					sentinel := N.ErrPacketTooBig
					delivered := m04ProbeMask(bits, count)
					target := &m04ProbeTarget{rawErr: sentinel, detailed: true, delivered: delivered}
					boundWriter := &boundConnectedPacketBatchWriter{
						writer:      target,
						destination: func() M.Socksaddr { return M.ParseSocksaddr("192.0.2.1:53") },
					}
					payloads := make([]string, count)
					if scheme == "mixed" {
						for index := range payloads {
							if index%2 == 1 {
								payloads[index] = fmt.Sprintf("p%d", index)
							}
						}
					}
					before := allocator.snapshot()
					buffers := m04ProbeBuffers(payloads...)
					err := boundWriter.WriteConnectedPacketBatch(buffers)
					after := allocator.snapshot()
					if err == nil || !errors.Is(err, sentinel) {
						t.Fatalf("error=%v, want wrapped %v", err, sentinel)
					}
					got, ok := packetBatchDelivered(err, count)
					if !ok || !m04ProbeEqualBools(got, delivered) {
						t.Fatalf("mask=%v ok=%v, want %v ok=true", got, ok, delivered)
					}
					if target.calls != 1 || len(target.records) != 1 {
						t.Fatalf("inner calls=%d records=%d", target.calls, len(target.records))
					}
					record := target.records[0]
					if !m04ProbeEqualStrings(record.payloads, payloads) {
						t.Fatalf("inner payloads=%q, want %q", record.payloads, payloads)
					}
					for index, length := range record.lengths {
						if length != len(payloads[index]) || record.caps[index] == 0 {
							t.Fatalf("inner buffer %d: cap=%d len=%d want len=%d and cap>0", index, record.caps[index], length, len(payloads[index]))
						}
					}
					if after.liveBuffers != 0 || after.gets-before.gets != count || after.puts-before.puts != count {
						t.Fatalf("ownership before=%+v after=%+v, want %d each", before, after, count)
					}
				})
			}
		}
	}
}

func TestM04ProdPathBareErrorPatterns(t *testing.T) {
	allocator := installCountingAllocator(t)
	sentinel := errors.New("independent bare batch failure")
	for _, payloads := range [][]string{{""}, {"", ""}, {"x"}, {"", "x", "", ""}, {"x", "", "y"}} {
		name := fmt.Sprintf("%q", payloads)
		t.Run(name, func(t *testing.T) {
			target := &m04ProbeTarget{rawErr: sentinel}
			boundWriter := &boundConnectedPacketBatchWriter{writer: target, destination: func() M.Socksaddr { return M.ParseSocksaddr("192.0.2.1:53") }}
			before := allocator.snapshot()
			buffers := m04ProbeBuffers(payloads...)
			err := boundWriter.WriteConnectedPacketBatch(buffers)
			after := allocator.snapshot()
			if err != sentinel {
				t.Fatalf("error=%v (%T), want exact sentinel %v", err, err, sentinel)
			}
			if _, ok := packetBatchDelivered(err, len(buffers)); ok {
				t.Fatal("bare error fabricated a delivered mask")
			}
			if target.calls != 1 || !m04ProbeEqualStrings(target.records[0].payloads, payloads) {
				t.Fatalf("inner calls=%d payloads=%q, want %q", target.calls, target.records[0].payloads, payloads)
			}
			if after.liveBuffers != 0 || after.gets-before.gets != len(buffers) || after.puts-before.puts != len(buffers) {
				t.Fatalf("ownership before=%+v after=%+v", before, after)
			}
		})
	}
}

func TestM04ProdPathUndeliveredEmptyNeverMarkedDelivered(t *testing.T) {
	allocator := installCountingAllocator(t)
	sentinel := N.ErrPacketTooBig
	target := &m04ProbeTarget{
		rawErr:   sentinel,
		detailed: true,
		deliveredFor: func(count int) []bool {
			return make([]bool, count)
		},
	}
	boundWriter := &boundConnectedPacketBatchWriter{
		writer:      target,
		destination: func() M.Socksaddr { return M.ParseSocksaddr("192.0.2.1:53") },
	}
	payloads := []string{"", "payload", "tail"}
	buffers := m04ProbeBuffers(payloads...)
	err := boundWriter.WriteConnectedPacketBatch(buffers)
	after := allocator.snapshot()
	if !errors.Is(err, sentinel) {
		t.Fatalf("error=%v, want %v", err, sentinel)
	}
	got, ok := packetBatchDelivered(err, len(buffers))
	if !ok || !m04ProbeEqualBools(got, []bool{false, false, false}) {
		t.Fatalf("old false-ack counterexample: mask=%v ok=%v, want [false false false] ok=true", got, ok)
	}
	if target.calls != 1 || !m04ProbeEqualStrings(target.records[0].payloads, payloads) {
		t.Fatalf("inner calls=%d payloads=%q", target.calls, target.records[0].payloads)
	}
	if after.liveBuffers != 0 || after.puts != len(buffers) {
		t.Fatalf("ownership after=%+v, want %d puts/live 0", after, len(buffers))
	}
}

func TestM04ProdPathEmptyBatchDoesNotTouchState(t *testing.T) {
	target := &m04ProbeTarget{}
	destinationCalls := 0
	boundWriter := &boundConnectedPacketBatchWriter{
		writer: target,
		destination: func() M.Socksaddr {
			destinationCalls++
			return M.ParseSocksaddr("192.0.2.1:53")
		},
		destinations: []M.Socksaddr{M.ParseSocksaddr("198.51.100.7:9999")},
	}
	if err := boundWriter.WriteConnectedPacketBatch(nil); err != nil {
		t.Fatalf("nil batch: %v", err)
	}
	if err := boundWriter.WriteConnectedPacketBatch([]*buf.Buffer{}); err != nil {
		t.Fatalf("empty batch: %v", err)
	}
	if target.calls != 0 || destinationCalls != 0 {
		t.Fatalf("inner calls=%d destination calls=%d, want both zero", target.calls, destinationCalls)
	}
	if len(boundWriter.destinations) != 1 || boundWriter.destinations[0] != M.ParseSocksaddr("198.51.100.7:9999") {
		t.Fatalf("empty batches modified destinations: %v", boundWriter.destinations)
	}
}

func TestM04ProdPathConcurrentSharedScratch(t *testing.T) {
	allocator := installCountingAllocator(t)
	const workers = 8
	hold := make(chan struct{})
	target := &m04ProbeTarget{entered: make(chan struct{}, workers), hold: hold}
	var sequence atomic.Uint32
	boundWriter := &boundConnectedPacketBatchWriter{
		writer: target,
		destination: func() M.Socksaddr {
			return M.ParseSocksaddr(fmt.Sprintf("192.0.2.1:%d", 20000+sequence.Add(1)))
		},
	}
	batches := make([][]*buf.Buffer, workers)
	wantPayloads := make([][]string, workers)
	before := allocator.snapshot()
	for index := range batches {
		payload := fmt.Sprintf("worker-%d", index)
		wantPayloads[index] = []string{"", payload, ""}
		batches[index] = m04ProbeBuffers(wantPayloads[index]...)
	}
	errorsCh := make(chan error, workers)
	for index := range batches {
		go func(buffers []*buf.Buffer) {
			errorsCh <- boundWriter.WriteConnectedPacketBatch(buffers)
		}(batches[index])
	}
	select {
	case <-target.entered:
	case <-time.After(2 * time.Second):
		close(hold)
		t.Fatal("first caller did not reach the inner writer")
	}
	secondEntered := false
	select {
	case <-target.entered:
		secondEntered = true
	case <-time.After(200 * time.Millisecond):
	}
	close(hold)
	for range workers {
		if err := <-errorsCh; err != nil {
			t.Errorf("WriteConnectedPacketBatch: %v", err)
		}
	}
	after := allocator.snapshot()
	if secondEntered || target.overlaps != 0 || target.calls != workers {
		t.Fatalf("concurrent inner entry: second=%v overlaps=%d calls=%d, want false/0/%d", secondEntered, target.overlaps, target.calls, workers)
	}
	seenPayloads := make(map[string]bool)
	seenPorts := make(map[uint16]bool)
	for _, record := range target.records {
		if len(record.payloads) != 3 || record.payloads[0] != "" || record.payloads[2] != "" {
			t.Fatalf("unexpected concurrent payload record: %q", record.payloads)
		}
		seenPayloads[record.payloads[1]] = true
		if len(record.dests) != 3 || len(record.destsLate) != 3 {
			t.Fatalf("unexpected destination lengths: entry=%v late=%v", record.dests, record.destsLate)
		}
		for index := range record.dests {
			if !record.dests[index].IsValid() || record.dests[index] != record.dests[0] || record.destsLate[index] != record.dests[0] {
				t.Fatalf("shared scratch changed during inner call: entry=%v late=%v", record.dests, record.destsLate)
			}
		}
		seenPorts[record.dests[0].Port] = true
	}
	if len(seenPayloads) != workers {
		t.Fatalf("saw %d distinct worker payloads, want %d", len(seenPayloads), workers)
	}
	for index := range workers {
		if !seenPayloads[fmt.Sprintf("worker-%d", index)] {
			t.Fatalf("missing worker-%d payload in %v", index, seenPayloads)
		}
	}
	if len(seenPorts) != workers {
		t.Fatalf("saw %d distinct destinations, want %d (%v)", len(seenPorts), workers, seenPorts)
	}
	total := workers * 3
	if after.liveBuffers != 0 || after.gets-before.gets != total || after.puts-before.puts != total {
		t.Fatalf("ownership before=%+v after=%+v, want %d each", before, after, total)
	}
}
