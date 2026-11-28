package buf

import (
	"bytes"
	"runtime"
	"testing"
)

// This file pins the contract of Buffer.ToOwned. It exists because the obvious-looking
// "optimisation" -- allocate only the payload instead of the backing array -- is NOT
// equivalent, and the difference is load-bearing for the zero-copy hand-off in
// common/bufio (WriteOwnedBuffer): the owned buffer's Start() and FreeLen() are that
// predicate's operands. A payload-only rewrite would silently turn a handed-over first
// payload into a copy for any downstream writer that advertises headroom.
//
// The three facts encoded here:
//
//  1. ToOwned preserves start/end/capacity, so the copy carries the SAME headroom.
//  2. For a buf.As(...) source the payload IS the backing array, so a payload-only
//     variant allocates the identical pool bucket: there is nothing to save.
//  3. The retained geometry is exactly what a downstream writer's FrontHeadroom /
//     RearHeadroom check reads, so it cannot be dropped without changing that decision.

// backingCap returns the REAL allocation of a buffer: cap(b.data), i.e. the pool bucket.
//
// Neither Cap() nor RawCap() reports it. RawCap() is len(b.data), and Get() returns
// poolArray[:requested], so both Cap() and RawCap() equal the REQUESTED length while the
// allocator has handed out a whole bucket (NewSize(300) has Cap()==RawCap()==300 and
// backing 512). Measuring a saving with RawCap therefore reads the request, not the
// allocation, which is exactly the mistake this candidate has to avoid.
func backingCap(buffer *Buffer) int {
	return cap(buffer.data)
}

func testPayload(length int) []byte {
	payload := make([]byte, length)
	for index := range payload {
		payload[index] = byte(index)
	}
	return payload
}

// TestToOwnedPreservesGeometryAndPayload is the primary contract: the copy keeps the
// source's geometry, not just its visible length.
func TestToOwnedPreservesGeometryAndPayload(t *testing.T) {
	const (
		frontHeadroom = 18
		payloadLength = 300
	)
	source := NewSize(4096)
	defer source.Release()
	source.Resize(frontHeadroom, 0)
	payload := testPayload(payloadLength)
	if _, err := source.Write(payload); err != nil {
		t.Fatal("write source: ", err)
	}

	owned := source.ToOwned()
	defer owned.Release()

	if owned.Len() != payloadLength {
		t.Fatalf("Len() = %d, want %d", owned.Len(), payloadLength)
	}
	if !bytes.Equal(owned.Bytes(), payload) {
		t.Fatal("payload was not copied")
	}
	if owned.Start() != source.Start() {
		t.Fatalf("Start() = %d, want %d (front headroom must survive)", owned.Start(), source.Start())
	}
	if owned.Cap() != source.Cap() {
		t.Fatalf("Cap() = %d, want %d", owned.Cap(), source.Cap())
	}
	if owned.FreeLen() != source.FreeLen() {
		t.Fatalf("FreeLen() = %d, want %d (rear headroom must survive)", owned.FreeLen(), source.FreeLen())
	}
	if owned.RawCap() != source.RawCap() {
		t.Fatalf("RawCap() = %d, want %d", owned.RawCap(), source.RawCap())
	}
	if backingCap(owned) != backingCap(source) {
		t.Fatalf("backing allocation = %d, want the source's %d", backingCap(owned), backingCap(source))
	}
	if owned.Start() < frontHeadroom {
		t.Fatalf("front headroom %d is less than the source's %d", owned.Start(), frontHeadroom)
	}

	// The whole point of ToOwned is independence from the source backing array.
	source.Bytes()[0] = 0xFF
	if owned.Bytes()[0] == 0xFF {
		t.Fatal("owned buffer still aliases the source backing array")
	}
	owned.Bytes()[1] = 0xFE
	if source.Bytes()[1] == 0xFE {
		t.Fatal("owned buffer aliases the source backing array in the other direction")
	}
}

// poolBucketFor mirrors the bucket selection in defaultAllocator.Get / Put. The point of
// duplicating it here is that the tests assert on the REAL allocation, not on the
// requested length: NewSize(56).RawCap() is 64, and that is the number that matters.
func poolBucketFor(size int) int {
	if size <= 0 || size > MaxPooledBufferSize {
		return size
	}
	bucket := 64
	for bucket < size {
		bucket <<= 1
	}
	return bucket
}

// TestToOwnedOfAsIsAlreadyPayloadSized is the M03 measurement that decides the candidate
// inside this repository: every production `buf.As(x).ToOwned()` call site passes a slice
// whose length equals its capacity, so the "waste" a compact API would remove does not
// exist there -- both paths land in the same pool bucket.
func TestToOwnedOfAsIsAlreadyPayloadSized(t *testing.T) {
	for _, length := range []int{0, 3, 56, 261, 1400, 16384, 65535} {
		payload := testPayload(length)
		owned := As(payload).ToOwned()
		bucket := poolBucketFor(length)
		if backingCap(owned) != bucket {
			t.Fatalf("length %d: backing allocation = %d, want pool bucket %d", length, backingCap(owned), bucket)
		}
		if owned.RawCap() != length {
			t.Fatalf("length %d: RawCap() = %d, want the requested length (RawCap is len, not the bucket)",
				length, owned.RawCap())
		}
		// A hypothetical payload-only variant allocates NewSize(Len()), which is the same
		// bucket for every As-shaped call site, because Len() == the As slice length.
		compactBucket := poolBucketFor(owned.Len())
		if compactBucket != backingCap(owned) {
			t.Fatalf("length %d: a payload-only variant would allocate bucket %d, current does %d",
				length, compactBucket, backingCap(owned))
		}
		if owned.Cap() != length {
			t.Fatalf("length %d: Cap() = %d, want %d", length, owned.Cap(), length)
		}
		owned.Release()
	}
}

// TestToOwnedPooledSourceKeepsTheRearTheHandoffNeeds covers the one shape where the
// current ToOwned DOES allocate more than the payload: a pooled buffer that has been
// only partly consumed (prefix header read, payload left). That shape is the whole reason
// a compact API was proposed, and this test documents why the retained capacity is not
// inert: it is the operand of the headroom predicate in
// common/bufio/copy.go:WriteOwnedBuffer.
func TestToOwnedPooledSourceKeepsTheRearTheHandoffNeeds(t *testing.T) {
	// The VLESS legacy shape: buf.New() (32 KiB), Advance(16), payload left in place.
	source := New()
	defer source.Release()
	source.Advance(16)
	if _, err := source.Write(testPayload(240)); err != nil {
		t.Fatal("write source: ", err)
	}
	owned := source.ToOwned()
	defer owned.Release()

	if backingCap(owned) != 32768 {
		t.Fatalf("backing allocation = %d, want 32768", backingCap(owned))
	}
	if owned.Len() != 240 {
		t.Fatalf("Len() = %d, want 240", owned.Len())
	}

	// The predicate from WriteOwnedBuffer, restated with the writer geometries this
	// project actually advertises:
	//   transport/v2raywebsocket/writer.go  FrontHeadroom = 14
	//   protocol/shadowsocks/stream_mtu.go  FrontHeadroom = 18 or 27, RearHeadroom = 16
	//   transport/trojan/protocol.go        FrontHeadroom = KeyLength+5+MaxSocksaddrLength
	//   transport/device/device.go          FrontHeadroom = 0 when no return path
	type writerGeometry struct {
		name  string
		front int
		rear  int
	}
	geometries := []writerGeometry{
		{name: "websocket", front: 14, rear: 0},
		{name: "shadowsocks", front: 18, rear: 16},
		{name: "trojan", front: 56 + 5 + 259, rear: 0},
	}
	fits := func(front int, rear int, geometry writerGeometry) bool {
		return front >= geometry.front && rear >= geometry.rear
	}
	for _, geometry := range geometries {
		if !fits(owned.Start(), owned.FreeLen(), geometry) {
			continue
		}
		// This writer would take the owned buffer without a copy. A payload-only variant
		// has front 0 and rear 0, so it cannot satisfy the same writer.
		if fits(0, 0, geometry) {
			t.Fatalf("%s: geometry %+v is satisfied by a payload-only buffer, the test case is vacuous",
				geometry.name, geometry)
		}
	}

	// The rear headroom is what the pooled source purchases here: 32 KiB free, so any
	// rear requirement up to that bound is met without a copy, while a payload-only
	// buffer satisfies none of them.
	compact := NewSize(owned.Len())
	compact.end = owned.Len()
	defer compact.Release()
	if compact.FreeLen() != 0 {
		t.Fatalf("a payload-only buffer should have no rear headroom, got %d", compact.FreeLen())
	}
	if owned.FreeLen() < 16 {
		t.Fatalf("owned rear headroom %d does not cover the smallest advertised rear (16)", owned.FreeLen())
	}
}

// TestOwnedHeldFootprint quantifies the resident cost of holding owned buffers, which is
// the only number that matters for this candidate: sync.Pool makes the per-call B/op of
// both variants zero in steady state, so "bytes saved per call" is the wrong metric.
func TestOwnedHeldFootprint(t *testing.T) {
	if testing.Short() {
		t.Skip("footprint measurement allocates tens of MiB")
	}
	const (
		holders     = 1024
		payloadSize = 300
	)
	measure := func(name string, allocate func() *Buffer) uint64 {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		held := make([]*Buffer, 0, holders)
		for range holders {
			held = append(held, allocate())
		}
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		retained := after.HeapAlloc - before.HeapAlloc
		for _, buffer := range held {
			buffer.Release()
		}
		clear(held)
		runtime.KeepAlive(held)
		runtime.GC()
		t.Logf("%s: %d buffers held, HeapAlloc delta %d B (%.2f MiB)",
			name, holders, retained, float64(retained)/(1<<20))
		return retained
	}
	payload := testPayload(payloadSize)
	geometry := measure("geometry-preserving ToOwned", func() *Buffer {
		source := New()
		source.Advance(16)
		if _, err := source.Write(payload); err != nil {
			t.Fatal("write: ", err)
		}
		owned := source.ToOwned()
		source.Release()
		return owned
	})
	compact := measure("payload-only copy", func() *Buffer {
		buffer := NewSize(payloadSize)
		_, _ = buffer.Write(payload)
		return buffer
	})
	if compact == 0 {
		t.Fatal("payload-only footprint measured as zero, the measurement is not resolving")
	}
	if geometry < 8*compact {
		t.Fatalf("geometry footprint %d is not at least 8x the payload-only footprint %d",
			geometry, compact)
	}
}
