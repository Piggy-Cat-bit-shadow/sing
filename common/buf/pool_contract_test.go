package buf

import (
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
)

// The tests in this file are the buffer/queue half of the mandated专项 Debug: capacity and
// headroom, pool bucketing, shared ownership and release, partial failure, double release,
// negative and overflow arguments. They pin behaviour that already exists; none of them
// changes production code. They exist because every one of those properties is load-bearing
// for the ownership hand-offs that this line of work touches (WriteOwnedBuffer, ToOwned,
// CachedConn/CachedReader refcounts).

type countingAllocator struct {
	inner Allocator
	gets  atomic.Int64
	puts  atomic.Int64
}

func (a *countingAllocator) Get(size int) []byte {
	a.gets.Add(1)
	return a.inner.Get(size)
}

func (a *countingAllocator) Put(buffer []byte) error {
	a.puts.Add(1)
	return a.inner.Put(buffer)
}

func withCountingAllocator(t *testing.T) *countingAllocator {
	t.Helper()
	allocator := &countingAllocator{inner: DefaultAllocator}
	previous := DefaultAllocator
	DefaultAllocator = allocator
	t.Cleanup(func() { DefaultAllocator = previous })
	return allocator
}

// TestNewSizePoolBuckets records the REAL allocation behind a requested length. This is the
// number the candidate measurement must use: NewSize(56) does not allocate 56 bytes.
func TestNewSizePoolBuckets(t *testing.T) {
	cases := []struct {
		requested int
		bucket    int
		managed   bool
	}{
		{requested: 0, bucket: 0, managed: false},
		{requested: 1, bucket: 64, managed: true},
		{requested: 56, bucket: 64, managed: true},
		{requested: 64, bucket: 64, managed: true},
		{requested: 65, bucket: 128, managed: true},
		{requested: 261, bucket: 512, managed: true},
		{requested: 300, bucket: 512, managed: true},
		{requested: 1400, bucket: 2048, managed: true},
		{requested: 4036, bucket: 4096, managed: true},
		{requested: 4096, bucket: 4096, managed: true},
		{requested: 16384, bucket: 16384, managed: true},
		{requested: 32768, bucket: 32768, managed: true},
		{requested: 65536, bucket: 65536, managed: true},
		{requested: MaxPooledBufferSize, bucket: MaxPooledBufferSize, managed: true},
		{requested: MaxPooledBufferSize + 1, bucket: MaxPooledBufferSize + 1, managed: false},
	}
	for _, testCase := range cases {
		buffer := NewSize(testCase.requested)
		if backingCap(buffer) != testCase.bucket {
			t.Fatalf("NewSize(%d): backing allocation = %d, want %d", testCase.requested, backingCap(buffer), testCase.bucket)
		}
		if buffer.RawCap() != testCase.requested {
			t.Fatalf("NewSize(%d): RawCap() = %d, want the requested length (RawCap is len, not the bucket)",
				testCase.requested, buffer.RawCap())
		}
		if buffer.Cap() != testCase.requested {
			t.Fatalf("NewSize(%d): Cap() = %d, want the requested length", testCase.requested, buffer.Cap())
		}
		if buffer.managed != testCase.managed {
			t.Fatalf("NewSize(%d): managed = %v, want %v", testCase.requested, buffer.managed, testCase.managed)
		}
		buffer.Release()
	}
}

// TestReleaseRefcountAndIdempotence covers the shared-buffer contract used by
// CachedConn/CachedReader/CachedPacketConn: a buffer with outstanding references must not
// return to the pool, and a redundant release after that must not either.
func TestReleaseRefcountAndIdempotence(t *testing.T) {
	allocator := withCountingAllocator(t)
	buffer := NewSize(100)
	if allocator.puts.Load() != 0 {
		t.Fatal("allocation performed a Put")
	}
	buffer.IncRef()
	buffer.Release()
	if puts := allocator.puts.Load(); puts != 0 {
		t.Fatalf("released with a live reference: puts = %d, want 0", puts)
	}
	buffer.DecRef()
	buffer.Release()
	if puts := allocator.puts.Load(); puts != 1 {
		t.Fatalf("puts = %d after the last reference was dropped, want 1", puts)
	}
	// A second release must be absorbed: Buffer.Release clears the managed state, so the
	// pool never receives the same array twice. Callers must still not rely on this --
	// the ownership contract is enforced at the call site, see
	// common/bufio/owned_buffer_test.go.
	buffer.Release()
	if puts := allocator.puts.Load(); puts != 1 {
		t.Fatalf("puts = %d after a redundant release, want 1", puts)
	}
}

// TestReleaseOfNonManagedBufferDoesNotPut guards the other half: As/With/oversized buffers
// are not pool owned and must never reach the allocator.
func TestReleaseOfNonManagedBufferDoesNotPut(t *testing.T) {
	allocator := withCountingAllocator(t)
	As(make([]byte, 16)).Release()
	With(make([]byte, 16)).Release()
	NewSize(MaxPooledBufferSize + 1).Release()
	if puts := allocator.puts.Load(); puts != 0 {
		t.Fatalf("puts = %d for non-managed buffers, want 0", puts)
	}
}

// TestReadFullFromPartialRead covers partial failure: a short read must be reported and must
// not advance the buffer past the bytes that were actually produced.
func TestReadFullFromPartialRead(t *testing.T) {
	buffer := NewSize(64)
	defer buffer.Release()
	reader := io.MultiReader(strings.NewReader("12345"), errorReader{err: io.ErrUnexpectedEOF})
	n, err := buffer.ReadFullFrom(reader, 10)
	if n != 5 {
		t.Fatalf("n = %d, want 5", n)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	if buffer.Len() != 5 {
		t.Fatalf("Len() = %d, want 5", buffer.Len())
	}
	if string(buffer.Bytes()) != "12345" {
		t.Fatalf("Bytes() = %q, want %q", buffer.Bytes(), "12345")
	}
}

// TestReadFullFromRejectsOversize covers the pre-check: an oversized request is refused
// before the reader is touched and leaves the buffer unchanged.
func TestReadFullFromRejectsOversize(t *testing.T) {
	buffer := NewSize(16)
	defer buffer.Release()
	_, err := buffer.ReadFullFrom(strings.NewReader("x"), 17)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("err = %v, want io.ErrShortBuffer", err)
	}
	if buffer.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", buffer.Len())
	}
}

type errorReader struct {
	err error
}

func (r errorReader) Read([]byte) (int, error) {
	return 0, r.err
}

func requirePanic(t *testing.T, name string, action func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", name)
		}
	}()
	action()
}

// TestHeadroomAndCapacityGuards covers the negative and overflow arguments named by the
// debug list. Headroom is expressed as start/end/capacity, so an underflow silently
// corrupting it would be worse than a panic.
func TestHeadroomAndCapacityGuards(t *testing.T) {
	buffer := NewSize(64)
	defer buffer.Release()
	buffer.Resize(8, 0)
	if buffer.Start() != 8 || buffer.FreeLen() != 56 {
		t.Fatalf("Resize produced start %d free %d", buffer.Start(), buffer.FreeLen())
	}
	requirePanic(t, "ExtendHeader beyond the front headroom", func() { buffer.ExtendHeader(9) })
	requirePanic(t, "Extend beyond the rear headroom", func() { buffer.Extend(57) })
	requirePanic(t, "negative Extend", func() { buffer.Extend(-1) })
	requirePanic(t, "Reserve beyond the capacity", func() { buffer.Reserve(65) })
	requirePanic(t, "OverCap beyond the raw capacity", func() { buffer.OverCap(65) })
	if buffer.Start() != 8 || buffer.Cap() != 64 {
		t.Fatalf("a rejected argument mutated the buffer: start %d cap %d", buffer.Start(), buffer.Cap())
	}
}

// TestWriteRefusesToOverflow covers the writer side of the same boundary: a full buffer
// reports io.ErrShortBuffer instead of growing or silently dropping bytes.
func TestWriteRefusesToOverflow(t *testing.T) {
	buffer := NewSize(8)
	defer buffer.Release()
	if _, err := buffer.Write(make([]byte, 8)); err != nil {
		t.Fatal("write within capacity: ", err)
	}
	if !buffer.IsFull() {
		t.Fatal("buffer should be full")
	}
	if n, err := buffer.Write([]byte{1}); n != 0 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("Write on a full buffer = (%d, %v), want (0, io.ErrShortBuffer)", n, err)
	}
	if err := buffer.WriteByte(1); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("WriteByte on a full buffer = %v, want io.ErrShortBuffer", err)
	}
}
