package buf

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func round21InstallAllocator(t *testing.T, allocator Allocator) {
	t.Helper()
	previous := DefaultAllocator
	DefaultAllocator = allocator
	t.Cleanup(func() { DefaultAllocator = previous })
}

// round21SlabAllocator never recycles the slice and records every Put. It is used
// only by non-parallel tests in this file.
type round21SlabAllocator struct {
	mu    sync.Mutex
	gets  int
	puts  int
	first chan struct{}
	other chan struct{}
}

func newRound21SlabAllocator() *round21SlabAllocator {
	return &round21SlabAllocator{first: make(chan struct{}, 1), other: make(chan struct{}, 1)}
}

func (a *round21SlabAllocator) Get(size int) []byte {
	a.mu.Lock()
	a.gets++
	a.mu.Unlock()
	return make([]byte, size)
}

func (a *round21SlabAllocator) Put(data []byte) error {
	a.mu.Lock()
	a.puts++
	putCount := a.puts
	a.mu.Unlock()
	if putCount == 1 {
		select {
		case a.first <- struct{}{}:
		default:
		}
		// If a second Release also passed the reference-count check, it will
		// reach this Put while the first call is still parked here (the winner
		// has not cleared the Buffer yet). Waiting a bounded time turns that
		// interleaving into a deterministic double-Put failure without hanging
		// the corrected implementation, whose second Release never gets here.
		select {
		case <-a.other:
		case <-time.After(150 * time.Millisecond):
		}
	} else {
		select {
		case a.other <- struct{}{}:
		default:
		}
	}
	return nil
}

func (a *round21SlabAllocator) snapshot() (gets, puts int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.gets, a.puts
}

func TestRound21WritePartialReportsShortBuffer(t *testing.T) {
	buffer := NewSize(4)
	defer buffer.Release()
	n, err := buffer.Write([]byte("abcdef"))
	if n != 4 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("Write returned %d, %v; want 4, io.ErrShortBuffer", n, err)
	}
	if got := string(buffer.Bytes()); got != "abcd" {
		t.Fatalf("Write left %q, want %q", got, "abcd")
	}
}

func TestRound21WriteStringPartialReportsShortBuffer(t *testing.T) {
	buffer := NewSize(4)
	defer buffer.Release()
	n, err := buffer.WriteString("abcdef")
	if n != 4 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("WriteString returned %d, %v; want 4, io.ErrShortBuffer", n, err)
	}
	if got := string(buffer.Bytes()); got != "abcd" {
		t.Fatalf("WriteString left %q, want %q", got, "abcd")
	}
}

func TestRound21ReadFromFullKeepsAccumulatedCount(t *testing.T) {
	buffer := NewSize(4)
	defer buffer.Release()
	n, err := buffer.ReadFrom(strings.NewReader("abcdef"))
	if n != 4 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadFrom returned %d, %v; want 4, io.ErrShortBuffer", n, err)
	}
	if got := string(buffer.Bytes()); got != "abcd" {
		t.Fatalf("ReadFrom left %q, want %q", got, "abcd")
	}
}

func TestRound21ReadFromExactFillKeepsCount(t *testing.T) {
	buffer := NewSize(4)
	defer buffer.Release()
	n, err := buffer.ReadFrom(strings.NewReader("abcd"))
	if n != 4 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadFrom returned %d, %v; want 4, io.ErrShortBuffer", n, err)
	}
	if got := string(buffer.Bytes()); got != "abcd" {
		t.Fatalf("ReadFrom left %q, want %q", got, "abcd")
	}
}

func TestRound21ReadFromStopsCleanlyAtEOF(t *testing.T) {
	buffer := NewSize(8)
	defer buffer.Release()
	n, err := buffer.ReadFrom(strings.NewReader("abc"))
	if n != 3 || err != nil {
		t.Fatalf("ReadFrom returned %d, %v; want 3, nil", n, err)
	}
	if got := string(buffer.Bytes()); got != "abc" {
		t.Fatalf("ReadFrom left %q, want %q", got, "abc")
	}
}

func TestRound21WriteRuneEncodesUTF8(t *testing.T) {
	for _, testCase := range []struct {
		rune  rune
		bytes string
	}{
		{'A', "A"},
		{'é', "é"},
		{'世', "世"},
		{'🙂', "🙂"},
	} {
		buffer := NewSize(8)
		n, err := buffer.WriteRune(testCase.rune)
		if err != nil || n != len(testCase.bytes) || string(buffer.Bytes()) != testCase.bytes {
			t.Errorf("WriteRune(%q) = (%d, %v), bytes %q; want (%d, nil), bytes %q",
				testCase.rune, n, err, buffer.Bytes(), len(testCase.bytes), testCase.bytes)
		}
		buffer.Release()
	}
}

func TestRound21WriteRuneShortBufferDoesNotTearEncoding(t *testing.T) {
	buffer := NewSize(2)
	defer buffer.Release()
	n, err := buffer.WriteRune('世')
	if n != 0 || !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("WriteRune returned %d, %v; want 0, io.ErrShortBuffer", n, err)
	}
	if buffer.Len() != 0 {
		t.Fatalf("WriteRune left %d bytes of an incomplete encoding", buffer.Len())
	}
}

func TestRound21ConcurrentReleasePutsExactlyOnce(t *testing.T) {
	allocator := newRound21SlabAllocator()
	round21InstallAllocator(t, allocator)
	buffer := NewSize(64)
	start := make(chan struct{})
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	for range 2 {
		go func() {
			defer waitGroup.Done()
			<-start
			buffer.Release()
		}()
	}
	close(start)
	waitGroup.Wait()
	_, puts := allocator.snapshot()
	if puts != 1 {
		t.Fatalf("two concurrent Releases called Put %d times, want exactly 1", puts)
	}
}

func TestRound21ReleaseRemainsIdempotent(t *testing.T) {
	allocator := newRound21SlabAllocator()
	round21InstallAllocator(t, allocator)
	buffer := NewSize(64)
	buffer.Release()
	buffer.Release()
	_, puts := allocator.snapshot()
	if puts != 1 {
		t.Fatalf("repeated Releases called Put %d times, want exactly 1", puts)
	}
}

func TestRound21DecRefDoesNotAutoRelease(t *testing.T) {
	allocator := newRound21SlabAllocator()
	round21InstallAllocator(t, allocator)
	buffer := NewSize(8)
	buffer.IncRef()
	buffer.DecRef()
	if _, puts := allocator.snapshot(); puts != 0 {
		t.Fatalf("DecRef to zero called Put %d times; the historical contract requires an explicit Release", puts)
	}
	if n, err := buffer.WriteString("ok"); n != 2 || err != nil {
		t.Fatalf("buffer was not usable after DecRef to zero: %d, %v", n, err)
	}
	buffer.Release()
	if _, puts := allocator.snapshot(); puts != 1 {
		t.Fatalf("explicit Release after DecRef put %d times, want 1", puts)
	}
}
