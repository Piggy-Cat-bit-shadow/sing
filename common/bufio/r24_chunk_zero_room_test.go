package bufio

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/sagernet/sing/common/buf"
)

// TestAuditR24ChunkReaderZeroRoomReturnsError covers the Round21 residual: a
// full destination buffer made ReadBuffer consume upstream into its cache,
// silently swallow ErrShortBuffer and return nil with zero progress. It must
// report io.ErrShortBuffer without touching upstream/cache, leaving all bytes
// available to the next call.
func TestAuditR24ChunkReaderZeroRoomReturnsError(t *testing.T) {
	reader := NewChunkReader(strings.NewReader("abcdefgh"), 8)
	full := buf.NewSize(4)
	if _, err := full.Write([]byte("xxxx")); err != nil {
		t.Fatal(err)
	}
	err := reader.ReadBuffer(full)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadBuffer(full) = %v, want io.ErrShortBuffer", err)
	}
	if got := string(full.Bytes()); got != "xxxx" {
		t.Fatalf("full destination was modified: %q", got)
	}
	next := buf.NewSize(8)
	if err = reader.ReadBuffer(next); err != nil {
		t.Fatalf("ReadBuffer after zero-room rejection: %v", err)
	}
	if got := string(next.Bytes()); got != "abcdefgh" {
		t.Fatalf("next ReadBuffer delivered %q, want %q", got, "abcdefgh")
	}
	full.Release()
	next.Release()
}

// TestAuditR24ChunkReaderDrainsCacheBeforeLargeDestination isolates the cache
// ordering bug the zero-room test exposed: once a small read left bytes in the
// cache, a later ReadBuffer whose FreeLen >= maxChunkSize took the upstream fast
// path, skipped the cache and lost those bytes.
func TestAuditR24ChunkReaderDrainsCacheBeforeLargeDestination(t *testing.T) {
	reader := NewChunkReader(strings.NewReader("abcdefgh"), 8)
	first := buf.NewSize(2)
	if err := reader.ReadBuffer(first); err != nil {
		t.Fatalf("small ReadBuffer: %v", err)
	}
	if got := string(first.Bytes()); got != "ab" {
		t.Fatalf("first small read = %q, want ab", got)
	}
	next := buf.NewSize(8)
	if err := reader.ReadBuffer(next); err != nil {
		t.Fatalf("large ReadBuffer with cached bytes: %v", err)
	}
	if got := string(next.Bytes()); got != "cdefgh" {
		t.Fatalf("large ReadBuffer delivered %q, want cached remainder cdefgh", got)
	}
	first.Release()
	next.Release()
}

// TestAuditR24ChunkReaderZeroRoomWithNonEmptyCache covers the same no-progress
// path when the reader already holds cached bytes from a previous small read.
func TestAuditR24ChunkReaderZeroRoomWithNonEmptyCache(t *testing.T) {
	reader := NewChunkReader(strings.NewReader("abcdefgh"), 8)
	first := buf.NewSize(2)
	if err := reader.ReadBuffer(first); err != nil {
		t.Fatalf("small ReadBuffer: %v", err)
	}
	if got := string(first.Bytes()); got != "ab" {
		t.Fatalf("first small read = %q, want ab", got)
	}
	full := buf.NewSize(4)
	if _, err := full.Write([]byte("xxxx")); err != nil {
		t.Fatal(err)
	}
	err := reader.ReadBuffer(full)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadBuffer(full, cached) = %v, want io.ErrShortBuffer", err)
	}
	if got := string(full.Bytes()); got != "xxxx" {
		t.Fatalf("full destination was modified: %q", got)
	}
	rest := buf.NewSize(8)
	if err = reader.ReadBuffer(rest); err != nil {
		t.Fatalf("ReadBuffer after cached zero-room rejection: %v", err)
	}
	if got := string(rest.Bytes()); got != "cdefgh" {
		t.Fatalf("remaining cached bytes = %q, want cdefgh", got)
	}
	first.Release()
	full.Release()
	rest.Release()
}
