package bufio

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing/common/buf"
)

// TestRound25ChunkReaderZeroRoomReturnsShortBuffer pins that a full target buffer
// is not reported as a successful zero-progress read. With a nil cache the old
// branch read a chunk from upstream into c.cache, ignored ReadFrom's
// io.ErrShortBuffer and returned nil; a caller looping on nil/same full buffer
// spins forever while the data sits in the private cache.
func TestRound25ChunkReaderZeroRoomReturnsShortBuffer(t *testing.T) {
	payload := []byte("abcdef")
	reader := NewChunkReader(bytes.NewReader(payload), 3)
	full := buf.NewSize(3)
	if _, err := full.Write([]byte("old")); err != nil {
		t.Fatal(err)
	}
	err := reader.ReadBuffer(full)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadBuffer with zero free space error = %v, want io.ErrShortBuffer", err)
	}
	if string(full.Bytes()) != "old" {
		t.Fatalf("full buffer was modified: %q", full.Bytes())
	}
	next := buf.NewSize(len(payload))
	defer next.Release()
	if err = reader.ReadBuffer(next); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadBuffer after short error: %v", err)
	}
	got := append([]byte(nil), next.Bytes()...)
	for len(got) < len(payload) {
		more := buf.NewSize(len(payload))
		err = reader.ReadBuffer(more)
		if err != nil && !errors.Is(err, io.EOF) {
			more.Release()
			t.Fatalf("follow-up ReadBuffer: %v", err)
		}
		if more.IsEmpty() {
			more.Release()
			break
		}
		got = append(got, more.Bytes()...)
		more.Release()
	}
	if string(got) != string(payload) {
		t.Fatalf("payload after zero-room error = %q, want %q", got, payload)
	}
}

// TestRound25ChunkReaderBuffersCacheBeforeDirectRead covers the cache branch
// with a mixed buffer size sequence. A small buffer fills c.cache with a chunk
// and copies part of it; the next call has room >= maxChunkSize and the old code
// took the direct upstream shortcut BEFORE looking at c.cache, skipping the
// still-cached remainder and losing/reordering bytes.
func TestRound25ChunkReaderBuffersCacheBeforeDirectRead(t *testing.T) {
	payload := []byte("abcdef")
	reader := NewChunkReader(bytes.NewReader(payload), 3)
	var got []byte
	small := buf.NewSize(2)
	if err := reader.ReadBuffer(small); err != nil {
		t.Fatalf("small ReadBuffer: %v", err)
	}
	got = append(got, small.Bytes()...)
	small.Release()
	for index := 0; index < 5 && len(got) < len(payload); index++ {
		large := buf.NewSize(10)
		err := reader.ReadBuffer(large)
		if err != nil && !errors.Is(err, io.EOF) {
			large.Release()
			t.Fatalf("large ReadBuffer %d: %v", index, err)
		}
		if large.IsEmpty() {
			large.Release()
			break
		}
		got = append(got, large.Bytes()...)
		large.Release()
	}
	if string(got) != string(payload) {
		t.Fatalf("payload after small->large buffer switch = %q, want %q (cached remainder skipped?)", got, payload)
	}
}
