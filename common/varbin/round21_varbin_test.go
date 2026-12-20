package varbin

import (
	"bytes"
	stdBinary "encoding/binary"
	"io"
	"math"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing/common/buf"
)

type round21CountingAllocator struct {
	inner buf.Allocator
	live  atomic.Int64
}

func (a *round21CountingAllocator) Get(size int) []byte {
	data := a.inner.Get(size)
	if data != nil {
		a.live.Add(1)
	}
	return data
}

func (a *round21CountingAllocator) Put(data []byte) error {
	err := a.inner.Put(data)
	if err == nil && data != nil {
		a.live.Add(-1)
	}
	return err
}

func round21InstallCountingAllocator(t *testing.T) *round21CountingAllocator {
	t.Helper()
	allocator := &round21CountingAllocator{inner: buf.DefaultAllocator}
	buf.DefaultAllocator = allocator
	t.Cleanup(func() { buf.DefaultAllocator = allocator.inner })
	return allocator
}

func TestRound21UvarintLenMatchesEncoding(t *testing.T) {
	values := []uint64{
		0, 1, 127, 128,
		1<<14 - 1, 1 << 14,
		1<<21 - 1, 1 << 21,
		1<<28 - 1, 1 << 28,
		1<<35 - 1, 1 << 35,
		1<<42 - 1, 1 << 42,
		1<<49 - 1, 1 << 49,
		1<<56 - 1, 1 << 56,
		1<<63 - 1, 1 << 63,
		math.MaxUint64,
	}
	var scratch [stdBinary.MaxVarintLen64]byte
	for _, value := range values {
		want := stdBinary.PutUvarint(scratch[:], value)
		if got := UvarintLen(value); got != want {
			t.Errorf("UvarintLen(%d) = %d, want %d", value, got, want)
		}
	}
}

type round21PlainWriter struct {
	writer io.Writer
}

func (w round21PlainWriter) Write(p []byte) (int, error) {
	return w.writer.Write(p)
}

func TestRound21WriteBaseSliceFlushesToPlainWriter(t *testing.T) {
	allocator := round21InstallCountingAllocator(t)
	var output bytes.Buffer
	payload := []uint16{1, 2, 300, 65535}
	if err := Write(round21PlainWriter{writer: &output}, stdBinary.BigEndian, payload); err != nil {
		t.Fatalf("Write returned %v", err)
	}
	if output.Len() == 0 {
		t.Fatal("Write returned nil but the plain writer received no bytes")
	}
	decoded, err := ReadSlice[uint16](bytes.NewReader(output.Bytes()), stdBinary.BigEndian)
	if err != nil {
		t.Fatalf("ReadSlice returned %v", err)
	}
	if len(decoded) != len(payload) {
		t.Fatalf("decoded %d values, want %d", len(decoded), len(payload))
	}
	for index := range payload {
		if decoded[index] != payload[index] {
			t.Fatalf("decoded[%d] = %d, want %d", index, decoded[index], payload[index])
		}
	}
	if live := allocator.live.Load(); live != 0 {
		t.Fatalf("successful plain-writer write left %d pooled buffers live", live)
	}
}

type round21ErrorWriter struct{}

func (round21ErrorWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestRound21WriteReleasesBufferedWriterOnError(t *testing.T) {
	allocator := round21InstallCountingAllocator(t)
	payload := struct{ Data string }{Data: strings.Repeat("x", 2048)}
	err := Write(round21ErrorWriter{}, stdBinary.BigEndian, payload)
	if err == nil {
		t.Fatal("Write unexpectedly succeeded with a failing writer")
	}
	if live := allocator.live.Load(); live != 0 {
		t.Fatalf("failed write left %d pooled buffers live", live)
	}
}

type round21ArrayRecord struct {
	Flags  [4]byte
	Ports  [3]uint16
	Nested [2][3]uint8
}

func TestRound21DeprecatedCodecRoundTripsArrays(t *testing.T) {
	want := round21ArrayRecord{
		Flags:  [4]byte{1, 2, 3, 4},
		Ports:  [3]uint16{80, 443, 65535},
		Nested: [2][3]uint8{{1, 2, 3}, {4, 5, 6}},
	}
	var encoded bytes.Buffer
	if err := Write(&encoded, stdBinary.BigEndian, want); err != nil {
		t.Fatalf("Write returned %v", err)
	}
	got, err := ReadValue[round21ArrayRecord](bytes.NewReader(encoded.Bytes()), stdBinary.BigEndian)
	if err != nil {
		t.Fatalf("ReadValue returned %v", err)
	}
	if got != want {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}
