package rw_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/sagernet/sing/common/rw"
)

type r24FailWriter struct{ err error }

func (w r24FailWriter) Write([]byte) (int, error) { return 0, w.err }

// TestAuditR24WriteUVariantFullUint64Range pins the full uint64 uvarint range.
// WriteUVariant used an [8]byte scratch buffer; values >= 1<<56 need 9 or 10
// bytes, so binary.PutUvarint panicked on the out-of-range write.
func TestAuditR24WriteUVariantFullUint64Range(t *testing.T) {
	values := []uint64{
		0, 1, 0x7f, 0x80, 0x3fff, 0x4000,
		1<<56 - 1, 1 << 56, 1<<56 + 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64,
	}
	for _, value := range values {
		var wire bytes.Buffer
		if err := rw.WriteUVariant(&wire, value); err != nil {
			t.Fatalf("WriteUVariant(%#x): %v", value, err)
		}
		var want [binary.MaxVarintLen64]byte
		wantLen := binary.PutUvarint(want[:], value)
		if got := wire.Bytes(); !bytes.Equal(got, want[:wantLen]) {
			t.Fatalf("WriteUVariant(%#x) = %x, want %x", value, got, want[:wantLen])
		}
		if gotLen := rw.UVariantLen(value); gotLen != wantLen {
			t.Fatalf("UVariantLen(%#x) = %d, wire length = %d", value, gotLen, wantLen)
		}
		decoded, err := rw.ReadUVariant(bytes.NewReader(wire.Bytes()))
		if err != nil || decoded != value {
			t.Fatalf("ReadUVariant(WriteUVariant(%#x)) = %#x, %v", value, decoded, err)
		}
	}
}

// TestAuditR24WriteUVariantPropagatesWriterError checks the error path remains
// intact for both small and >8-byte values.
func TestAuditR24WriteUVariantPropagatesWriterError(t *testing.T) {
	injected := errors.New("injected writer error")
	for _, value := range []uint64{1, 1 << 56, math.MaxUint64} {
		if err := rw.WriteUVariant(r24FailWriter{err: injected}, value); !errors.Is(err, injected) {
			t.Fatalf("WriteUVariant(%#x) error = %v, want injected error", value, err)
		}
	}
}

// TestAuditR24ReadUVariantRejectsTruncated ensures decoding does not accept a
// prefix of a >8-byte value.
func TestAuditR24ReadUVariantRejectsTruncated(t *testing.T) {
	var wire bytes.Buffer
	if err := rw.WriteUVariant(&wire, math.MaxUint64); err != nil {
		t.Fatal(err)
	}
	complete := wire.Bytes()
	for cut := 0; cut < len(complete); cut++ {
		if value, err := rw.ReadUVariant(bytes.NewReader(complete[:cut])); err == nil {
			t.Fatalf("truncated %d/%d bytes decoded as %#x", cut, len(complete), value)
		}
	}
	if _, err := rw.ReadUVariant(bytes.NewReader(complete[:0])); !errors.Is(err, io.EOF) {
		t.Fatalf("empty read error = %v, want io.EOF", err)
	}
}
