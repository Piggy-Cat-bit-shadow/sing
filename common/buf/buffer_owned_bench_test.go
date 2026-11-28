package buf

import "testing"

// These benchmarks model the call sites that actually exist at this pin rather than an
// invented one. Each case reproduces the SOURCE geometry of the real caller and then runs
// the two candidate implementations on it:
//
//	toOwned     the current Buffer.ToOwned (geometry preserving)
//	compactCopy a payload-only copy, i.e. what a naive "fix" would do
//
// Two things are reported because they answer different questions and only the first one
// decides the candidate:
//
//	backing-B  the pool bucket (cap of the backing array) the produced buffer pins while it is
//	           held -- the resident cost. NOT RawCap(): that is len(b.data), i.e. the request.
//	B/op       the amortised allocation; ~0 for BOTH variants because NewSize goes through
//	           sync.Pool, so a per-call byte saving cannot be read off B/op at all.
func BenchmarkToOwnedCallSites(b *testing.B) {
	benchPayload := make([]byte, 2048)
	cases := []struct {
		name  string
		build func() *Buffer
	}{
		{
			// JiejieBox transport/trojan/service.go:fallback:
			//   conn = bufio.NewCachedConn(conn, buf.As(header).ToOwned())
			// header is a <=56-byte array slice, so len == cap.
			name: "trojan-fallback-As-56B",
			build: func() *Buffer {
				return As(benchPayload[:56])
			},
		},
		{
			// sing-quic tuic/service.go:handleStream:
			//   buffer := buf.NewSize(2 + M.MaxSocksaddrLength)   // 261 -> bucket 512
			//   ... read version+command, parse the address, then:
			//   if !buffer.IsEmpty() { conn = bufio.NewCachedConn(conn, buffer.ToOwned()) }
			// A pipelined payload leaves a few bytes behind.
			name: "tuic-prefix-NewSize-261B-left-6B",
			build: func() *Buffer {
				buffer := NewSize(2 + 259)
				buffer.Resize(9, 6)
				return buffer
			},
		},
		{
			// sing-vmess service.go (legacyProtocol branch), a pinned dependency of this
			// product:
			//   requestBuffer := buf.New()
			//   requestBuffer.Advance(16)
			//   reader = bufio.NewCachedReader(conn, requestBuffer.ToOwned())
			// The owned buffer is held while the connection's first read is pending, which
			// includes the outbound dial.
			name: "vless-legacy-New-32KiB-left-240B",
			build: func() *Buffer {
				buffer := New()
				buffer.Advance(16)
				_, _ = buffer.Write(benchPayload[:240])
				return buffer
			},
		},
		{
			// sing-vmess service.go (normal branch):
			//   if !legacyProtocol && requestBuffer.Len() > 0 {
			//       reader = bufio.NewCachedReader(reader, requestBuffer.ToOwned())
			//   }
			name: "vless-normal-New-32KiB-left-300B",
			build: func() *Buffer {
				buffer := New()
				_, _ = buffer.Write(benchPayload[:300])
				return buffer
			},
		},
		{
			// sing-vmess vless/vision.go:unPadding:
			//   return []*buf.Buffer{buf.As(buffer).ToOwned()}
			// A sub-slice of the read buffer; len == cap again.
			name: "vision-As-1400B",
			build: func() *Buffer {
				return As(benchPayload[:1400])
			},
		},
	}
	for _, testCase := range cases {
		b.Run(testCase.name, func(b *testing.B) {
			// Geometry is measured once, outside the timed region: it is a property of
			// the implementation, not a per-call cost.
			source := testCase.build()
			owned := source.ToOwned()
			source.Release()
			toOwnedBacking := backingCap(owned)
			heldLength := owned.Len()
			owned.Release()

			compact := newPayloadOnly(heldLength)
			compactBacking := backingCap(compact)
			compact.Release()

			b.Run("toOwned", func(b *testing.B) {
				// ResetTimer clears the custom metric map, so the metrics have to be
				// reported after it.
				b.ResetTimer()
				b.ReportAllocs()
				b.ReportMetric(float64(toOwnedBacking), "backing-B")
				for range b.N {
					source := testCase.build()
					owned := source.ToOwned()
					source.Release()
					owned.Release()
				}
			})
			b.Run("compactCopy", func(b *testing.B) {
				b.ResetTimer()
				b.ReportAllocs()
				b.ReportMetric(float64(compactBacking), "backing-B")
				for range b.N {
					source := testCase.build()
					compact := newPayloadOnly(source.Len())
					copy(compact.Bytes(), source.Bytes())
					source.Release()
					compact.Release()
				}
			})
			b.Logf("held payload %d B: toOwned pins %d B, payload-only pins %d B",
				heldLength, toOwnedBacking, compactBacking)
		})
	}
}

// newPayloadOnly is the hypothetical compact API: an owned buffer whose capacity is the
// payload, so Start() == 0 and FreeLen() == 0.
func newPayloadOnly(length int) *Buffer {
	buffer := NewSize(length)
	buffer.end = length
	return buffer
}
