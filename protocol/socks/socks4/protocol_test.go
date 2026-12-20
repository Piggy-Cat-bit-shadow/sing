package socks4

import (
	"bytes"
	"fmt"
	"net/netip"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
)

func captureWriteResponse(response Response) (out []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	var buffer bytes.Buffer
	err = WriteResponse(&buffer, response)
	return buffer.Bytes(), err
}

// TestWriteResponseAlwaysWritesEightBytes pins the fixed-size SOCKS4 reply. The
// writer built an 8-byte buffer, then wrote Destination.Addr.AsSlice() into it
// without validating the address: an invalid address (all failure replies built
// without a Destination, and LazyConn.HandshakeFailure for SOCKS4) produced a
// 6-byte frame, and an IPv6 address overflowed the buffer and panicked. Both
// corrupt the reply stream; SOCKS4 can only carry an IPv4 address, so anything
// else is reported as 0.0.0.0.
func TestWriteResponseAlwaysWritesEightBytes(t *testing.T) {
	testCases := []struct {
		name        string
		destination M.Socksaddr
		replyCode   byte
		wantAddress [4]byte
	}{
		{
			name:        "IPv4 address is written unchanged",
			destination: M.ParseSocksaddrHostPort("127.0.0.1", 1080),
			replyCode:   ReplyCodeGranted,
			wantAddress: [4]byte{127, 0, 0, 1},
		},
		{
			name:        "zero destination used by failure replies",
			destination: M.Socksaddr{},
			replyCode:   ReplyCodeRejectedOrFailed,
			wantAddress: [4]byte{},
		},
		{
			name:        "domain destination",
			destination: M.ParseSocksaddrHostPort("example.com", 1080),
			replyCode:   ReplyCodeGranted,
			wantAddress: [4]byte{},
		},
		{
			name:        "IPv6 destination",
			destination: M.Socksaddr{Addr: netip.MustParseAddr("2001:db8::1"), Port: 1080},
			replyCode:   ReplyCodeGranted,
			wantAddress: [4]byte{},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			response := Response{ReplyCode: testCase.replyCode, Destination: testCase.destination}
			out, err := captureWriteResponse(response)
			if err != nil {
				t.Fatalf("WriteResponse failed: %v", err)
			}
			if len(out) != 8 {
				t.Fatalf("reply length = %d, want the fixed SOCKS4 length 8 (bytes %v)", len(out), out)
			}
			if out[0] != 0 || out[1] != testCase.replyCode {
				t.Fatalf("reply prefix = %v, want version 0 and code %d", out[:2], testCase.replyCode)
			}
			if got := [4]byte(out[4:8]); got != testCase.wantAddress {
				t.Fatalf("reply address = %v, want %v", got, testCase.wantAddress)
			}
		})
	}
}
