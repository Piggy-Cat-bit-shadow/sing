package http

import (
	"net/http"
	"testing"
)

func TestSourceAddressSkipsWhitespaceAndInvalidForwardedForValues(t *testing.T) {
	request := &http.Request{
		RemoteAddr: "192.0.2.1:1234",
		Header: http.Header{
			"X-Forwarded-For": {"unknown, 198.51.100.7, 203.0.113.9"},
		},
	}
	got := SourceAddress(request)
	if got.AddrString() != "198.51.100.7" {
		t.Fatalf("SourceAddress = %v, want the first valid forwarded address 198.51.100.7; "+
			"whitespace after the comma made every later entry unparsable", got)
	}
}

func TestSourceAddressReadsEveryForwardedForField(t *testing.T) {
	request := &http.Request{
		RemoteAddr: "192.0.2.1:1234",
		Header: http.Header{
			"X-Forwarded-For": {"unknown", "198.51.100.7"},
		},
	}
	got := SourceAddress(request)
	if got.AddrString() != "198.51.100.7" {
		t.Fatalf("SourceAddress = %v, want 198.51.100.7 from the second X-Forwarded-For field", got)
	}
}
