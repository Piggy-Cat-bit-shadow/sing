//go:build linux

package control_test

import (
	"encoding/binary"
	"net/netip"
	"testing"
	"unsafe"

	"github.com/sagernet/sing/common/control"
	"golang.org/x/sys/unix"
)

// TestAuditTProxyOOBPacketBoundaries parses kernel control messages from raw
// bytes: short cmsg data used to be sliced at fixed offsets and panicked. A
// complete IPv4 message must still decode to its original destination.
func TestAuditTProxyOOBPacketBoundaries(t *testing.T) {
	short4 := make([]byte, unix.CmsgSpace(0))
	header := (*unix.Cmsghdr)(unsafe.Pointer(&short4[0]))
	header.Level = unix.SOL_IP
	header.Type = unix.IP_RECVORIGDSTADDR
	header.SetLen(unix.CmsgLen(0))
	if _, err := control.GetOriginalDestinationFromOOB(short4); err == nil {
		t.Fatal("zero-length IPv4 control message accepted")
	}

	short6 := make([]byte, unix.CmsgSpace(8))
	header6 := (*unix.Cmsghdr)(unsafe.Pointer(&short6[0]))
	header6.Level = unix.SOL_IPV6
	header6.Type = unix.IPV6_RECVORIGDSTADDR
	header6.SetLen(unix.CmsgLen(8))
	if _, err := control.GetOriginalDestinationFromOOB(short6); err == nil {
		t.Fatal("8-byte IPv6 control message accepted for a 24-byte address")
	}

	complete := make([]byte, unix.CmsgSpace(8))
	headerGood := (*unix.Cmsghdr)(unsafe.Pointer(&complete[0]))
	headerGood.Level = unix.SOL_IP
	headerGood.Type = unix.IP_RECVORIGDSTADDR
	headerGood.SetLen(unix.CmsgLen(8))
	data := complete[unix.CmsgLen(0):]
	binary.BigEndian.PutUint16(data[0:2], unix.AF_INET)
	binary.BigEndian.PutUint16(data[2:4], 443)
	data[4], data[5], data[6], data[7] = 192, 0, 2, 1
	destination, err := control.GetOriginalDestinationFromOOB(complete)
	if err != nil {
		t.Fatalf("complete IPv4 control message rejected: %v", err)
	}
	if destination != netip.MustParseAddrPort("192.0.2.1:443") {
		t.Fatalf("decoded destination = %v", destination)
	}
}
