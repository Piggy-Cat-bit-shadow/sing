package metadata

import (
	"encoding/binary"
	"net/netip"
	"unsafe"

	"golang.org/x/sys/windows"
)

func AddrPortFromSockaddr(sa windows.Sockaddr) netip.AddrPort {
	switch addr := sa.(type) {
	case *windows.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(addr.Addr), uint16(addr.Port))
	case *windows.SockaddrInet6:
		return netip.AddrPortFrom(netip.AddrFrom16(addr.Addr), uint16(addr.Port))
	default:
		return netip.AddrPort{}
	}
}

func AddrPortToSockaddr(addrPort netip.AddrPort) windows.Sockaddr {
	if addrPort.Addr().Is4() {
		return &windows.SockaddrInet4{
			Port: int(addrPort.Port()),
			Addr: addrPort.Addr().As4(),
		}
	} else {
		return &windows.SockaddrInet6{
			Port: int(addrPort.Port()),
			Addr: addrPort.Addr().As16(),
		}
	}
}

func AddrPortFromRawSockaddr(sa *windows.RawSockaddr) netip.AddrPort {
	switch sa.Family {
	case windows.AF_INET:
		sa4 := (*windows.RawSockaddrInet4)(unsafe.Pointer(sa))
		port := binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&sa4.Port))[:])
		return netip.AddrPortFrom(netip.AddrFrom4(sa4.Addr), port)
	case windows.AF_INET6:
		sa6 := (*windows.RawSockaddrInet6)(unsafe.Pointer(sa))
		port := binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&sa6.Port))[:])
		return netip.AddrPortFrom(netip.AddrFrom16(sa6.Addr), port)
	default:
		return netip.AddrPort{}
	}
}

// AddrPortToRawSockaddrAny writes the sockaddr for addrPort into name and returns the byte count to
// hand to Winsock. RawSockaddrAny is larger than either concrete sockaddr - unsafe.Sizeof gives 16
// for RawSockaddrInet4 and 28 for RawSockaddrInet6, while RawSockaddrAny is the 16-byte RawSockaddr
// plus 100 bytes of padding - so the conversion has to narrow: writing into a caller-owned
// RawSockaddrAny keeps every access inside the larger allocation. Widening a pointer to one of the
// small values into *RawSockaddrAny instead reaches past the allocation it came from, which is what
// the checkptr instrumentation behind -race rejects as "converted pointer straddles multiple
// allocations" - the fatal that TestWriteVectorisedPacket used to hit on Windows.
//
// This is also the cheaper shape on the data path: no allocation per call, and nothing escapes.
func AddrPortToRawSockaddrAny(name *windows.RawSockaddrAny, addrPort netip.AddrPort, forceInet6 bool) int32 {
	*name = windows.RawSockaddrAny{}
	if addrPort.Addr().Is4() && !forceInet6 {
		sa := (*windows.RawSockaddrInet4)(unsafe.Pointer(name))
		sa.Family = windows.AF_INET
		sa.Addr = addrPort.Addr().As4()
		binary.BigEndian.PutUint16((*[2]byte)(unsafe.Pointer(&sa.Port))[:], addrPort.Port())
		return int32(unsafe.Sizeof(*sa))
	}
	sa := (*windows.RawSockaddrInet6)(unsafe.Pointer(name))
	sa.Family = windows.AF_INET6
	sa.Addr = addrPort.Addr().As16()
	binary.BigEndian.PutUint16((*[2]byte)(unsafe.Pointer(&sa.Port))[:], addrPort.Port())
	return int32(unsafe.Sizeof(*sa))
}

// AddrPortToRawSockaddr returns a pointer and length Winsock can be handed. The pointed-to object is
// a full RawSockaddrAny rather than the 16/28-byte concrete sockaddr, so a caller that reinterprets
// the result as *RawSockaddrAny - which every Windows Winsock entry point requires - stays within
// the allocation it came from. Prefer AddrPortToRawSockaddrAny: it writes into a caller-owned union
// and needs no allocation.
func AddrPortToRawSockaddr(addrPort netip.AddrPort, forceInet6 bool) (name unsafe.Pointer, nameLen int32) {
	var rawName windows.RawSockaddrAny
	nameLen = AddrPortToRawSockaddrAny(&rawName, addrPort, forceInet6)
	return unsafe.Pointer(&rawName), nameLen
}
