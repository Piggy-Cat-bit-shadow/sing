package bufio

import (
	"io"
	"net/netip"
	"os"
	"syscall"

	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/windows"
)

var _ N.ReadWaiter = (*syscallReadWaiter)(nil)

type syscallReadWaiter struct {
	rawConn  syscall.RawConn
	readErr  error
	readFunc func(fd uintptr) (done bool)
	hasData  bool
	buffer   *buf.Buffer
	options  N.ReadWaitOptions
}

func createSyscallReadWaiter(reader any) (*syscallReadWaiter, bool) {
	if syscallConn, isSyscallConn := reader.(syscall.Conn); isSyscallConn {
		rawConn, err := syscallConn.SyscallConn()
		if err == nil {
			return &syscallReadWaiter{rawConn: rawConn}, true
		}
	}
	return nil, false
}

func (w *syscallReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	w.options = options
	w.readFunc = func(fd uintptr) (done bool) {
		if !w.hasData {
			w.hasData = true
			// golang's internal/poll.FD.RawRead will Use a zero-byte read as a way to get notified when this
			// socket is readable if we return false. So the `recv` syscall will not block the system thread.
			return false
		}
		buffer := w.options.NewBuffer()
		freeBytes := buffer.FreeBytes()
		var readN int32
		readN, w.readErr = recv(windows.Handle(fd), freeBytes, 0)
		delivered := false
		if readN > 0 ||
			(readN == 0 && w.readErr == nil && len(freeBytes) > 0 && isEmptyDatagram(fd)) {
			// On a datagram socket a successful recv of zero bytes is a delivered
			// empty datagram, not end-of-file. Keep and return the empty buffer.
			buffer.Truncate(int(readN))
			w.options.PostReturn(buffer)
			w.buffer = buffer
			delivered = true
		} else {
			buffer.Release()
		}
		if w.readErr == windows.WSAEWOULDBLOCK {
			return false
		}
		if readN == 0 && w.readErr == nil && !delivered {
			w.readErr = io.EOF
		}
		w.hasData = false
		return true
	}
	return false
}

func (w *syscallReadWaiter) WaitReadBuffer() (buffer *buf.Buffer, err error) {
	if w.readFunc == nil {
		return nil, os.ErrInvalid
	}
	err = w.rawConn.Read(w.readFunc)
	if err != nil {
		return
	}
	if w.readErr != nil {
		if w.readErr == io.EOF {
			return nil, io.EOF
		}
		return nil, E.Cause(w.readErr, "raw read")
	}
	buffer = w.buffer
	w.buffer = nil
	return
}

var _ N.VectorisedReadWaiter = (*vectorisedSyscallReadWaiter)(nil)

type vectorisedSyscallReadWaiter struct {
	rawConn     syscall.RawConn
	readBuffers int
	readErr     error
	readFunc    func(fd uintptr) (done bool)
	hasData     bool
	buffers     []*buf.Buffer
	iovecList   []windows.WSABuf
	options     N.ReadWaitOptions
}

func createVectorisedSyscallReadWaiter(reader any) (*vectorisedSyscallReadWaiter, bool) {
	if syscallConn, isSyscallConn := reader.(syscall.Conn); isSyscallConn {
		rawConn, err := syscallConn.SyscallConn()
		if err == nil {
			return &vectorisedSyscallReadWaiter{rawConn: rawConn}, true
		}
	}
	return nil, false
}

func (w *vectorisedSyscallReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	w.options = options
	w.buffers = make([]*buf.Buffer, options.BatchSize)
	w.iovecList = make([]windows.WSABuf, options.BatchSize)
	w.readFunc = func(fd uintptr) (done bool) {
		if !w.hasData {
			w.hasData = true
			// golang's internal/poll.FD.RawRead will Use a zero-byte read as a way to get notified when this
			// socket is readable if we return false. So the `recv` syscall will not block the system thread.
			//
			// Nothing was read, so the slots kept from the previous (possibly partial) batch are
			// empty and the poller may stay parked until the peer sends again: give them back
			// instead of pinning up to BatchSize empty buffers for the whole idle period.
			// They are acquired again after readiness.
			w.releaseBuffers()
			return false
		}
		hasCapacity := false
		for i := range w.buffers {
			buffer := w.buffers[i]
			if buffer == nil {
				buffer = w.options.NewBuffer()
				w.buffers[i] = buffer
			}
			freeLen := buffer.FreeLen()
			if freeLen > 0 {
				hasCapacity = true
			}
			w.iovecList[i] = buffer.Iovec(freeLen)
		}
		var (
			readN uint32
			flags uint32
		)
		//nolint:staticcheck
		w.readErr = windows.WSARecv(windows.Handle(fd), &w.iovecList[0], uint32(len(w.iovecList)), &readN, &flags, nil, nil)
		if readN > 0 {
			pendingN := int(readN)
			for _, buffer := range w.buffers {
				w.readBuffers++
				if pendingN > buffer.FreeLen() {
					pendingN -= buffer.FreeLen()
					buffer.Truncate(buffer.FreeLen())
					w.options.PostReturn(buffer)
				} else {
					buffer.Truncate(pendingN)
					w.options.PostReturn(buffer)
					break
				}
			}
		} else if readN == 0 && w.readErr == nil && hasCapacity && isEmptyDatagram(fd) {
			// A zero-length datagram is one delivered packet. Release the unused
			// batch slots and hand back exactly one empty buffer.
			w.releaseBuffers()
			buffer := w.options.NewBuffer()
			w.options.PostReturn(buffer)
			w.buffers[0] = buffer
			w.readBuffers = 1
		} else {
			// WSAEWOULDBLOCK, EOF or a read error: no buffer is handed to the caller, so
			// none may stay referenced by the waiter.
			w.releaseBuffers()
		}
		if w.readErr == windows.WSAEWOULDBLOCK {
			return false
		}
		if readN == 0 && w.readErr == nil && w.readBuffers == 0 {
			w.readErr = io.EOF
		}
		w.hasData = false
		return true
	}
	return false
}

// releaseBuffers gives back every batch slot the waiter still owns. Slots already handed to
// the caller were cleared by WaitReadBuffers, so this cannot release a buffer the writer owns.
func (w *vectorisedSyscallReadWaiter) releaseBuffers() {
	for i := range w.buffers {
		if w.buffers[i] != nil {
			w.buffers[i].Release()
			w.buffers[i] = nil
		}
	}
	clear(w.iovecList)
	w.readBuffers = 0
}

func (w *vectorisedSyscallReadWaiter) WaitReadBuffers() (buffers []*buf.Buffer, err error) {
	if w.readFunc == nil {
		return nil, os.ErrInvalid
	}
	err = w.rawConn.Read(w.readFunc)
	if err != nil {
		w.releaseBuffers()
		return
	}
	if w.readErr != nil {
		w.releaseBuffers()
		if w.readErr == io.EOF {
			return nil, io.EOF
		}
		return nil, E.Cause(w.readErr, "raw read")
	}
	buffers = make([]*buf.Buffer, w.readBuffers)
	for i := 0; i < w.readBuffers; i++ {
		buffers[i] = w.buffers[i]
		w.buffers[i] = nil
	}
	w.readBuffers = 0
	return
}

var _ N.PacketReadWaiter = (*syscallPacketReadWaiter)(nil)

type syscallPacketReadWaiter struct {
	rawConn  syscall.RawConn
	readErr  error
	readFrom M.Socksaddr
	readFunc func(fd uintptr) (done bool)
	hasData  bool
	buffer   *buf.Buffer
	options  N.ReadWaitOptions
}

func createSyscallPacketReadWaiter(reader any) (*syscallPacketReadWaiter, bool) {
	if syscallConn, isSyscallConn := reader.(syscall.Conn); isSyscallConn {
		rawConn, err := syscallConn.SyscallConn()
		if err == nil {
			return &syscallPacketReadWaiter{rawConn: rawConn}, true
		}
	}
	return nil, false
}

func (w *syscallPacketReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	w.options = options
	w.readFunc = func(fd uintptr) (done bool) {
		if !w.hasData {
			w.hasData = true
			// golang's internal/poll.FD.RawRead will Use a zero-byte read as a way to get notified when this
			// socket is readable if we return false. So the `recvfrom` syscall will not block the system thread.
			return false
		}
		w.hasData = false
		buffer := w.options.NewPacketBuffer()
		var readN int
		var from windows.Sockaddr
		readN, from, w.readErr = windows.Recvfrom(windows.Handle(fd), buffer.FreeBytes(), 0)
		//goland:noinspection GoDirectComparisonOfErrors
		if w.readErr != nil {
			buffer.Release()
			return w.readErr != windows.WSAEWOULDBLOCK
		}
		if readN > 0 {
			buffer.Truncate(readN)
		}
		w.options.PostReturn(buffer)
		w.buffer = buffer
		if from != nil {
			switch fromAddr := from.(type) {
			case *windows.SockaddrInet4:
				w.readFrom = M.SocksaddrFrom(netip.AddrFrom4(fromAddr.Addr), uint16(fromAddr.Port))
			case *windows.SockaddrInet6:
				w.readFrom = M.SocksaddrFrom(netip.AddrFrom16(fromAddr.Addr), uint16(fromAddr.Port)).Unwrap()
			}
		}
		return true
	}
	return false
}

func (w *syscallPacketReadWaiter) WaitReadPacket() (buffer *buf.Buffer, destination M.Socksaddr, err error) {
	if w.readFunc == nil {
		return nil, M.Socksaddr{}, os.ErrInvalid
	}
	err = w.rawConn.Read(w.readFunc)
	if err != nil {
		return
	}
	if w.readErr != nil {
		err = E.Cause(w.readErr, "raw read")
		return
	}
	buffer = w.buffer
	w.buffer = nil
	destination = w.readFrom
	return
}

// isEmptyDatagram reports whether fd is a datagram socket. On Windows a
// successful recv returning zero bytes on such a socket is a delivered
// zero-length datagram; a zero-byte read on a stream socket is EOF.
func isEmptyDatagram(fd uintptr) bool {
	const windowsSOType = 0x1008 // Winsock SO_TYPE; x/sys/windows does not export it.
	socketType, err := windows.GetsockoptInt(windows.Handle(fd), windows.SOL_SOCKET, windowsSOType)
	return err == nil && socketType == windows.SOCK_DGRAM
}
