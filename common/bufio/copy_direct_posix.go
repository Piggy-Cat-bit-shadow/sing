//go:build !windows

package bufio

import (
	"io"
	"net/netip"
	"os"
	"syscall"
	"unsafe"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/control"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/unix"
)

var _ N.ReadWaiter = (*syscallReadWaiter)(nil)

type syscallReadWaiter struct {
	rawConn  syscall.RawConn
	readErr  error
	readFunc func(fd uintptr) (done bool)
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
		buffer := w.options.NewBuffer()
		freeBytes := buffer.FreeBytes()
		var readN int
		readN, w.readErr = unix.Read(int(fd), freeBytes)
		delivered := false
		if readN > 0 ||
			(readN == 0 && w.readErr == nil && len(freeBytes) > 0 && isEmptyDatagram(fd)) {
			// A zero-byte read on a datagram socket is a delivered empty datagram,
			// not EOF. Keep and return the empty buffer.
			buffer.Truncate(readN)
			w.options.PostReturn(buffer)
			w.buffer = buffer
			delivered = true
		} else {
			buffer.Release()
		}
		//goland:noinspection GoDirectComparisonOfErrors
		if w.readErr == unix.EAGAIN {
			return false
		}
		if readN == 0 && w.readErr == nil && !delivered {
			w.readErr = io.EOF
		}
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
	buffers     []*buf.Buffer
	iovecList   []unix.Iovec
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
	w.iovecList = make([]unix.Iovec, options.BatchSize)
	w.readFunc = func(fd uintptr) (done bool) {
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
			readN     uintptr
			readErrno unix.Errno
		)
		//nolint:staticcheck
		readN, _, readErrno = unix.Syscall(unix.SYS_READV, fd, uintptr(unsafe.Pointer(&w.iovecList[0])), uintptr(len(w.iovecList)))
		//goland:noinspection GoDirectComparisonOfErrors
		if readErrno == unix.EAGAIN || readErrno == unix.EWOULDBLOCK {
			// Nothing was read, so the read function is about to hand control back to the
			// poller and the goroutine may stay parked until the peer sends again. The
			// buffers contain no data: give them back instead of pinning a batch (up to
			// BatchSize * 64 KiB once the copy has grown) for the whole idle period. The
			// next call acquires them again after readiness. The single-buffer waiter
			// already behaves this way.
			w.releaseBuffers()
			return false
		} else if readErrno != 0 {
			// readN is a uintptr and a failed readv returns -1, so it must not be tested
			// against zero or used as a length here: a failed read hands nothing over.
			w.readErr = readErrno
			w.releaseBuffers()
			return true
		} else {
			w.readErr = nil
		}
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
		} else if hasCapacity && isEmptyDatagram(fd) {
			// A zero-length datagram is one delivered packet. Release the unused
			// batch slots and hand back exactly one empty buffer.
			w.releaseBuffers()
			buffer := w.options.NewBuffer()
			w.options.PostReturn(buffer)
			w.buffers[0] = buffer
			w.readBuffers = 1
		} else {
			// EOF: no buffer is handed to the caller, so none may stay referenced by the
			// waiter. The unused slots kept for the next batch would otherwise leak to the
			// garbage collector with the waiter.
			w.releaseBuffers()
			w.readErr = io.EOF
		}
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
		buffer := w.options.NewPacketBuffer()
		var readN int
		var from unix.Sockaddr
		readN, _, _, from, w.readErr = unix.Recvmsg(int(fd), buffer.FreeBytes(), nil, 0)
		//goland:noinspection GoDirectComparisonOfErrors
		if w.readErr != nil {
			buffer.Release()
			return w.readErr != syscall.EAGAIN
		}
		if readN == 0 && control.IsUDPEOF(fd) {
			buffer.Release()
			w.readErr = io.EOF
			return true
		}
		if readN > 0 {
			buffer.Truncate(readN)
		}
		w.options.PostReturn(buffer)
		w.buffer = buffer
		switch fromAddr := from.(type) {
		case *unix.SockaddrInet4:
			w.readFrom = M.SocksaddrFrom(netip.AddrFrom4(fromAddr.Addr), uint16(fromAddr.Port))
		case *unix.SockaddrInet6:
			w.readFrom = M.SocksaddrFrom(netip.AddrFrom16(fromAddr.Addr), uint16(fromAddr.Port)).Unwrap()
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
		if w.readErr == io.EOF {
			return nil, M.Socksaddr{}, io.EOF
		}
		err = E.Cause(w.readErr, "raw read")
		return
	}
	buffer = w.buffer
	w.buffer = nil
	destination = w.readFrom
	return
}

func isEmptyDatagram(fd uintptr) bool {
	socketType, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TYPE)
	return err == nil && socketType == unix.SOCK_DGRAM && !control.IsUDPEOF(fd)
}
