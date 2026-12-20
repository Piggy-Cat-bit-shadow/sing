package deadline

import (
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type fallbackPacketReader struct {
	*packetReader
	disablePipe atomic.Bool
	inRead      atomic.Bool
	stateMu     sync.Mutex
	// directReadHook is a test-only barrier invoked after the unarmed direct-read
	// decision and before the read is registered as in progress. Nil in production.
	directReadHook func()
}

func NewFallbackPacketReader(timeoutReader TimeoutPacketReader) PacketReader {
	return &fallbackPacketReader{packetReader: NewPacketReader(timeoutReader).(*packetReader)}
}

func (r *fallbackPacketReader) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	select {
	case result := <-r.result:
		return r.pipeReturnFrom(result, p)
	default:
	}
	select {
	case result := <-r.result:
		return r.pipeReturnFrom(result, p)
	case <-r.pipeDeadline.wait():
		return 0, nil, os.ErrDeadlineExceeded
	case <-r.done:
		r.stateMu.Lock()
		if r.disablePipe.Load() {
			r.stateMu.Unlock()
			// Return the token consumed by the case above before a direct read;
			// otherwise the following read in the permanent disabled mode waits on
			// three channels that can never become ready.
			r.done <- struct{}{}
			return r.TimeoutPacketReader.ReadFrom(p)
		}
		if !r.deadline.Load().IsZero() {
			r.stateMu.Unlock()
			go r.pipeReadFrom(len(p))
			break
		}
		if r.directReadHook != nil {
			r.directReadHook()
		}
		r.inRead.Store(true)
		r.stateMu.Unlock()
		r.done <- struct{}{}
		defer r.inRead.Store(false)
		n, addr, err = r.TimeoutPacketReader.ReadFrom(p)
		return
	}
	select {
	case result := <-r.result:
		return r.pipeReturnFrom(result, p)
	case <-r.pipeDeadline.wait():
		return 0, nil, os.ErrDeadlineExceeded
	}
}

func (r *fallbackPacketReader) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	select {
	case result := <-r.result:
		return r.pipeReturnFromBuffer(result, buffer)
	default:
	}
	select {
	case result := <-r.result:
		return r.pipeReturnFromBuffer(result, buffer)
	case <-r.pipeDeadline.wait():
		return M.Socksaddr{}, os.ErrDeadlineExceeded
	case <-r.done:
		r.stateMu.Lock()
		if r.disablePipe.Load() {
			r.stateMu.Unlock()
			r.done <- struct{}{}
			return r.TimeoutPacketReader.ReadPacket(buffer)
		}
		if !r.deadline.Load().IsZero() {
			r.stateMu.Unlock()
			go r.pipeReadFrom(buffer.FreeLen())
			break
		}
		if r.directReadHook != nil {
			r.directReadHook()
		}
		r.inRead.Store(true)
		r.stateMu.Unlock()
		r.done <- struct{}{}
		defer r.inRead.Store(false)
		destination, err = r.TimeoutPacketReader.ReadPacket(buffer)
		return
	}
	select {
	case result := <-r.result:
		return r.pipeReturnFromBuffer(result, buffer)
	case <-r.pipeDeadline.wait():
		return M.Socksaddr{}, os.ErrDeadlineExceeded
	}
}

func (r *fallbackPacketReader) SetReadDeadline(t time.Time) error {
	r.stateMu.Lock()
	if r.disablePipe.Load() {
		r.stateMu.Unlock()
		return r.TimeoutPacketReader.SetReadDeadline(t)
	} else if r.inRead.Load() {
		r.disablePipe.Store(true)
		r.stateMu.Unlock()
		return r.TimeoutPacketReader.SetReadDeadline(t)
	}
	err := r.packetReader.SetReadDeadline(t)
	r.stateMu.Unlock()
	return err
}

func (r *fallbackPacketReader) ReaderReplaceable() bool {
	return r.disablePipe.Load() || r.packetReader.ReaderReplaceable()
}

func (r *fallbackPacketReader) UpstreamReader() any {
	return r.packetReader.UpstreamReader()
}
