package deadline

import (
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common/buf"
)

type fallbackReader struct {
	*reader
	disablePipe atomic.Bool
	inRead      atomic.Bool
	// stateMu orders the transition from an unarmed direct read to SetReadDeadline.
	// The zero-deadline check, inRead registration and deadline routing must be one
	// decision: a SetReadDeadline arriving between the check and inRead.Store used
	// to arm only the internal pipe timer while the direct read blocked on the
	// underlying reader with no deadline at all.
	stateMu sync.Mutex
	// directReadHook is a test-only barrier invoked after the unarmed direct-read
	// decision and before the read is registered as in progress. Nil in production.
	directReadHook func()
}

func NewFallbackReader(timeoutReader TimeoutReader) Reader {
	return &fallbackReader{reader: NewReader(timeoutReader).(*reader)}
}

func (r *fallbackReader) Read(p []byte) (n int, err error) {
	select {
	case result := <-r.result:
		return r.pipeReturn(result, p)
	default:
	}
	select {
	case result := <-r.result:
		return r.pipeReturn(result, p)
	case <-r.pipeDeadline.wait():
		return 0, os.ErrDeadlineExceeded
	case <-r.done:
		r.stateMu.Lock()
		if r.disablePipe.Load() {
			r.stateMu.Unlock()
			// This path consumed the done token above. Hand it back before the
			// blocking read: once disablePipe is set, every read takes this branch,
			// so losing the token here would make the read after next block forever.
			r.done <- struct{}{}
			return r.ExtendedReader.Read(p)
		}
		if !r.deadline.Load().IsZero() {
			r.stateMu.Unlock()
			go r.pipeRead(len(p))
			break
		}
		if r.directReadHook != nil {
			r.directReadHook()
		}
		r.inRead.Store(true)
		r.stateMu.Unlock()
		r.done <- struct{}{}
		defer r.inRead.Store(false)
		n, err = r.ExtendedReader.Read(p)
		return
	}
	select {
	case result := <-r.result:
		return r.pipeReturn(result, p)
	case <-r.pipeDeadline.wait():
		return 0, os.ErrDeadlineExceeded
	}
}

func (r *fallbackReader) ReadBuffer(buffer *buf.Buffer) error {
	select {
	case result := <-r.result:
		return r.pipeReturnBuffer(result, buffer)
	default:
	}
	select {
	case result := <-r.result:
		return r.pipeReturnBuffer(result, buffer)
	case <-r.pipeDeadline.wait():
		return os.ErrDeadlineExceeded
	case <-r.done:
		r.stateMu.Lock()
		if r.disablePipe.Load() {
			r.stateMu.Unlock()
			r.done <- struct{}{}
			return r.ExtendedReader.ReadBuffer(buffer)
		}
		if !r.deadline.Load().IsZero() {
			r.stateMu.Unlock()
			go r.pipeRead(buffer.FreeLen())
			break
		}
		if r.directReadHook != nil {
			r.directReadHook()
		}
		r.inRead.Store(true)
		r.stateMu.Unlock()
		r.done <- struct{}{}
		defer r.inRead.Store(false)
		return r.ExtendedReader.ReadBuffer(buffer)
	}
	select {
	case result := <-r.result:
		return r.pipeReturnBuffer(result, buffer)
	case <-r.pipeDeadline.wait():
		return os.ErrDeadlineExceeded
	}
}

func (r *fallbackReader) SetReadDeadline(t time.Time) error {
	r.stateMu.Lock()
	if r.disablePipe.Load() {
		r.stateMu.Unlock()
		return r.timeoutReader.SetReadDeadline(t)
	} else if r.inRead.Load() {
		r.disablePipe.Store(true)
		r.stateMu.Unlock()
		return r.timeoutReader.SetReadDeadline(t)
	}
	err := r.reader.SetReadDeadline(t)
	r.stateMu.Unlock()
	return err
}

func (r *fallbackReader) ReaderReplaceable() bool {
	return r.disablePipe.Load() || r.reader.ReaderReplaceable()
}

func (r *fallbackReader) UpstreamReader() any {
	return r.reader.UpstreamReader()
}
