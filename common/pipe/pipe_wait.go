package pipe

import (
	"errors"
	"io"
	"net"
	"os"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
)

var _ N.ReadWaiter = (*pipe)(nil)

func (p *pipe) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	p.readWaitOptions = options
	return false
}

func (p *pipe) WaitReadBuffer() (buffer *buf.Buffer, err error) {
	buffer, err = p.waitReadBuffer()
	if err != nil && err != io.EOF && err != io.ErrClosedPipe {
		err = &net.OpError{Op: "read", Net: "pipe", Err: err}
	}
	return
}

func (p *pipe) waitReadBuffer() (buffer *buf.Buffer, err error) {
	switch {
	case isClosedChan(p.localDone):
		return nil, io.ErrClosedPipe
	case isClosedChan(p.remoteDone):
		return nil, io.EOF
	case isClosedChan(p.readDeadline.Wait()):
		return nil, os.ErrDeadlineExceeded
	}
	select {
	case bw := <-p.rdRx:
		buffer = p.readWaitOptions.NewBuffer()
		var (
			nr       int
			writeErr error
		)
		nr, writeErr = buffer.Write(bw)
		if writeErr != nil && !errors.Is(writeErr, io.ErrShortBuffer) {
			// Tell the writer how much was consumed even when the read fails:
			// its write loop is waiting for this acknowledgement.
			p.rdTx <- nr
			buffer.Release()
			return nil, writeErr
		}
		if nr == 0 && len(bw) > 0 {
			// No room at all: finish this transfer round without consuming
			// anything so the writer can wait for a reader with a larger
			// buffer instead of blocking forever on rdTx.
			p.rdTx <- nr
			buffer.Release()
			return nil, writeErr
		}
		p.rdTx <- nr
		if nr > 0 || len(bw) == 0 {
			p.readWaitOptions.PostReturn(buffer)
		}
		return
	case <-p.localDone:
		return nil, io.ErrClosedPipe
	case <-p.remoteDone:
		return nil, io.EOF
	case <-p.readDeadline.Wait():
		return nil, os.ErrDeadlineExceeded
	}
}
