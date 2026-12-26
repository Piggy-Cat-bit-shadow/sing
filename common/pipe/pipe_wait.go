package pipe

import (
	"io"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
)

var _ N.ReadWaiter = (*pipe)(nil)

func (p *pipe) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	p.readWaitOptions = options
	return false
}

func (p *pipe) WaitReadBuffer() (*buf.Buffer, error) {
	data, err := p.receive()
	if err != nil {
		return nil, err
	}
	buffer := p.readWaitOptions.NewBuffer()
	// Fork's bounded read-wait buffers may be smaller than one upstream pipe
	// message (for example MTU 1). Consume only the available prefix and tell
	// the looped pipe writer how many bytes were accepted so it can resend the
	// remainder; returning ErrShortBuffer here would stall that loop.
	n := copy(buffer.FreeBytes(), data)
	buffer.Truncate(n)
	p.rdTx <- n
	if n == 0 && len(data) > 0 {
		buffer.Release()
		return nil, io.ErrShortBuffer
	}
	p.readWaitOptions.PostReturn(buffer)
	return buffer, nil
}
