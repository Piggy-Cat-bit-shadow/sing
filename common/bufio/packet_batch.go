package bufio

import (
	"errors"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// packetBatchPartialError carries which packets of a failed batch were
// delivered. PacketTooBig is normally handled by dropping the offending
// datagram and continuing, and a fatal write can still happen after some
// earlier datagrams in the same batch were sent. A bare error cannot tell the
// copy loop which lengths may be billed, so batch writers that know the answer
// return this wrapper. Writers that cannot answer conservatively return the
// bare error (the copy loop then bills none of the batch).
type packetBatchPartialError struct {
	err       error
	delivered []bool
}

func (e *packetBatchPartialError) Error() string                { return e.err.Error() }
func (e *packetBatchPartialError) Unwrap() error                { return e.err }
func (e *packetBatchPartialError) packetBatchDelivered() []bool { return e.delivered }

func wrapPacketBatchError(err error, delivered []bool) error {
	if err == nil {
		return nil
	}
	return &packetBatchPartialError{err: err, delivered: delivered}
}

func packetBatchDelivered(err error, count int) ([]bool, bool) {
	var detailed interface{ packetBatchDelivered() []bool }
	if !errors.As(err, &detailed) {
		return nil, false
	}
	delivered := detailed.packetBatchDelivered()
	if len(delivered) != count {
		return nil, false
	}
	return delivered, true
}

func CreatePacketBatchWriter(writer N.PacketWriter) (N.PacketBatchWriter, bool) {
	if batchCreator, isBatchCreator := writer.(N.PacketBatchWriteCreator); isBatchCreator {
		return batchCreator.CreatePacketBatchWriter()
	}
	if batchWriter, isBatchWriter := writer.(N.PacketBatchWriter); isBatchWriter {
		return batchWriter, true
	}
	if batchWriter, created := createSyscallPacketBatchWriter(writer); created {
		return batchWriter, true
	}
	if u, ok := writer.(N.WriterWithUpstream); ok && u.WriterReplaceable() {
		if u, ok := writer.(N.WithUpstreamWriter); ok {
			return CreatePacketBatchWriter(u.UpstreamWriter().(N.PacketWriter))
		}
		if u, ok := writer.(common.WithUpstream); ok {
			return CreatePacketBatchWriter(u.Upstream().(N.PacketWriter))
		}
	}
	return nil, false
}

func CreateConnectedPacketBatchWriter(writer N.PacketWriter) (N.ConnectedPacketBatchWriter, bool) {
	if batchCreator, isBatchCreator := writer.(N.ConnectedPacketBatchWriteCreator); isBatchCreator {
		return batchCreator.CreateConnectedPacketBatchWriter()
	}
	if batchWriter, isBatchWriter := writer.(N.ConnectedPacketBatchWriter); isBatchWriter {
		return batchWriter, true
	}
	if batchWriter, created := createSyscallConnectedPacketBatchWriter(writer); created {
		return batchWriter, true
	}
	if u, ok := writer.(N.WriterWithUpstream); !ok || !u.WriterReplaceable() {
		return nil, false
	}
	if u, ok := writer.(N.WithUpstreamWriter); ok {
		return CreateConnectedPacketBatchWriter(u.UpstreamWriter().(N.PacketWriter))
	}
	if u, ok := writer.(common.WithUpstream); ok {
		return CreateConnectedPacketBatchWriter(u.Upstream().(N.PacketWriter))
	}
	return nil, false
}

func NewPacketBatchWriter(writer N.PacketWriter) N.PacketBatchWriter {
	if batchWriter, created := CreatePacketBatchWriter(writer); created {
		return batchWriter
	}
	return &fallbackPacketBatchWriter{writer}
}

func NewConnectedPacketBatchWriter(writer N.PacketWriter) N.ConnectedPacketBatchWriter {
	if batchWriter, created := CreateConnectedPacketBatchWriter(writer); created {
		return batchWriter
	}
	return &fallbackConnectedPacketBatchWriter{writer}
}

type fallbackPacketBatchWriter struct {
	writer N.PacketWriter
}

func (w *fallbackPacketBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	var messageTooLongErr error
	delivered := make([]bool, len(buffers))
	for index, buffer := range buffers {
		err := w.writer.WritePacket(buffer, destinations[index])
		if err != nil {
			buffer.Leak()
			if N.IsPacketTooBig(err) {
				messageTooLongErr = err
				continue
			}
			buf.ReleaseMulti(buffers[index+1:])
			return wrapPacketBatchError(err, delivered)
		}
		delivered[index] = true
	}
	return wrapPacketBatchError(messageTooLongErr, delivered)
}

type fallbackConnectedPacketBatchWriter struct {
	writer N.PacketWriter
}

func (w *fallbackConnectedPacketBatchWriter) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
	var messageTooLongErr error
	delivered := make([]bool, len(buffers))
	for index, buffer := range buffers {
		err := w.writer.WritePacket(buffer, M.Socksaddr{})
		if err != nil {
			buffer.Leak()
			if N.IsPacketTooBig(err) {
				messageTooLongErr = err
				continue
			}
			buf.ReleaseMulti(buffers[index+1:])
			return wrapPacketBatchError(err, delivered)
		}
		delivered[index] = true
	}
	return wrapPacketBatchError(messageTooLongErr, delivered)
}
