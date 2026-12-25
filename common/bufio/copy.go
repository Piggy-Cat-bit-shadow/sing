package bufio

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/task"
)

const (
	DefaultIncreaseBufferAfter = 512 * 1000
	DefaultBatchSize           = 8
	DefaultPacketReadBatchSize = 64
)

func Copy(destination io.Writer, source io.Reader) (n int64, err error) {
	return CopyWithIncreateBuffer(destination, source, DefaultIncreaseBufferAfter, DefaultBatchSize)
}

func CopyWithIncreateBuffer(destination io.Writer, source io.Reader, increaseBufferAfter int64, batchSize int) (n int64, err error) {
	return copyWithIncreateBuffer(destination, source, increaseBufferAfter, batchSize, nil, nil)
}

// CopyWithIncreateBufferPermit is CopyWithIncreateBuffer with a growth-boundary seam.
//
// permit is asked only when the copy has reached increaseBufferAfter bytes, never when
// the copy starts; a nil permit is identical to CopyWithIncreateBuffer. The release it
// returns is called exactly once when this function returns, after the last enlarged
// buffer has been written. See IncreaseBufferPermit for the contract.
func CopyWithIncreateBufferPermit(destination io.Writer, source io.Reader, increaseBufferAfter int64, batchSize int, permit IncreaseBufferPermit) (n int64, err error) {
	return copyWithIncreateBuffer(destination, source, increaseBufferAfter, batchSize, permit, nil)
}

// CopyWithIncreateBufferPermitObserved is CopyWithIncreateBufferPermit with an optional
// observer for the real backing capacity and final release of buffers allocated through
// ReadWaitOptions. A nil observer is identical to CopyWithIncreateBufferPermit. The observer
// receives no Buffer pointer and is called once per acquire and only at the successful final
// Release, so a writer holding the buffer after WriteBuffer returns stays accounted until its
// own Release. It covers userspace read buffers of this copy call (including read-waiter and
// vectorised paths that allocate via ReadWaitOptions); kernel splice/direct and protocol write
// buffers are not observed.
func CopyWithIncreateBufferPermitObserved(destination io.Writer, source io.Reader, increaseBufferAfter int64, batchSize int, permit IncreaseBufferPermit, observer *buf.BufferObserver) (n int64, err error) {
	return copyWithIncreateBuffer(destination, source, increaseBufferAfter, batchSize, permit, observer)
}

func copyWithIncreateBuffer(destination io.Writer, source io.Reader, increaseBufferAfter int64, batchSize int, permit IncreaseBufferPermit, observer *buf.BufferObserver) (n int64, err error) {
	if source == nil {
		return 0, E.New("nil reader")
	} else if destination == nil {
		return 0, E.New("nil writer")
	}
	originSource := source
	var readCounters, writeCounters []N.CountFunc
	for {
		source, readCounters = N.UnwrapCountReader(source, readCounters)
		destination, writeCounters = N.UnwrapCountWriter(destination, writeCounters)
		if cachedSrc, isCached := source.(N.CachedReader); isCached {
			cachedBuffer := cachedSrc.ReadCached()
			if cachedBuffer != nil {
				dataLen := cachedBuffer.Len()
				var handedOver bool
				err, handedOver = WriteOwnedBuffer(destination, cachedBuffer)
				if !handedOver {
					cachedBuffer.Release()
				}
				if err != nil {
					return
				}
				for _, counter := range readCounters {
					counter(int64(dataLen))
				}
				for _, counter := range writeCounters {
					counter(int64(dataLen))
				}
				continue
			}
		}
		break
	}
	return copyWithCounters(destination, source, originSource, readCounters, writeCounters, increaseBufferAfter, batchSize, permit, observer)
}

func CopyWithCounters(destination io.Writer, source io.Reader, originSource io.Reader, readCounters []N.CountFunc, writeCounters []N.CountFunc, increaseBufferAfter int64, batchSize int) (n int64, err error) {
	return copyWithCounters(destination, source, originSource, readCounters, writeCounters, increaseBufferAfter, batchSize, nil, nil)
}

func copyWithCounters(destination io.Writer, source io.Reader, originSource io.Reader, readCounters []N.CountFunc, writeCounters []N.CountFunc, increaseBufferAfter int64, batchSize int, permit IncreaseBufferPermit, observer *buf.BufferObserver) (n int64, err error) {
	sourceReader := source
	destinationWriter := destination
	extendedDestination := NewExtendedWriter(destinationWriter)
	extendedSource := NewExtendedReader(sourceReader)
	readWaitOptions := N.NewReadWaitOptions(extendedSource, extendedDestination)
	readWaitOptions.BatchSize = batchSize
	readWaitOptions.BufferObserver = observer
	session := NewCopySession(destinationWriter, sourceReader, originSource, CopyOptions{
		ReadWaitOptions:      readWaitOptions,
		IncreaseBufferAfter:  increaseBufferAfter,
		IncreaseBufferPermit: permit,
		ReadCounters:         readCounters,
		WriteCounters:        writeCounters,
		Handshake:            N.NewHandshakeState(sourceReader, destinationWriter),
		BufferObserver:       observer,
	})
	// The release is owned here, not by a route goroutine wrapper: this is the frame
	// every exit path of the copy loops below returns through.
	defer session.releaseIncreaseBufferPermit()
	refreshUnwrap := func() {
		sourceReader, readCounters = N.UnwrapCountReader(sourceReader, readCounters)
		destinationWriter, writeCounters = N.UnwrapCountWriter(destinationWriter, writeCounters)
		extendedDestination = NewExtendedWriter(destinationWriter)
		extendedSource = NewExtendedReader(sourceReader)
		readWaitOptions := N.NewReadWaitOptions(extendedSource, extendedDestination)
		readWaitOptions.BatchSize = session.options.ReadWaitOptions.BatchSize
		readWaitOptions.BufferObserver = session.options.BufferObserver
		// A grant belongs to the whole copy session, not to the stage that asked for
		// it. Without carrying IncreaseBuffer across the refresh, the first read after
		// a handshake restart would allocate the small buffer again even though this
		// direction is still holding the permit.
		readWaitOptions.IncreaseBuffer = session.increaseBufferGranted
		session.options.ReadWaitOptions = readWaitOptions
		session.options.ReadCounters = readCounters
		session.options.WriteCounters = writeCounters
		session.source = sourceReader
		session.destination = destinationWriter
		session.ResetHandshake()
	}
	for {
		handled, directN, directErr := copyDirect(sourceReader, destinationWriter, session.options.ReadCounters, session.options.WriteCounters)
		n += directN
		if handled {
			// Direct/splice does not enter the userspace growth loop, so it never asks
			// the permit. Its successful bytes still belong to this copy session: if
			// the handshake restarts and the remaining copy falls back to userspace,
			// the threshold/retry milestones start from everything already delivered.
			session.increaseBufferTransferred += directN
			if errors.Is(directErr, N.ErrHandshakeCompleted) {
				refreshUnwrap()
				continue
			}
			return n, directErr
		}
		extN, extErr := copyExtended(session, extendedDestination, extendedSource)
		n += extN
		if errors.Is(extErr, N.ErrHandshakeCompleted) {
			refreshUnwrap()
			continue
		}
		return n, extErr
	}
}

func CopyExtended(originSource io.Reader, destination N.ExtendedWriter, source N.ExtendedReader, readCounters []N.CountFunc, writeCounters []N.CountFunc, increaseBufferAfter int64, batchSize int) (n int64, err error) {
	readWaitOptions := N.NewReadWaitOptions(source, destination)
	readWaitOptions.BatchSize = batchSize
	session := NewCopySession(destination, source, originSource, CopyOptions{
		ReadWaitOptions:     readWaitOptions,
		IncreaseBufferAfter: increaseBufferAfter,
		ReadCounters:        readCounters,
		WriteCounters:       writeCounters,
	})
	defer session.releaseIncreaseBufferPermit()
	return copyExtended(session, destination, source)
}

func copyExtended(session *CopySession, destination N.ExtendedWriter, source N.ExtendedReader) (n int64, err error) {
	options := session.options.ReadWaitOptions
	readWaiter, isReadWaiter := CreateReadWaiter(source)
	if isReadWaiter {
		needCopy := readWaiter.InitializeReadWaiter(options)
		if !needCopy || common.LowMemory {
			var handled bool
			handled, n, err = copyWaitWithPool(session, destination, source, readWaiter, options)
			if handled {
				return
			}
		}
	}
	return copyExtendedWithPool(session, destination, source)
}

// Deprecated: not used
func CopyExtendedBuffer(originSource io.Writer, destination N.ExtendedWriter, source N.ExtendedReader, buffer *buf.Buffer, readCounters []N.CountFunc, writeCounters []N.CountFunc) (n int64, err error) {
	buffer.IncRef()
	defer buffer.DecRef()
	frontHeadroom := N.CalculateFrontHeadroom(destination)
	rearHeadroom := N.CalculateRearHeadroom(destination)
	buffer.Resize(frontHeadroom, 0)
	buffer.Reserve(rearHeadroom)
	var notFirstTime bool
	for {
		err = source.ReadBuffer(buffer)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
				return
			}
			return
		}
		dataLen := buffer.Len()
		buffer.OverCap(rearHeadroom)
		err = destination.WriteBuffer(buffer)
		if err != nil {
			if !notFirstTime {
				err = N.ReportHandshakeFailure(originSource, err)
			}
			return
		}
		n += int64(dataLen)
		for _, counter := range readCounters {
			counter(int64(dataLen))
		}
		for _, counter := range writeCounters {
			counter(int64(dataLen))
		}
		notFirstTime = true
	}
}

func CopyExtendedWithPool(originSource io.Reader, destination N.ExtendedWriter, source N.ExtendedReader, readCounters []N.CountFunc, writeCounters []N.CountFunc, increaseBufferAfter int64) (n int64, err error) {
	readWaitOptions := N.NewReadWaitOptions(source, destination)
	session := NewCopySession(destination, source, originSource, CopyOptions{
		ReadWaitOptions:     readWaitOptions,
		IncreaseBufferAfter: increaseBufferAfter,
		ReadCounters:        readCounters,
		WriteCounters:       writeCounters,
	})
	defer session.releaseIncreaseBufferPermit()
	return copyExtendedWithPool(session, destination, source)
}

func copyExtendedWithPool(session *CopySession, destination N.ExtendedWriter, source N.ExtendedReader) (n int64, err error) {
	options := session.options.ReadWaitOptions
	var notFirstTime bool
	for {
		buffer := options.NewBuffer()
		err = source.ReadBuffer(buffer)
		if err != nil {
			buffer.Release()
			if errors.Is(err, io.EOF) {
				err = nil
				return
			}
			return
		}
		dataLen := buffer.Len()
		options.PostReturn(buffer)
		err = destination.WriteBuffer(buffer)
		if err != nil {
			buffer.Leak()
			if !notFirstTime {
				err = N.ReportHandshakeFailure(session.originSource, err)
			}
			return
		}
		n += int64(dataLen)
		if err = session.Transfer(int64(dataLen)); err != nil {
			return
		}
		notFirstTime = true
		if !options.IncreaseBuffer && session.options.IncreaseBufferAfter > 0 && session.increaseBufferTransferred >= session.options.IncreaseBufferAfter {
			// The decision is made exactly at the growth boundary, and only then: a
			// direction that never reaches this point never asks the seam.
			if session.tryIncreaseBuffer(session.increaseBufferTransferred) {
				options.IncreaseBuffer = true
			}
		}
	}
}

func CopyConn(ctx context.Context, source net.Conn, destination net.Conn) error {
	var group task.Group
	group.Append("upload", func(ctx context.Context) error {
		err := common.Error(Copy(destination, source))
		if err != nil {
			common.Close(destination)
			return err
		}
		destinationWriter, _ := N.UnwrapCountWriter(destination, nil)
		writeCloser, isWriteCloser := N.UnwrapWriter(destinationWriter).(N.WriteCloser)
		if !isWriteCloser {
			common.Close(destination)
			return nil
		}
		err = writeCloser.CloseWrite()
		if err != nil {
			common.Close(destination)
		}
		return err
	})
	group.Append("download", func(ctx context.Context) error {
		err := common.Error(Copy(source, destination))
		if err != nil {
			common.Close(source)
			return err
		}
		sourceWriter, _ := N.UnwrapCountWriter(source, nil)
		writeCloser, isWriteCloser := N.UnwrapWriter(sourceWriter).(N.WriteCloser)
		if !isWriteCloser {
			common.Close(source)
			return nil
		}
		err = writeCloser.CloseWrite()
		if err != nil {
			common.Close(source)
		}
		return err
	})
	group.Cleanup(func() {
		common.Close(source, destination)
	})
	return group.Run(ctx)
}

func CopyPacket(destinationConn N.PacketWriter, source N.PacketReader) (n int64, err error) {
	var readCounters, writeCounters []N.CountFunc
	originSource := source
	// delivered, not n > 0: an empty packet is still a packet, and a session that has already
	// handed one to the destination is past its handshake whatever its byte count says.
	delivered := false
	for {
		source, readCounters = N.UnwrapCountPacketReader(source, readCounters)
		destinationConn, writeCounters = N.UnwrapCountPacketWriter(destinationConn, writeCounters)
		if cachedReader, isCached := source.(N.CachedPacketReader); isCached {
			packet := cachedReader.ReadCachedPacket()
			if packet != nil {
				var cachedN int64
				cachedN, err = writePacketWithPool(originSource, destinationConn, []*N.PacketBuffer{packet}, readCounters, writeCounters, delivered)
				n += cachedN
				if err != nil {
					return
				}
				delivered = true
				continue
			}
		}
		break
	}
	copeN, err := copyPacketWithCounters(destinationConn, source, originSource, readCounters, writeCounters, delivered)
	n += copeN
	return
}

type packetCopySession struct {
	destination   N.PacketWriter
	source        N.PacketReader
	originSource  N.PacketReader
	readCounters  []N.CountFunc
	writeCounters []N.CountFunc
	handshake     N.HandshakeState
	upgradable    bool
}

func newPacketCopySession(destination N.PacketWriter, source N.PacketReader, originSource N.PacketReader, readCounters []N.CountFunc, writeCounters []N.CountFunc) *packetCopySession {
	session := &packetCopySession{
		destination:   destination,
		source:        source,
		originSource:  originSource,
		readCounters:  readCounters,
		writeCounters: writeCounters,
	}
	session.ResetHandshake()
	return session
}

func (s *packetCopySession) ResetHandshake() {
	s.handshake = N.NewPacketHandshakeState(s.source, s.destination)
	s.upgradable = s.handshake.Upgradable()
}

func (s *packetCopySession) Transfer(n int64) error {
	for _, counter := range s.readCounters {
		counter(n)
	}
	for _, counter := range s.writeCounters {
		counter(n)
	}
	if s.upgradable {
		return s.handshake.Check()
	}
	return nil
}

func (s *packetCopySession) TransferBatch(dataLens []int) error {
	for _, dataLen := range dataLens {
		n := int64(dataLen)
		for _, counter := range s.readCounters {
			counter(n)
		}
		for _, counter := range s.writeCounters {
			counter(n)
		}
	}
	if s.upgradable {
		return s.handshake.Check()
	}
	return nil
}

func CopyPacketWithCounters(destinationConn N.PacketWriter, source N.PacketReader, originSource N.PacketReader, readCounters []N.CountFunc, writeCounters []N.CountFunc) (n int64, err error) {
	return copyPacketWithCounters(destinationConn, source, originSource, readCounters, writeCounters, false)
}

func copyPacketWithCounters(destinationConn N.PacketWriter, source N.PacketReader, originSource N.PacketReader, readCounters []N.CountFunc, writeCounters []N.CountFunc, notFirstTime bool) (n int64, err error) {
	sourceReader := source
	destinationWriter := destinationConn
	// Drain N.CachedPacketReader BEFORE the session is built, exactly as CopyPacket and
	// copyWithIncreateBuffer do.
	//
	// A CachedPacketConn is deliberately not replaceable until its cached packet has been
	// taken: forwarding the inner reader earlier would let a batch read skip the cached bytes
	// and lose the first packet. But capability probing happens once, when the session is
	// built, and the per-packet loop it can fall back to never probes again. So probing while
	// the cache is still held locks the WHOLE session into one write per datagram, and the
	// cache being drained a moment later changes nothing.
	//
	// This entry point is the one route/conn.go's packetConnectionCopy calls, and route wraps
	// the first packet (plus any sniffed extra packets) of every UDP flow that sniffing read.
	// Without this loop, a sniffed session never reaches the batch path its inbound connection
	// provides.
	// delivered records that at least one packet has reached the destination, which is what
	// "not the first packet" means for handshake accounting. It is NOT the byte count: a cached
	// packet may legitimately be empty, and inferring the flag from n left the packet after an
	// empty one classified as the session's first, so ITS failure was reported as a handshake
	// failure on a session whose handshake had already happened.
	delivered := notFirstTime
	for {
		sourceReader, readCounters = N.UnwrapCountPacketReader(sourceReader, readCounters)
		destinationWriter, writeCounters = N.UnwrapCountPacketWriter(destinationWriter, writeCounters)
		if cachedReader, isCached := sourceReader.(N.CachedPacketReader); isCached {
			packet := cachedReader.ReadCachedPacket()
			if packet != nil {
				var cachedN int64
				cachedN, err = writePacketWithPool(originSource, destinationWriter, []*N.PacketBuffer{packet}, readCounters, writeCounters, delivered)
				n += cachedN
				if err != nil {
					return
				}
				delivered = true
				continue
			}
		}
		break
	}
	session := newPacketCopySession(destinationWriter, sourceReader, originSource, readCounters, writeCounters)
	refreshUnwrap := func() {
		sourceReader, readCounters = N.UnwrapCountPacketReader(sourceReader, readCounters)
		destinationWriter, writeCounters = N.UnwrapCountPacketWriter(destinationWriter, writeCounters)
		session.source = sourceReader
		session.destination = destinationWriter
		session.readCounters = readCounters
		session.writeCounters = writeCounters
		session.ResetHandshake()
	}
	for {
		var copyN int64
		copyN, err = copyPacketWithCountersOnce(session, delivered)
		n += copyN
		if errors.Is(err, N.ErrHandshakeCompleted) {
			refreshUnwrap()
			continue
		}
		return
	}
}

func copyPacketWithCountersOnce(session *packetCopySession, notFirstTime bool) (n int64, err error) {
	var (
		handled bool
		copeN   int64
	)
	source := session.source
	destinationConn := session.destination
	batchReadWaiter, isBatchReadWaiter := CreatePacketBatchReadWaiter(source)
	if isBatchReadWaiter {
		batchWriter, isBatchWriter := CreatePacketBatchWriter(destinationConn)
		if isBatchWriter {
			readWaitOptions := N.NewReadWaitOptions(source, destinationConn)
			readWaitOptions.BatchSize = DefaultPacketReadBatchSize
			needCopy := batchReadWaiter.InitializeReadWaiter(readWaitOptions)
			if !needCopy || common.LowMemory {
				handled, copeN, err = copyPacketBatchWaitWithPool(session, batchWriter, batchReadWaiter, notFirstTime)
				if handled {
					n += copeN
					return
				}
			}
		}
		connectedBatchWriter, isConnectedBatchWriter := CreateConnectedPacketBatchWriter(destinationConn)
		if isConnectedBatchWriter {
			readWaitOptions := N.NewReadWaitOptions(source, destinationConn)
			readWaitOptions.BatchSize = DefaultPacketReadBatchSize
			needCopy := batchReadWaiter.InitializeReadWaiter(readWaitOptions)
			if !needCopy || common.LowMemory {
				handled, copeN, err = copyPacketBatchToConnectedWaitWithPool(session, connectedBatchWriter, batchReadWaiter, notFirstTime)
				if handled {
					n += copeN
					return
				}
			}
		}
	}
	connectedBatchReadWaiter, isConnectedBatchReadWaiter := CreateConnectedPacketBatchReadWaiter(source)
	if isConnectedBatchReadWaiter {
		batchWriter, isBatchWriter := CreatePacketBatchWriter(destinationConn)
		if isBatchWriter {
			readWaitOptions := N.NewReadWaitOptions(source, destinationConn)
			readWaitOptions.BatchSize = DefaultPacketReadBatchSize
			needCopy := connectedBatchReadWaiter.InitializeReadWaiter(readWaitOptions)
			if !needCopy || common.LowMemory {
				handled, copeN, err = copyConnectedPacketBatchWaitWithPool(session, batchWriter, connectedBatchReadWaiter, notFirstTime)
				if handled {
					n += copeN
					return
				}
			}
		}
		connectedBatchWriter, isConnectedBatchWriter := CreateConnectedPacketBatchWriter(destinationConn)
		if isConnectedBatchWriter {
			readWaitOptions := N.NewReadWaitOptions(source, destinationConn)
			readWaitOptions.BatchSize = DefaultPacketReadBatchSize
			needCopy := connectedBatchReadWaiter.InitializeReadWaiter(readWaitOptions)
			if !needCopy || common.LowMemory {
				handled, copeN, err = copyConnectedPacketBatchToConnectedWaitWithPool(session, connectedBatchWriter, connectedBatchReadWaiter, notFirstTime)
				if handled {
					n += copeN
					return
				}
			}
		}
	}
	readWaiter, isReadWaiter := CreatePacketReadWaiter(source)
	if isReadWaiter {
		needCopy := readWaiter.InitializeReadWaiter(N.NewReadWaitOptions(source, destinationConn))
		if !needCopy || common.LowMemory {
			handled, copeN, err = copyPacketWaitWithPool(session, destinationConn, readWaiter, notFirstTime)
			if handled {
				n += copeN
				return
			}
		}
	}
	copeN, err = copyPacketWithPool(session, destinationConn, source, notFirstTime)
	n += copeN
	return
}

func CopyPacketWithPool(originSource N.PacketReader, destination N.PacketWriter, source N.PacketReader, readCounters []N.CountFunc, writeCounters []N.CountFunc, notFirstTime bool) (n int64, err error) {
	session := newPacketCopySession(destination, source, originSource, readCounters, writeCounters)
	return copyPacketWithPool(session, destination, source, notFirstTime)
}

func copyPacketWithPool(session *packetCopySession, destination N.PacketWriter, source N.PacketReader, notFirstTime bool) (n int64, err error) {
	options := N.NewReadWaitOptions(source, destination)
	var destinationAddress M.Socksaddr
	for {
		buffer := options.NewPacketBuffer()
		destinationAddress, err = source.ReadPacket(buffer)
		if err != nil {
			buffer.Release()
			if N.IsPacketTooBig(err) {
				continue
			}
			return
		}
		dataLen := buffer.Len()
		options.PostReturn(buffer)
		err = destination.WritePacket(buffer, destinationAddress)
		if err != nil {
			buffer.Leak()
			if N.IsPacketTooBig(err) {
				continue
			}
			if !notFirstTime {
				handshakeErr := N.ReportHandshakeFailure(session.originSource, err)
				if handshakeErr != nil {
					err = handshakeErr
				}
			}
			return
		}
		n += int64(dataLen)
		if err = session.Transfer(int64(dataLen)); err != nil {
			return
		}
		notFirstTime = true
	}
}

func WritePacketWithPool(originSource N.PacketReader, destination N.PacketWriter, packetBuffers []*N.PacketBuffer, readCounters []N.CountFunc, writeCounters []N.CountFunc) (n int64, err error) {
	return writePacketWithPool(originSource, destination, packetBuffers, readCounters, writeCounters, false)
}

func writePacketWithPool(originSource N.PacketReader, destination N.PacketWriter, packetBuffers []*N.PacketBuffer, readCounters []N.CountFunc, writeCounters []N.CountFunc, notFirstTime bool) (n int64, err error) {
	options := N.NewReadWaitOptions(nil, destination)
	for _, packetBuffer := range packetBuffers {
		buffer := options.Copy(packetBuffer.Buffer)
		dataLen := buffer.Len()
		err = destination.WritePacket(buffer, packetBuffer.Destination)
		N.PutPacketBuffer(packetBuffer)
		if err != nil {
			buffer.Leak()
			if N.IsPacketTooBig(err) {
				err = nil
				continue
			}
			if !notFirstTime {
				handshakeErr := N.ReportHandshakeFailure(originSource, err)
				if handshakeErr != nil {
					err = handshakeErr
				}
			}
			return
		}
		for _, counter := range readCounters {
			counter(int64(dataLen))
		}
		for _, counter := range writeCounters {
			counter(int64(dataLen))
		}
		n += int64(dataLen)
		notFirstTime = true
	}
	return
}

func CopyPacketConn(ctx context.Context, source N.PacketConn, destination N.PacketConn) error {
	var group task.Group
	group.Append("upload", func(ctx context.Context) error {
		return common.Error(CopyPacket(destination, source))
	})
	group.Append("download", func(ctx context.Context) error {
		return common.Error(CopyPacket(source, destination))
	})
	group.Cleanup(func() {
		common.Close(source, destination)
	})
	group.FastFail()
	return group.Run(ctx)
}

// WriteOwnedBuffer delivers a pooled buffer to destination, transferring ownership when the
// destination can take it.
//
// It reports whether the destination CONSUMED the buffer.
//
// # Why this exists
//
// A cached/sniffed first payload is held in a *buf.Buffer that already carries exactly the geometry
// a framing writer needs: front headroom for its header, rear headroom for its padding or trailer,
// and a bounded length. Writing it with the plain io.Writer path throws all of that away -- the
// writer receives a bare byte slice and, if it frames in place, must allocate a second buffer and
// copy the payload into it. That is one full payload copy on the first bytes of every connection
// that uses sniffing, which is also where the latency is most visible.
//
// # The decision is the destination's, not the protocol's
//
// The check is on the writer's OWN advertised geometry. There is deliberately no protocol name, no
// type switch on a proxy implementation and no configuration flag:
//
//	it must accept buffers          (N.ExtendedWriter)
//	the payload must fit its MTU    (N.WriterWithMTU)
//	the buffer must have its headroom (N.FrontHeadroom, N.RearHeadroom)
//
// Any writer meeting those can be handed the buffer whatever protocol it speaks; any writer that
// does not keeps the previous path, so this cannot change behaviour for a writer that never opted
// in.
//
// Nothing is resized or relocated to force a fit. Moving the payload to gain headroom would be the
// very copy the fast path exists to avoid, so an incompatible buffer falls back instead.
//
// # Ownership
//
// Ownership transfers when WriteBuffer is INVOKED. The caller must not release the buffer after that
// point, REGARDLESS OF THE WriteBuffer ERROR RESULT.
//
// Every N.ExtendedWriter releases the buffer itself, with a `defer`:
//
//	ExtendedWriterWrapper.WriteBuffer:  defer buffer.Release(); return common.Error(w.Write(...))
//	ChunkWriter.WriteBuffer:            defer buffer.Release() on the oversized branch
//
// so the release runs on both the nil and the non-nil return. The bool therefore reports only
// whether the buffer was handed to WriteBuffer at all.
//
// # Why the error return must NOT return false
//
// An earlier revision returned `err, false` when WriteBuffer failed, on the reasoning that a failed
// write had not consumed the buffer. That is wrong: it makes the caller attempt a SECOND release of
// a buffer the writer has already released. That is an ownership-contract violation on the caller's
// side.
//
// The current Buffer.Release implementation makes that redundant second Release a no-op: the first
// release clears the managed state, and Release returns early once the buffer is no longer managed,
// so no second Put occurs. The violation is therefore runtime-invisible today rather than an
// allocator-level double free -- but callers must NOT depend on that implementation detail. Correct
// ownership must not rely on Release being idempotent.
//
// The failure paths ABOVE this point (no ExtendedWriter, MTU, headroom) return false correctly:
// they never enter WriteBuffer, so they never transfer ownership.
func WriteOwnedBuffer(destination io.Writer, buffer *buf.Buffer) (error, bool) {
	writer := N.UnwrapWriter(destination)
	extendedWriter, isExtendedWriter := writer.(N.ExtendedWriter)
	if !isExtendedWriter {
		_, err := destination.Write(buffer.Bytes())
		return err, false
	}
	// A writer that advertises no MTU or headroom has nothing to violate, so the corresponding
	// check is vacuous -- the same reading CalculateMTU applies to a plain net.Conn.
	if withMTU, hasMTU := writer.(N.WriterWithMTU); hasMTU {
		if buffer.Len() > withMTU.WriterMTU() {
			_, err := destination.Write(buffer.Bytes())
			return err, false
		}
	}
	if withFrontHeadroom, hasFrontHeadroom := writer.(N.FrontHeadroom); hasFrontHeadroom {
		if buffer.Start() < withFrontHeadroom.FrontHeadroom() {
			_, err := destination.Write(buffer.Bytes())
			return err, false
		}
	}
	if withRearHeadroom, hasRearHeadroom := writer.(N.RearHeadroom); hasRearHeadroom {
		if buffer.FreeLen() < withRearHeadroom.RearHeadroom() {
			_, err := destination.Write(buffer.Bytes())
			return err, false
		}
	}
	// From here the buffer is the writer's, whatever WriteBuffer returns.
	return extendedWriter.WriteBuffer(buffer), true
}
