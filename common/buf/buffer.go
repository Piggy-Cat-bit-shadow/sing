package buf

import (
	"crypto/rand"
	"io"
	"net"
	"sync/atomic"
	"unicode/utf8"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/debug"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
)

type Buffer struct {
	data     []byte
	start    int
	end      int
	capacity int
	refs     atomic.Int32
	// managed is a tri-state storage marker: bufferUnmanaged, bufferManaged
	// (pooled) or bufferObservedUnmanaged (a make() fallback observed for
	// lifetime accounting). It is written only when the buffer is created.
	managed  uint8
	observer *BufferObserver
}

const (
	bufferUnmanaged uint8 = iota
	bufferManaged
	bufferObservedUnmanaged
)

// BufferObserver observes buffers created with NewSizeWithObserver.
//
// The observer is opt-in: nil everywhere else. OnAcquire is called once with the requested
// size (the size passed to NewSize) and the real Go cap(data) of the backing slice.
// OnRelease is called once at the final successful Release, after the refs claim has
// succeeded and before the backing slice is cleared: requested is len(data) (the original
// requested size) and backing is cap(data). Duplicate or losing Releases never call it.
//
// The callbacks run on the copy goroutine at each acquired/released buffer boundary. They
// must be cheap scalar updates and must not block, retain the Buffer or call back into it.
type BufferObserver struct {
	OnAcquire func(requested, backing int)
	OnRelease func(requested, backing int)
}

func New() *Buffer {
	return &Buffer{
		data:     Get(BufferSize),
		capacity: BufferSize,
		managed:  bufferManaged,
	}
}

func NewPacket() *Buffer {
	return &Buffer{
		data:     Get(UDPBufferSize),
		capacity: UDPBufferSize,
		managed:  bufferManaged,
	}
}

func NewSize(size int) *Buffer {
	if size == 0 {
		return &Buffer{}
	}
	data := Get(size)
	if data == nil {
		return &Buffer{
			data:     make([]byte, size),
			capacity: size,
		}
	}
	return &Buffer{
		data:     data,
		capacity: size,
		managed:  bufferManaged,
	}
}

// NewSizeWithObserver is NewSize with an optional lifetime observer. With a nil observer it
// is exactly NewSize. A non-nil observer is attached to the buffer and notified once here and
// once at the buffer's final Release; a make() fallback (size outside the pooled range) is
// still observed and does not call the allocator on release.
func NewSizeWithObserver(size int, observer *BufferObserver) *Buffer {
	buffer := NewSize(size)
	if observer == nil || len(buffer.data) == 0 {
		return buffer
	}
	if buffer.managed == bufferUnmanaged {
		buffer.managed = bufferObservedUnmanaged
	}
	buffer.observer = observer
	if observer.OnAcquire != nil {
		observer.OnAcquire(size, cap(buffer.data))
	}
	return buffer
}

func As(data []byte) *Buffer {
	return &Buffer{
		data:     data,
		end:      len(data),
		capacity: len(data),
	}
}

func With(data []byte) *Buffer {
	return &Buffer{
		data:     data,
		capacity: len(data),
	}
}

func (b *Buffer) Byte(index int) byte {
	return b.data[b.start+index]
}

func (b *Buffer) SetByte(index int, value byte) {
	b.data[b.start+index] = value
}

func (b *Buffer) Extend(n int) []byte {
	end := b.end + n
	if end > b.capacity {
		panic(F.ToString("buffer overflow: capacity ", b.capacity, ",end ", b.end, ", need ", n))
	}
	ext := b.data[b.end:end]
	b.end = end
	return ext
}

func (b *Buffer) Advance(from int) {
	b.start += from
	if b.end < b.start {
		b.end = b.start
	}
}

func (b *Buffer) Truncate(to int) {
	b.end = b.start + to
}

func (b *Buffer) Write(data []byte) (n int, err error) {
	if len(data) == 0 {
		return
	}
	if b.IsFull() {
		return 0, io.ErrShortBuffer
	}
	n = copy(b.data[b.end:b.capacity], data)
	b.end += n
	if n < len(data) {
		return n, io.ErrShortBuffer
	}
	return
}

func (b *Buffer) ExtendHeader(n int) []byte {
	if b.start < n {
		panic(F.ToString("buffer overflow: capacity ", b.capacity, ",start ", b.start, ", need ", n))
	}
	b.start -= n
	return b.data[b.start : b.start+n]
}

func (b *Buffer) WriteRandom(size int) []byte {
	buffer := b.Extend(size)
	common.Must1(io.ReadFull(rand.Reader, buffer))
	return buffer
}

func (b *Buffer) WriteByte(d byte) error {
	if b.IsFull() {
		return io.ErrShortBuffer
	}
	b.data[b.end] = d
	b.end++
	return nil
}

func (b *Buffer) ReadOnceFrom(r io.Reader) (int, error) {
	if b.IsFull() {
		return 0, io.ErrShortBuffer
	}
	n, err := r.Read(b.FreeBytes())
	b.end += n
	return n, err
}

func (b *Buffer) ReadPacketFrom(r net.PacketConn) (int64, net.Addr, error) {
	if b.IsFull() {
		return 0, nil, io.ErrShortBuffer
	}
	n, addr, err := r.ReadFrom(b.FreeBytes())
	b.end += n
	return int64(n), addr, err
}

func (b *Buffer) ReadAtLeastFrom(r io.Reader, min int) (int64, error) {
	if min <= 0 {
		n, err := b.ReadOnceFrom(r)
		return int64(n), err
	}
	if b.IsFull() {
		return 0, io.ErrShortBuffer
	}
	n, err := io.ReadAtLeast(r, b.FreeBytes(), min)
	b.end += n
	return int64(n), err
}

func (b *Buffer) ReadFullFrom(r io.Reader, size int) (n int, err error) {
	if b.end+size > b.capacity {
		return 0, io.ErrShortBuffer
	}
	n, err = io.ReadFull(r, b.data[b.end:b.end+size])
	b.end += n
	return
}

func (b *Buffer) ReadFrom(reader io.Reader) (n int64, err error) {
	for {
		if b.IsFull() {
			return n, io.ErrShortBuffer
		}
		var readN int
		readN, err = reader.Read(b.FreeBytes())
		b.end += readN
		n += int64(readN)
		if err != nil {
			if E.IsMulti(err, io.EOF) {
				err = nil
			}
			return
		}
	}
}

func (b *Buffer) WriteRune(s rune) (int, error) {
	var encoded [utf8.UTFMax]byte
	encodedLen := utf8.EncodeRune(encoded[:], s)
	if b.FreeLen() < encodedLen {
		return 0, io.ErrShortBuffer
	}
	copy(b.data[b.end:b.capacity], encoded[:encodedLen])
	b.end += encodedLen
	return encodedLen, nil
}

func (b *Buffer) WriteString(s string) (n int, err error) {
	if len(s) == 0 {
		return
	}
	if b.IsFull() {
		return 0, io.ErrShortBuffer
	}
	n = copy(b.data[b.end:b.capacity], s)
	b.end += n
	if n < len(s) {
		return n, io.ErrShortBuffer
	}
	return
}

func (b *Buffer) WriteZero() error {
	if b.IsFull() {
		return io.ErrShortBuffer
	}
	b.data[b.end] = 0
	b.end++
	return nil
}

func (b *Buffer) WriteZeroN(n int) error {
	if b.end+n > b.capacity {
		return io.ErrShortBuffer
	}
	clear(b.Extend(n))
	return nil
}

func (b *Buffer) ReadByte() (byte, error) {
	if b.IsEmpty() {
		return 0, io.EOF
	}

	nb := b.data[b.start]
	b.start++
	return nb, nil
}

func (b *Buffer) ReadBytes(n int) ([]byte, error) {
	if b.end-b.start < n {
		return nil, io.EOF
	}

	nb := b.data[b.start : b.start+n]
	b.start += n
	return nb, nil
}

func (b *Buffer) Read(data []byte) (n int, err error) {
	if b.IsEmpty() {
		return 0, io.EOF
	}
	n = copy(data, b.data[b.start:b.end])
	b.start += n
	return
}

func (b *Buffer) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(b.Bytes())
	return int64(n), err
}

func (b *Buffer) Resize(start, end int) {
	b.start = start
	b.end = b.start + end
}

func (b *Buffer) Reserve(n int) {
	if n > b.capacity {
		panic(F.ToString("buffer overflow: capacity ", b.capacity, ", need ", n))
	}
	b.capacity -= n
}

func (b *Buffer) OverCap(n int) {
	if b.capacity+n > len(b.data) {
		panic(F.ToString("buffer overflow: capacity ", len(b.data), ", need ", b.capacity+n))
	}
	b.capacity += n
}

func (b *Buffer) Reset() {
	b.start = 0
	b.end = 0
	b.capacity = len(b.data)
}

// Deprecated: use Reset instead.
func (b *Buffer) FullReset() {
	b.Reset()
}

func (b *Buffer) IncRef() {
	b.refs.Add(1)
}

func (b *Buffer) DecRef() {
	b.refs.Add(-1)
}

func (b *Buffer) Release() {
	if b == nil || b.managed == bufferUnmanaged {
		return
	}
	if b.refs.Load() > 0 {
		return
	}
	// refs 0 means this caller is the one that owns the final release. Claim
	// that role atomically: two cache users can legitimately drop the last
	// reference concurrently, and both must not Put the same backing array.
	// -1 is the terminal state for a released pooled buffer. managed is left
	// true so that the claim test remains readable without racing a reset.
	if !b.refs.CompareAndSwap(0, -1) {
		return
	}
	observer := b.observer
	requested, backing := 0, 0
	if observer != nil {
		requested = len(b.data)
		backing = cap(b.data)
	}
	pooled := b.managed == bufferManaged
	if pooled {
		common.Must(Put(b.data))
	}
	b.data = nil
	b.start = 0
	b.end = 0
	b.capacity = 0
	b.observer = nil
	if observer != nil && observer.OnRelease != nil {
		observer.OnRelease(requested, backing)
	}
}

func (b *Buffer) Leak() {
	if b != nil && b.managed == bufferObservedUnmanaged {
		// An observed make() fallback was never tracked by the old managed-buffer
		// leak check. Release it in both debug and non-debug builds so the observer's
		// lifecycle still closes; the allocator is not touched by this path.
		b.Release()
		return
	}
	if debug.Enabled {
		if b == nil || b.managed != bufferManaged {
			return
		}
		refs := b.refs.Load()
		if refs < 0 {
			return
		} else if refs == 0 {
			panic("leaking buffer")
		} else {
			panic(F.ToString("leaking buffer with ", refs, " references"))
		}
	} else {
		b.Release()
	}
}

func (b *Buffer) Start() int {
	return b.start
}

func (b *Buffer) Len() int {
	return b.end - b.start
}

func (b *Buffer) Cap() int {
	return b.capacity
}

func (b *Buffer) RawCap() int {
	return len(b.data)
}

func (b *Buffer) Bytes() []byte {
	return b.data[b.start:b.end]
}

func (b *Buffer) From(n int) []byte {
	return b.data[b.start+n : b.end]
}

func (b *Buffer) To(n int) []byte {
	return b.data[b.start : b.start+n]
}

func (b *Buffer) Range(start, end int) []byte {
	return b.data[b.start+start : b.start+end]
}

func (b *Buffer) Index(start int) []byte {
	return b.data[b.start+start : b.start+start]
}

func (b *Buffer) FreeLen() int {
	return b.capacity - b.end
}

func (b *Buffer) FreeBytes() []byte {
	return b.data[b.end:b.capacity]
}

func (b *Buffer) IsEmpty() bool {
	return b.end-b.start == 0
}

func (b *Buffer) IsFull() bool {
	return b.end == b.capacity
}

func (b *Buffer) ToOwned() *Buffer {
	n := NewSize(len(b.data))
	copy(n.data[b.start:b.end], b.data[b.start:b.end])
	n.start = b.start
	n.end = b.end
	n.capacity = b.capacity
	return n
}
