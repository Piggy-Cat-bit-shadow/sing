package bufio

import (
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
)

// handshakeRestartReader switches NeedHandshakeForRead from true to false after a
// fixed number of probes. One probe is made by NewHandshakeState; every later probe
// is made by CopySession.Transfer's handshake.Check. That lets a test put a
// handshake restart at an exact read boundary without depending on timing.
type handshakeRestartReader struct {
	remaining   int
	delivered   int64
	probes      int
	allowProbes int
	sizes       []int
}

func (r *handshakeRestartReader) Read(p []byte) (int, error) {
	r.sizes = append(r.sizes, len(p))
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.remaining)
	for index := 0; index < n; index++ {
		p[index] = 'h'
	}
	r.remaining -= n
	r.delivered += int64(n)
	return n, nil
}

func (r *handshakeRestartReader) NeedHandshakeForRead() bool {
	r.probes++
	return r.probes <= r.allowProbes
}

// TestGrantedGrowthSurvivesHandshakeRestart pins the billing unit of the growth
// seam to the whole copy session: once a direction holds a grant, the very first
// read after a handshake restart must still use the enlarged buffer. The old code
// rebuilt ReadWaitOptions with IncreaseBuffer=false and restarted its local n at
// zero, so the post-restart read fell back to the small buffer (and a default-size
// threshold would have delayed growth by another 512KB).
func TestGrantedGrowthSurvivesHandshakeRestart(t *testing.T) {
	threshold := int64(10 * buf.BufferSize)
	total := 2 << 20
	permit := &permitRecorder{}
	// NewHandshakeState probes once; the ten reads below probe once each. The 11th
	// transfer (the first read with the grown buffer) ends the handshake.
	reader := &handshakeRestartReader{remaining: total, allowProbes: 11}
	writer := &permitWriter{limit: -1}
	copied, err := CopyWithIncreateBufferPermit(writer, reader, threshold, DefaultBatchSize, permit.seam)
	if err != nil {
		t.Fatal(err)
	}
	if copied != int64(total) {
		t.Fatalf("copied %d bytes, want %d", copied, total)
	}
	if got := writer.written; got != total {
		t.Fatalf("writer received %d bytes, want %d", got, total)
	}
	asked, released := permit.counts()
	if asked != 1 || released != 1 {
		t.Fatalf("grant must be asked once and released once across the restart: asked=%d released=%d", asked, released)
	}
	if len(reader.sizes) < 13 {
		t.Fatalf("too few reads to observe the restart: sizes=%v", reader.sizes)
	}
	if reader.sizes[0] != buf.BufferSize {
		t.Fatalf("first read must use the small buffer, got %d", reader.sizes[0])
	}
	if reader.sizes[10] <= buf.BufferSize {
		t.Fatalf("read after the grant must be enlarged, got %d (base %d)", reader.sizes[10], buf.BufferSize)
	}
	if reader.sizes[11] <= buf.BufferSize {
		t.Fatalf("first read after the handshake restart must stay enlarged, got %d (base %d); sizes=%v",
			reader.sizes[11], buf.BufferSize, reader.sizes)
	}
	for index, size := range reader.sizes[10:] {
		if size <= buf.BufferSize {
			t.Fatalf("read %d after the grant fell back to the small buffer: size=%d sizes=%v", index+10, size, reader.sizes)
		}
	}
}

// TestRefusalRetryAtUsesWholeSessionBytes pins the other half of the same unit:
// after a refusal schedules RetryAt from the cumulative n, a handshake restart must
// NOT restart that distance at zero. The second ask has to happen after the scheduled
// 1MiB of further delivered bytes, not after 1MiB measured from the restart.
func TestRefusalRetryAtUsesWholeSessionBytes(t *testing.T) {
	threshold := int64(2 * buf.BufferSize)
	// NewHandshakeState + the first two transfers allow the handshake to stay open;
	// the third transfer ends it, one read after the refusal.
	reader := &handshakeRestartReader{remaining: 1_180_000, allowProbes: 3}
	permit := &permitRecorder{grants: []bool{false, true}}
	writer := &permitWriter{limit: -1}
	copied, err := CopyWithIncreateBufferPermit(writer, reader, threshold, DefaultBatchSize, permit.seam)
	if err != nil {
		t.Fatal(err)
	}
	if copied != 1_180_000 {
		t.Fatalf("copied %d bytes, want %d", copied, 1_180_000)
	}
	asked, released := permit.counts()
	if asked != 2 {
		t.Fatalf("the refused direction must be re-asked at RetryAt after the restart, got %d asks: sizes=%v", asked, reader.sizes)
	}
	if released != 1 {
		t.Fatalf("the eventual grant must be released exactly once, got %d", released)
	}
	grown := grownPermitReads(reader.sizes)
	if grown == 0 {
		t.Fatal("the direction granted on the RetryAt milestone must switch to the enlarged buffer")
	}
}

// TestGrowthWithoutPermitSurvivesHandshakeRestart keeps the nil-seam behavior
// consistent with the same whole-session decision: old code reset the local
// options after a restart and needed another full threshold of reads.
func TestGrowthWithoutPermitSurvivesHandshakeRestart(t *testing.T) {
	threshold := int64(10 * buf.BufferSize)
	reader := &handshakeRestartReader{remaining: 2 << 20, allowProbes: 11}
	writer := &permitWriter{limit: -1}
	copied, err := CopyWithIncreateBuffer(writer, reader, threshold, DefaultBatchSize)
	if err != nil {
		t.Fatal(err)
	}
	if copied != 2<<20 {
		t.Fatalf("copied %d bytes, want %d", copied, 2<<20)
	}
	if len(reader.sizes) < 13 {
		t.Fatalf("too few reads to observe the restart: sizes=%v", reader.sizes)
	}
	if reader.sizes[11] <= buf.BufferSize {
		t.Fatalf("without a permit, the first read after the restart must stay enlarged, got %d; sizes=%v",
			reader.sizes[11], reader.sizes)
	}
}

// TestNilReleaseGrantIsRememberedAcrossHandshakeRestart pins the documented "nil
// release is valid" exemption. The old code remembered a grant only by storing the
// release callback (increaseBufferRelease != nil); an exempt caller returning
// (nil, true) was asked again at the next growth boundary, and again after a
// handshake restart. The grant decision itself must be remembered.
func TestNilReleaseGrantIsRememberedAcrossHandshakeRestart(t *testing.T) {
	threshold := int64(10 * buf.BufferSize)
	reader := &handshakeRestartReader{remaining: 2 << 20, allowProbes: 11}
	writer := &permitWriter{limit: -1}
	asked := 0
	copied, err := CopyWithIncreateBufferPermit(writer, reader, threshold, DefaultBatchSize,
		func() (func(), bool) {
			asked++
			return nil, true
		})
	if err != nil {
		t.Fatal(err)
	}
	if copied != 2<<20 {
		t.Fatalf("copied %d bytes, want %d", copied, 2<<20)
	}
	if asked != 1 {
		t.Fatalf("a granted nil-release exemption must not be re-asked across the restart, got %d asks", asked)
	}
	if len(reader.sizes) < 13 || reader.sizes[11] <= buf.BufferSize {
		t.Fatalf("the exempt grant must keep the enlarged buffer after the restart: sizes=%v", reader.sizes)
	}
}

// TestGrantedReleaseAfterRestartOnWriteError checks that the release still runs
// exactly once when the enlarged post-restart buffer is followed by a write error.
func TestGrantedReleaseAfterRestartOnWriteError(t *testing.T) {
	threshold := int64(10 * buf.BufferSize)
	permit := &permitRecorder{}
	reader := &handshakeRestartReader{remaining: 4 << 20, allowProbes: 11}
	// Read 10 (grown) delivers 65535 bytes after the ten small reads; fail the next
	// grown write after the handshake has restarted.
	writer := &permitWriter{limit: 10*buf.BufferSize + 65535 + 100000, onLimit: errors.New("write failed")}
	if _, err := CopyWithIncreateBufferPermit(writer, reader, threshold, DefaultBatchSize, permit.seam); err == nil {
		t.Fatal("the copy must report the write error")
	} else if err.Error() != "write failed" {
		t.Fatalf("unexpected write error: %v", err)
	}
	asked, released := permit.counts()
	if asked != 1 || released != 1 {
		t.Fatalf("write error after restart must release the grant exactly once: asked=%d released=%d", asked, released)
	}
	if len(reader.sizes) < 12 || reader.sizes[11] <= buf.BufferSize {
		t.Fatalf("the post-restart read before the failing write must be enlarged: sizes=%v", reader.sizes)
	}
}

type restartReadWaiter struct {
	reader  *handshakeRestartReader
	options N.ReadWaitOptions
}

func (w *restartReadWaiter) Read(p []byte) (int, error) { return w.reader.Read(p) }

func (w *restartReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) bool {
	w.options = options
	return false
}

func (w *restartReadWaiter) WaitReadBuffer() (*buf.Buffer, error) {
	buffer := w.options.NewBuffer()
	n, err := w.reader.Read(buffer.FreeBytes())
	if n > 0 {
		buffer.Truncate(n)
		return buffer, nil
	}
	buffer.Release()
	return nil, err
}

func (w *restartReadWaiter) NeedHandshakeForRead() bool { return w.reader.NeedHandshakeForRead() }

// TestGrantedGrowthSurvivesHandshakeRestartOnReadWaiterPath is the same whole-session
// invariant for the syscall read-waiter copy loop instead of the pooled fallback.
func TestGrantedGrowthSurvivesHandshakeRestartOnReadWaiterPath(t *testing.T) {
	threshold := int64(10 * buf.BufferSize)
	reader := &handshakeRestartReader{remaining: 2 << 20, allowProbes: 11}
	source := &restartReadWaiter{reader: reader}
	permit := &permitRecorder{}
	writer := &permitWriter{limit: -1}
	copied, err := CopyWithIncreateBufferPermit(writer, source, threshold, DefaultBatchSize, permit.seam)
	if err != nil {
		t.Fatal(err)
	}
	if copied != 2<<20 {
		t.Fatalf("copied %d bytes, want %d", copied, 2<<20)
	}
	asked, released := permit.counts()
	if asked != 1 || released != 1 {
		t.Fatalf("read-waiter path across restart: asked=%d released=%d, want 1/1", asked, released)
	}
	if len(reader.sizes) < 13 || reader.sizes[11] <= buf.BufferSize {
		t.Fatalf("read-waiter path must keep the enlarged buffer after restart: sizes=%v", reader.sizes)
	}
}
