package pipe

import (
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
)

func TestRound21PipeReadWaiterStreamsWriteLargerThanBuffer(t *testing.T) {
	reader, writer := Pipe()
	defer reader.Close()
	defer writer.Close()
	readWaiter, ok := reader.(N.ReadWaiter)
	if !ok {
		t.Fatal("pipe does not implement N.ReadWaiter")
	}
	// MTU 1 makes ReadWaitOptions.NewBuffer allocate a one-byte buffer.
	readWaiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1})
	writeDone := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("abcdef"))
		writeDone <- err
	}()
	var received []byte
	for len(received) < len("abcdef") {
		type bufferResult struct {
			buffer *buf.Buffer
			err    error
		}
		resultChannel := make(chan bufferResult, 1)
		go func() {
			buffer, err := readWaiter.WaitReadBuffer()
			resultChannel <- bufferResult{buffer, err}
		}()
		select {
		case result := <-resultChannel:
			if result.err != nil {
				t.Fatalf("WaitReadBuffer returned %v after %q", result.err, received)
			}
			if result.buffer == nil || result.buffer.Len() == 0 {
				t.Fatalf("WaitReadBuffer returned an empty buffer after %q", received)
			}
			received = append(received, result.buffer.Bytes()...)
			result.buffer.Release()
		case <-time.After(2 * time.Second):
			t.Fatalf("WaitReadBuffer stalled after %q; writer could not make progress after a short buffer", received)
		}
	}
	if string(received) != "abcdef" {
		t.Fatalf("received %q, want %q", received, "abcdef")
	}
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("Write returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Write did not complete after all bytes were read")
	}
}

func TestRound21PipeConcurrentWritesDoNotInterleave(t *testing.T) {
	first, second := Pipe()
	defer first.Close()
	defer second.Close()
	// first writes to second; second reads.
	writeDone := make(chan error, 2)
	go func() {
		_, err := first.Write([]byte("AAAA"))
		writeDone <- err
	}()
	go func() {
		_, err := first.Write([]byte("BBBB"))
		writeDone <- err
	}()
	received := make([]byte, 0, 8)
	deadline := time.After(2 * time.Second)
	for len(received) < 8 {
		result := make(chan struct {
			data []byte
			err  error
		}, 1)
		go func() {
			chunk := make([]byte, 3)
			n, err := second.Read(chunk)
			result <- struct {
				data []byte
				err  error
			}{append([]byte(nil), chunk[:n]...), err}
		}()
		select {
		case outcome := <-result:
			if outcome.err != nil {
				t.Fatalf("Read returned %v after %q", outcome.err, received)
			}
			received = append(received, outcome.data...)
		case <-deadline:
			t.Fatal("concurrent pipe writes stalled")
		}
	}
	// The append in the goroutine above is synchronised by receiving its result.
	for range 2 {
		select {
		case err := <-writeDone:
			if err != nil {
				t.Fatalf("Write returned %v, want nil", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent pipe write did not finish")
		}
	}
	got := string(received)
	if got != "AAAABBBB" && got != "BBBBAAAA" {
		t.Fatalf("concurrent writes interleaved: %q", got)
	}
}

func TestRound21PipeDeadlinesAndClose(t *testing.T) {
	first, second := Pipe()
	if err := second.SetReadDeadline(time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read after expired deadline returned %v, want os.ErrDeadlineExceeded", err)
	}
	if err := second.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := first.Write([]byte("x"))
		done <- err
	}()
	buffer := make([]byte, 1)
	if _, err := second.Read(buffer); err != nil {
		t.Fatalf("Read returned %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Write returned %v", err)
	}
	_ = second.Close()
	if _, err := second.Read(buffer); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Read after Close returned %v, want io.ErrClosedPipe", err)
	}
	if err := first.SetDeadline(time.Now()); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("SetDeadline after remote Close returned %v, want io.ErrClosedPipe", err)
	}
	_ = first.Close()
}

func TestRound21DeadlineZeroValue(t *testing.T) {
	var deadline Deadline
	deadline.Set(time.Now().Add(time.Hour))
	defer deadline.Set(time.Time{})
	wait := deadline.Wait()
	if wait == nil {
		t.Fatal("zero-value Deadline.Wait returned nil after Set; a waiter would block forever")
	}
	select {
	case <-wait:
		t.Fatal("a deadline one hour in the future fired immediately")
	default:
	}
}

func TestRound21PipeWaitReadBufferReleasesReturnedBuffers(t *testing.T) {
	reader, writer := Pipe()
	defer reader.Close()
	defer writer.Close()
	readWaiter := reader.(N.ReadWaiter)
	readWaiter.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1})
	done := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("xyz"))
		done <- err
	}()
	for range 3 {
		buffer, err := readWaiter.WaitReadBuffer()
		if err != nil {
			t.Fatalf("WaitReadBuffer returned %v", err)
		}
		if buffer.Len() != 1 {
			t.Fatalf("WaitReadBuffer Len = %d, want 1", buffer.Len())
		}
		buffer.Release()
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Write returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Write stalled")
	}
}
