package pipe

import (
	"errors"
	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"
	"io"
	"os"
	"testing"
	"time"
)

func TestM02Bounded(t *testing.T) {
	a, b := Pipe()
	defer a.Close()
	defer b.Close()
	var acquired, released int
	w := b.(N.ReadWaiter)
	w.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1, FrontHeadroom: 4, RearHeadroom: 6, BufferObserver: &buf.BufferObserver{OnAcquire: func(int, int) { acquired++ }, OnRelease: func(int, int) { released++ }}})
	done := make(chan error, 1)
	go func() {
		_, err := a.Write(nil)
		if err == nil {
			_, err = a.Write([]byte("abcdef"))
		}
		if err == nil {
			err = N.CloseWrite(a)
		}
		done <- err
	}()
	for i := 0; i < 7; i++ {
		got, err := w.WaitReadBuffer()
		if err != nil {
			t.Fatal(err)
		}
		want := ""
		if i > 0 {
			want = "abcdef"[i-1 : i]
		}
		if string(got.Bytes()) != want || got.FreeLen() != 7-len(want) {
			t.Fatal(got.Bytes(), got.FreeLen())
		}
		got.Release()
	}
	if _, err := w.WaitReadBuffer(); err != io.EOF {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if acquired != 7 || released != 7 {
		t.Fatal(acquired, released)
	}
}
func TestM02Partial(t *testing.T) {
	for _, timeout := range []bool{true, false} {
		a, b := Pipe()
		defer a.Close()
		defer b.Close()
		w := b.(N.ReadWaiter)
		w.InitializeReadWaiter(N.ReadWaitOptions{MTU: 1})
		done := make(chan error, 1)
		go func() {
			n, err := a.Write([]byte("abc"))
			if n != 1 {
				t.Errorf("wrote %d", n)
			}
			done <- err
		}()
		got, err := w.WaitReadBuffer()
		if err != nil {
			t.Fatal(err)
		}
		got.Release()
		want := io.ErrClosedPipe
		if timeout {
			a.SetWriteDeadline(time.Now())
			want = os.ErrDeadlineExceeded
		} else {
			b.Close()
		}
		if err := <-done; !errors.Is(err, want) {
			t.Fatal(err)
		}
	}
}
