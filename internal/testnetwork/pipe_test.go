package testnetwork

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

func TestPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		one, other := newPipe(10)
		if count, err := one.Write([]byte("0123456789")); count != 10 || err != nil {
			t.Errorf("writing as much as there is room for returned %d, %v", count, err)
		}
		started := time.Now()
		if err := one.SetWriteDeadline(started.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if count, err := one.Write([]byte("x")); count != 0 || !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(started) != time.Second {
			t.Errorf("writing more returned %d, %v after %v", count, err, time.Since(started))
		}
		if err := one.SetWriteDeadline(time.Time{}); err != nil {
			t.Fatal(err)
		}
		content := bytes.Repeat([]byte("abc"), 1000)
		go func() {
			if count, err := one.Write(content); count != len(content) || err != nil {
				t.Errorf("a long text returned %d, %v", count, err)
			}
			one.Close()
		}()
		if received, err := io.ReadAll(other); err != nil || string(received) != "0123456789"+string(content) {
			t.Errorf("received %d bytes, %v", len(received), err)
		}
		if _, err := other.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("writing to a side that is gone returned %v", err)
		}
		if _, err := one.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("reading after Close returned %v", err)
		}
		if err := one.SetDeadline(time.Time{}); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("SetDeadline after Close returned %v", err)
		}
	})
}

func TestPipeWakesReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for want, wake := range map[error]func(one, other io.Closer, setDeadline func(time.Time) error){
			io.EOF:                 func(_, other io.Closer, _ func(time.Time) error) { other.Close() },
			io.ErrClosedPipe:       func(one, _ io.Closer, _ func(time.Time) error) { one.Close() },
			os.ErrDeadlineExceeded: func(_, _ io.Closer, setDeadline func(time.Time) error) { _ = setDeadline(time.Now()) },
		} {
			one, other := newPipe(10)
			ended := make(chan error)
			go func() {
				_, err := one.Read(make([]byte, 1))
				ended <- err
			}()
			synctest.Wait()
			wake(one, other, one.SetReadDeadline)
			if err := <-ended; !errors.Is(err, want) {
				t.Errorf("reading ended with %v, want %v", err, want)
			}
		}
	})
}
