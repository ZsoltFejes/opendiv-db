package testnetwork

import (
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// newPipe returns both ends of a connection. Each can send size bytes before the other one reads them, like the connections of an
// operating system. With net.Pipe, two sides that say goodbye at the same moment wait for each other.
func newPipe(size int) (net.Conn, net.Conn) {
	there, back := newDirection(size), newDirection(size)
	return &pipeEnd{incoming: back, outgoing: there}, &pipeEnd{incoming: there, outgoing: back}
}

type pipeEnd struct {
	incoming, outgoing *direction
}

func (e *pipeEnd) Read(buffer []byte) (int, error)   { return e.incoming.read(buffer) }
func (e *pipeEnd) Write(content []byte) (int, error) { return e.outgoing.write(content) }
func (e *pipeEnd) LocalAddr() net.Addr               { return address("client") }
func (e *pipeEnd) RemoteAddr() net.Addr              { return address("server") }

// Close lets the other side read what was sent before.
func (e *pipeEnd) Close() error {
	e.incoming.change(func() { e.incoming.readerClosed = true })
	e.outgoing.change(func() { e.outgoing.writerClosed = true })
	return nil
}

func (e *pipeEnd) SetDeadline(deadline time.Time) error {
	if err := e.SetReadDeadline(deadline); err != nil {
		return err
	}
	return e.SetWriteDeadline(deadline)
}

func (e *pipeEnd) SetReadDeadline(deadline time.Time) (err error) {
	e.incoming.change(func() {
		if e.incoming.readerClosed {
			err = io.ErrClosedPipe
		}
		e.incoming.readDeadline = deadline
	})
	return err
}

func (e *pipeEnd) SetWriteDeadline(deadline time.Time) (err error) {
	e.outgoing.change(func() {
		if e.outgoing.writerClosed {
			err = io.ErrClosedPipe
		}
		e.outgoing.writeDeadline = deadline
	})
	return err
}

// direction has the bytes that are on their way from one side to the other.
type direction struct {
	size int

	mutex                       sync.Mutex
	content                     []byte
	readerClosed, writerClosed  bool
	readDeadline, writeDeadline time.Time
	changed                     chan struct{} // It is closed and replaced with each change.
}

func newDirection(size int) *direction {
	return &direction{size: size, changed: make(chan struct{})}
}

func (d *direction) change(change func()) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	change()
	d.announce()
}

func (d *direction) announce() {
	close(d.changed)
	d.changed = make(chan struct{})
}

// wait unlocks the mutex until something changes or the deadline is over.
func (d *direction) wait(deadline time.Time) {
	changed := d.changed
	d.mutex.Unlock()
	defer d.mutex.Lock()
	var over <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		over = timer.C
	}
	select {
	case <-changed:
	case <-over:
	}
}

func isOver(deadline time.Time) bool {
	return !deadline.IsZero() && !time.Now().Before(deadline)
}

func (d *direction) read(buffer []byte) (int, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for {
		switch {
		case d.readerClosed:
			return 0, io.ErrClosedPipe
		case isOver(d.readDeadline):
			return 0, os.ErrDeadlineExceeded
		case len(d.content) > 0 || len(buffer) == 0:
			count := copy(buffer, d.content)
			d.content = d.content[count:]
			d.announce()
			return count, nil
		case d.writerClosed:
			return 0, io.EOF
		}
		d.wait(d.readDeadline)
	}
}

func (d *direction) write(content []byte) (written int, err error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for {
		switch {
		case d.writerClosed || d.readerClosed:
			return written, io.ErrClosedPipe
		case isOver(d.writeDeadline):
			return written, os.ErrDeadlineExceeded
		}
		if count := min(len(content)-written, d.size-len(d.content)); count > 0 {
			d.content = append(d.content, content[written:written+count]...)
			written += count
			d.announce()
		}
		if written == len(content) {
			return written, nil
		}
		d.wait(d.writeDeadline)
	}
}
