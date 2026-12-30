package opendivdb

import "sync"

// lifetime is the time until a database is closed. It lets Close wait for the calls that are running.
type lifetime struct {
	// closing is held for a moment by whoever begins a call, and by close, so that no call begins unnoticed.
	closing sync.RWMutex
	running sync.WaitGroup
	// ended is closed when no more calls can begin.
	ended chan struct{}
}

func newLifetime() *lifetime {
	return &lifetime{ended: make(chan struct{})}
}

// begin returns ErrClosed, or a function that must be called when the call ends.
func (l *lifetime) begin() (end func(), err error) {
	l.closing.RLock()
	defer l.closing.RUnlock()
	if err := l.check(); err != nil {
		return nil, err
	}
	l.running.Add(1)
	return l.running.Done, nil
}

// check returns ErrClosed if no more calls can begin.
func (l *lifetime) check() error {
	select {
	case <-l.ended:
		return ErrClosed
	default:
		return nil
	}
}

// close lets no more calls begin and reports whether it is the first one to do so.
func (l *lifetime) close() (isFirst bool) {
	l.closing.Lock()
	defer l.closing.Unlock()
	if l.check() != nil {
		return false
	}
	close(l.ended)
	return true
}

// wait returns when all calls have ended. It is called after close.
func (l *lifetime) wait() { l.running.Wait() }
