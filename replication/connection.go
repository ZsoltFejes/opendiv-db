package replication

import (
	"context"
	"net"
	"sync/atomic"
	"time"
)

// largestStep is how much is written at once at most, so that progress on a slow connection is seen in time.
const largestStep = 4 << 10

// watchedConnection closes itself when nothing moves for a while. A transfer that is only slow goes on for as long as it takes.
//
// It also closes itself when its context ends. Closing the encrypted connection on top of it would first say goodbye to the
// other side, which can take seconds if that side does not listen.
type watchedConnection struct {
	net.Conn
	limit         time.Duration
	timer         *time.Timer
	forgetContext func() bool
	// received says that the other side has sent anything.
	received atomic.Bool
}

func watch(ctx context.Context, connection net.Conn, limit time.Duration) net.Conn {
	closeConnection := func() { connection.Close() }
	return &watchedConnection{
		Conn:          connection,
		limit:         limit,
		timer:         time.AfterFunc(limit, closeConnection),
		forgetContext: context.AfterFunc(ctx, closeConnection),
	}
}

func (c *watchedConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	if count > 0 {
		c.received.Store(true)
		c.timer.Reset(c.limit)
	}
	return count, err
}

func (c *watchedConnection) Write(content []byte) (int, error) {
	written := 0
	for {
		step := content[written:min(len(content), written+largestStep)]
		count, err := c.Conn.Write(step)
		written += count
		if err != nil || written == len(content) {
			return written, err
		}
		c.timer.Reset(c.limit)
	}
}

func (c *watchedConnection) Close() error {
	c.timer.Stop()
	c.forgetContext()
	return c.Conn.Close()
}

// watchedListener watches the connections that it accepts.
type watchedListener struct {
	net.Listener
	ctx   context.Context // of the connections
	limit time.Duration
}

func (l watchedListener) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return watch(l.ctx, connection, l.limit), nil
}
