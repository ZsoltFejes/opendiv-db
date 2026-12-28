package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http/httptrace"
	"time"
)

const (
	// longestDialing and longestHandshake limit each step of connecting. When many clients connect at once, the server lets them
	// wait for up to 10 seconds.
	longestDialing   = 30 * time.Second
	longestHandshake = 30 * time.Second
	// longestWait limits how long a request waits for a connection. After a failed attempt, the transport tries again for the next
	// request that waits, so without this limit, many requests would give up one after the other.
	longestWait = longestDialing + longestHandshake
	// longestIdle is shorter than the 2 minutes after which the server closes a connection without requests. A request that is
	// on its way at that moment would fail.
	longestIdle = 90 * time.Second
	// connectionsAtOnce does not count those that have as many requests as the server allows, so there are more of them if they
	// are needed. Without it, each request that finds no connection opens one, and many at once would use up all that the
	// server accepts.
	connectionsAtOnce = 1
	// After pingAfter without a word from the server, HTTP/2 asks whether it is still there. It has pingAnswerTime to answer.
	pingAfter      = 30 * time.Second
	pingAnswerTime = 15 * time.Second
)

type dialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// needHTTP2 refuses HTTP/1.1. It has no pings, so a request could wait for ever for a server that is gone.
func needHTTP2(state tls.ConnectionState) error {
	if state.NegotiatedProtocol != "h2" {
		return errors.New("the server does not offer HTTP/2")
	}
	return nil
}

// dialWith returns dial with the difference that Close ends it and closes its connections.
func (d *Database) dialWith(dial dialFunc) dialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(d.opened, cancel)()
		connection, err := dial(ctx, network, address)
		if err != nil {
			d.lastFailure.Store(&err)
			return nil, err
		}
		return &ownedConnection{
			Conn:   connection,
			forget: context.AfterFunc(d.opened, func() { connection.Close() }),
		}, nil
	}
}

// ownedConnection is closed by Database.Close, whatever happens on it.
type ownedConnection struct {
	net.Conn
	// forget lets the Database forget the connection.
	forget func() bool
}

func (c *ownedConnection) Close() error {
	c.forget()
	return c.Conn.Close()
}

// errUnreachable reports that a request got no connection in time.
var errUnreachable = errors.New("the server cannot be reached")

// forRequest returns the context for a request, which also ends with Close, and when the request has waited for a connection for
// longestWait. The cause is errUnreachable then. Time does not count while the request has a connection. release must be called
// at the end of the request.
func (d *Database) forRequest(ctx context.Context) (running context.Context, release func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	limit := time.AfterFunc(longestWait, func() { cancel(d.unreachable()) })
	waiting := true
	forget := context.AfterFunc(d.opened, func() { cancel(ErrClosed) })
	running = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		// The transport calls GetConn again if a connection turns out to have no room for the request.
		GetConn: func(string) {
			if !waiting {
				waiting = true
				limit.Reset(longestWait)
			}
		},
		GotConn: func(httptrace.GotConnInfo) {
			waiting = false
			limit.Stop()
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err == nil {
				d.lastFailure.Store(nil)
			} else {
				d.lastFailure.Store(&err)
			}
		},
	})
	return running, func() {
		limit.Stop()
		forget()
		cancel(nil)
	}
}

func (d *Database) unreachable() error {
	if failure := d.lastFailure.Load(); failure != nil {
		// Only the text, because the failure can be a context.DeadlineExceeded, and no context of the caller has ended.
		return fmt.Errorf("%w: no connection within %v, and the last attempt failed: %v", errUnreachable, longestWait, *failure)
	}
	return fmt.Errorf("%w: no connection within %v", errUnreachable, longestWait)
}
