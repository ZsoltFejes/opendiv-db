package server

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"sync"
	"time"
)

// guardedListener accepts connections that are guarded against strangers.
type guardedListener struct {
	net.Listener
	// ctx ends all connections. http.Server would close one after the other and say goodbye to each client before, which takes
	// 5 seconds for each one that does not read.
	ctx context.Context
	// places has a value for each stranger that the server listens to.
	places chan struct{}
	// expired is called with the address of each stranger who did not send the password in time.
	expired func(address string)
}

func (l guardedListener) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	guarded := &guardedConnection{Conn: connection, places: l.places}
	guarded.ctx, guarded.end = context.WithCancel(l.ctx)
	context.AfterFunc(guarded.ctx, func() { connection.Close() })
	guarded.limit = time.AfterFunc(longestGreeting, func() {
		if !guarded.isTrusted() {
			l.expired(connection.RemoteAddr().String())
		}
		guarded.end()
	})
	return guarded, nil
}

// guardedConnection belongs to a stranger until trust is called. net/http answers some requests itself, without asking for the
// password, so only the connection can limit what strangers do: it closes itself after longestGreeting, whatever has
// happened on it, and only a few strangers are listened to at the same time. The others wait, which needs little memory.
//
// It also closes itself when a client with the password sends no request for longestIdle.
type guardedConnection struct {
	net.Conn
	// ctx ends with the connection, and end closes it.
	ctx context.Context
	end context.CancelFunc
	// limit calls end.
	limit     *time.Timer
	places    chan struct{}
	firstRead sync.Once

	mutex    sync.Mutex
	hasPlace bool
	trusted  bool
	// idle says that no request is in progress.
	idle bool
}

func (c *guardedConnection) Read(buffer []byte) (int, error) {
	c.firstRead.Do(c.takePlace)
	return c.Conn.Read(buffer)
}

// takePlace waits until there is a place, or until the connection is closed.
func (c *guardedConnection) takePlace() {
	select {
	case c.places <- struct{}{}:
		c.mutex.Lock()
		defer c.mutex.Unlock()
		c.hasPlace = true
		if c.ctx.Err() != nil {
			c.leavePlace() // Close may have come too early to see the place.
		}
	case <-c.ctx.Done():
	}
}

// leavePlace needs the mutex.
func (c *guardedConnection) leavePlace() {
	if c.hasPlace {
		c.hasPlace = false
		<-c.places
	}
}

// trust takes back the limits for strangers, because the client has the password.
func (c *guardedConnection) trust() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if !c.trusted {
		c.trusted = true
		c.leavePlace()
		c.limitIdling()
	}
}

func (c *guardedConnection) isTrusted() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.trusted
}

func (c *guardedConnection) setIdle(idle bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.idle = idle
	if c.trusted { // A stranger does not get more time with a request.
		c.limitIdling()
	}
}

// limitIdling needs the mutex.
func (c *guardedConnection) limitIdling() {
	if c.idle && c.ctx.Err() == nil {
		c.limit.Reset(longestIdle)
	} else {
		c.limit.Stop()
	}
}

func (c *guardedConnection) Close() error {
	c.end()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.limit.Stop()
	c.leavePlace()
	return c.Conn.Close()
}

// guardedBelow returns the connection that carries an encrypted one.
func guardedBelow(encrypted net.Conn) *guardedConnection {
	return encrypted.(*tls.Conn).NetConn().(*guardedConnection)
}

type connectionKey struct{}

// withConnection adds the connection to the context of its requests.
func withConnection(ctx context.Context, encrypted net.Conn) context.Context {
	return context.WithValue(ctx, connectionKey{}, guardedBelow(encrypted))
}

func connectionOf(request *http.Request) *guardedConnection {
	return request.Context().Value(connectionKey{}).(*guardedConnection)
}
