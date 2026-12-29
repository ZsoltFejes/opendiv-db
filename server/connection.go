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
	// report is called for each stranger who left or had to leave, with the kind for the log.
	report func(kind kind, address string)
	// watching waits for what the connections have started.
	watching *sync.WaitGroup
}

func (l guardedListener) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	guarded := &guardedConnection{
		Conn:     connection,
		accepted: time.Now(),
		limit:    time.NewTimer(longestGreeting),
		places:   l.places,
		report:   l.report,
	}
	guarded.ctx, guarded.end = context.WithCancel(l.ctx)
	l.watching.Go(guarded.watch)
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

	accepted time.Time
	// limit says when to look whether the time of the connection is over.
	limit     *time.Timer
	places    chan struct{}
	firstRead sync.Once
	report    func(kind kind, address string)

	mutex    sync.Mutex
	hasPlace bool
	// received says that the client has sent anything.
	received bool
	// refused says that a wrong password is in the log already.
	refused bool
	trusted bool
	// idle says that no request is in progress, since idleSince.
	idle      bool
	idleSince time.Time
}

// watch closes the connection when its time is over or its context ends.
func (c *guardedConnection) watch() {
	defer c.Conn.Close()
	for {
		select {
		case <-c.limit.C:
			c.endIfOver()
		case <-c.ctx.Done():
			return
		}
	}
}

// endIfOver ends the connection if its time is over. It decides that again after the timer, because something can have
// happened in the same moment.
func (c *guardedConnection) endIfOver() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if !c.trusted || c.idle && time.Since(c.idleSince) >= longestIdle {
		c.leave()
	}
}

// leave needs the mutex. It ends the connection, whoever wants that first.
func (c *guardedConnection) leave() {
	if c.ctx.Err() == nil { // Otherwise the connection has ended already, or the server stops.
		c.reportStranger()
	}
	c.end()
}

// reportStranger needs the mutex.
func (c *guardedConnection) reportStranger() {
	switch {
	case c.trusted || c.refused:
	case time.Since(c.accepted) >= longestGreeting:
		c.report(slowStranger, c.RemoteAddr().String())
	case c.received: // Somebody who only connects can be a check whether the server is there.
		c.report(earlyStranger, c.RemoteAddr().String())
	}
}

func (c *guardedConnection) Read(buffer []byte) (int, error) {
	c.firstRead.Do(c.takePlace)
	count, err := c.Conn.Read(buffer)
	if count > 0 {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		c.received = true
	}
	return count, err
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

// refuse notes that a request had the wrong password. The limits stay as they are.
func (c *guardedConnection) refuse() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.refused = true
}

func (c *guardedConnection) setIdle(idle bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.idle, c.idleSince = idle, time.Now()
	c.limitIdling()
}

// limitIdling needs the mutex. A stranger does not get more time with a request.
func (c *guardedConnection) limitIdling() {
	if c.trusted && c.idle {
		c.limit.Reset(longestIdle)
	}
}

// Close is called by net/http when it has finished with the connection. Only then is there a place for somebody else, because
// the requests of the connection need memory until then.
func (c *guardedConnection) Close() error {
	c.mutex.Lock()
	c.leave()
	c.leavePlace()
	c.mutex.Unlock()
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
