// Package testnetwork connects a server and its clients in memory, so that their tests can run in a synctest bubble, where
// waiting takes no time. Only tests use it.
package testnetwork

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"
)

// Network has one server at a time. The zero value is ready to use.
type Network struct {
	// SendBuffer is how many bytes each side can send before the other one reads them. With zero, it has to wait. It must not
	// be changed after the first use.
	SendBuffer int

	mutex    sync.Mutex
	listener *listener
	// change replaces the client's end of each new connection. It can be nil.
	change func(connection net.Conn) net.Conn
	dialed int
	latest net.Conn // the client's end of the latest connection
}

// listener accepts what Dial connects.
type listener struct {
	connections chan net.Conn
	closed      chan struct{}
	closeOnce   sync.Once
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case connection := <-l.connections:
		return connection, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *listener) Addr() net.Addr { return address("server") }

type address string

func (a address) Network() string { return "memory" }
func (a address) String() string  { return string(a) }

// acceptedConnection is the server's end of a connection. It knows which client is at the other end.
type acceptedConnection struct {
	net.Conn
	client address
}

func (c acceptedConnection) RemoteAddr() net.Addr { return c.client }

// Listen returns the listener that Dial connects to from now on.
func (n *Network) Listen() net.Listener {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.listener = &listener{connections: make(chan net.Conn), closed: make(chan struct{})}
	return n.listener
}

// Dial connects to the server, whatever the address is. For the server, the first connection comes from the address
// "client 1", the next one from "client 2", and so on.
func (n *Network) Dial(ctx context.Context, _, _ string) (net.Conn, error) {
	n.mutex.Lock()
	listener, change := n.listener, n.change
	n.dialed++
	client := address(fmt.Sprintf("client %d", n.dialed))
	n.mutex.Unlock()
	if listener == nil {
		return nil, syscall.ECONNREFUSED
	}
	clientEnd, serverEnd := net.Pipe()
	if n.SendBuffer > 0 {
		clientEnd, serverEnd = newPipe(n.SendBuffer)
	}
	n.mutex.Lock()
	n.latest = clientEnd
	n.mutex.Unlock()
	select {
	case listener.connections <- acceptedConnection{Conn: serverEnd, client: client}:
	case <-listener.closed:
		return nil, syscall.ECONNREFUSED
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if change != nil {
		return change(clientEnd), nil
	}
	return clientEnd, nil
}

// ChangeConnections replaces the client's end of each connection from now on, for example by one that breaks.
func (n *Network) ChangeConnections(change func(connection net.Conn) net.Conn) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.change = change
}

// Dialed returns how often Dial was called.
func (n *Network) Dialed() int {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.dialed
}

// Interrupt breaks the latest connection.
func (n *Network) Interrupt() {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.latest.Close()
}

// IsConnected reports whether the client has not closed the latest connection.
func (n *Network) IsConnected() bool {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.latest.SetDeadline(time.Time{}) == nil
}

// CutConnection breaks after a number of bytes in both directions together.
type CutConnection struct {
	net.Conn
	mutex sync.Mutex
	moved int
	limit int
}

// Cut returns a connection that breaks after limit bytes.
func Cut(connection net.Conn, limit int) *CutConnection {
	return &CutConnection{Conn: connection, limit: limit}
}

// Moved returns how many bytes went through the connection.
func (c *CutConnection) Moved() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.moved
}

func (c *CutConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	return c.use(count), err
}

func (c *CutConnection) Write(content []byte) (int, error) {
	count := c.use(len(content))
	written, err := c.Conn.Write(content[:count])
	if err == nil && written < len(content) {
		err = io.ErrClosedPipe
	}
	return written, err
}

func (c *CutConnection) use(count int) int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	count = min(count, c.limit-c.moved)
	if c.moved += count; c.moved == c.limit {
		c.Conn.Close()
	}
	return count
}

// slowConnection receives a number of bytes per second.
type slowConnection struct {
	net.Conn
	bytesPerSecond int
	closed         chan struct{}
	closeOnce      sync.Once
}

// Slow returns a connection that receives only bytesPerSecond. It sends as fast as before.
func Slow(fast net.Conn, bytesPerSecond int) net.Conn {
	return &slowConnection{Conn: fast, bytesPerSecond: bytesPerSecond, closed: make(chan struct{})}
}

func (c *slowConnection) Read(buffer []byte) (int, error) {
	select {
	case <-time.After(time.Second):
		return c.Conn.Read(buffer[:min(len(buffer), c.bytesPerSecond)])
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *slowConnection) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// SilentConnection can stop moving anything without telling either side, like a network that lost its route.
type SilentConnection struct {
	net.Conn
	silent    chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

// CanBeSilent returns a connection that works until Silence is called.
func CanBeSilent(connection net.Conn) *SilentConnection {
	return &SilentConnection{Conn: connection, silent: make(chan struct{}), closed: make(chan struct{})}
}

// Silence can be called once. From then on, what both sides send is lost, and they do not notice when the other one closes the
// connection.
func (c *SilentConnection) Silence() { close(c.silent) }

func (c *SilentConnection) Read(buffer []byte) (int, error) {
	for {
		count, err := c.Conn.Read(buffer)
		if !c.isSilent() {
			return count, err
		}
		if err != nil {
			<-c.closed
			return 0, net.ErrClosed
		}
	}
}

func (c *SilentConnection) Write(content []byte) (int, error) {
	if c.isSilent() {
		return len(content), nil
	}
	return c.Conn.Write(content)
}

// Close tells the other side only if the connection is not silent.
func (c *SilentConnection) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	if c.isSilent() {
		return c.Conn.SetReadDeadline(time.Unix(1, 0)) // This ends a Read that waits.
	}
	return c.Conn.Close()
}

func (c *SilentConnection) isSilent() bool {
	select {
	case <-c.silent:
		return true
	default:
		return false
	}
}
