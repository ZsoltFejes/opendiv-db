package replication

import (
	"context"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// network connects both sides in memory with real encryption, so that tests can run in a synctest bubble, where waiting takes
// no time.
type network struct {
	mutex    sync.Mutex
	listener *memoryListener
	// change replaces the backup's end of each new connection, for example by one that breaks. It can be nil.
	change func(connection net.Conn) net.Conn
	dialed int
	latest net.Conn // the backup's end of the latest connection
}

// memoryListener accepts what dial connects.
type memoryListener struct {
	connections chan net.Conn
	closed      chan struct{}
	closeOnce   sync.Once
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case connection := <-l.connections:
		return connection, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memoryListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *memoryListener) Addr() net.Addr { return &net.UnixAddr{Name: "memory", Net: "memory"} }

// listen returns the listener that dial connects to from now on.
func (n *network) listen() net.Listener {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.listener = &memoryListener{connections: make(chan net.Conn), closed: make(chan struct{})}
	return n.listener
}

func (n *network) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	n.mutex.Lock()
	listener, change := n.listener, n.change
	n.dialed++
	n.mutex.Unlock()
	if listener == nil {
		return nil, syscall.ECONNREFUSED
	}
	backupEnd, mainEnd := net.Pipe()
	n.mutex.Lock()
	n.latest = backupEnd
	n.mutex.Unlock()
	select {
	case listener.connections <- mainEnd:
	case <-listener.closed:
		return nil, syscall.ECONNREFUSED
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if change != nil {
		return change(backupEnd), nil
	}
	return backupEnd, nil
}

func (n *network) changeConnections(change func(connection net.Conn) net.Conn) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.change = change
}

// interrupt breaks the latest connection.
func (n *network) interrupt() {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.latest.Close()
}

func (n *network) expectClosed(t testing.TB) {
	t.Helper()
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if err := n.latest.SetDeadline(time.Time{}); err == nil {
		t.Error("the connection is still open")
	}
}

// cutConnection breaks after a number of bytes in both directions together.
type cutConnection struct {
	net.Conn
	mutex sync.Mutex
	left  int
}

func (c *cutConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	return c.use(count), err
}

func (c *cutConnection) Write(content []byte) (int, error) {
	count := c.use(len(content))
	written, err := c.Conn.Write(content[:count])
	if err == nil && written < len(content) {
		err = io.ErrClosedPipe
	}
	return written, err
}

func (c *cutConnection) use(count int) int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	count = min(count, c.left)
	if c.left -= count; c.left == 0 {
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

func slow(fast net.Conn, bytesPerSecond int) net.Conn {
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

func newServer(t testing.TB, database *opendivdb.Database) *Server {
	t.Helper()
	server, err := NewServer(database, testKey)
	if err != nil {
		t.Fatal(err)
	}
	return server
}

// start serves until stop is called or the test ends. stop returns the error of the server.
func (n *network) start(t testing.TB, server *Server) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	listener, ended := n.listen(), make(chan error, 1)
	go func() { ended <- server.serve(ctx, listener) }()
	stop = sync.OnceValue(func() error {
		cancel()
		return <-ended
	})
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("the server ended with %v", err)
		}
	})
	return stop
}

func (n *network) client(t testing.TB, key string) *client {
	t.Helper()
	config, err := clientTLS(key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return newClient(ctx, "main.example:7400", config, n.dial)
}

// connected starts a server and returns a client that has a session with it.
func connected(t testing.TB, server *Server) (*network, *client) {
	t.Helper()
	connection := &network{}
	connection.start(t, server)
	client := connection.client(t, testKey)
	if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
		t.Fatal(err)
	}
	return connection, client
}
