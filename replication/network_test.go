package replication

import (
	"context"
	"math"
	"sync"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

// network connects a main copy and its backups in memory, with the real encryption.
type network struct {
	testnetwork.Network
}

func (n *network) expectClosed(t testing.TB) {
	t.Helper()
	if n.IsConnected() {
		t.Error("the connection is still open")
	}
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
	listener, ended := n.Listen(), make(chan error, 1)
	go func() { ended <- server.Serve(ctx, listener) }()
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
	return newClient(ctx, "main.example:7400", config, n.Dial)
}

// everyMark is the revision of whoever has stored all marks.
const everyMark = math.MaxUint64

// connectClient lets a client begin a session like a backup that has stored the marks of the main copy.
func connectClient(t testing.TB, client *client) {
	t.Helper()
	if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
		t.Fatal(err)
	}
	learnMarks(t, client)
}

func learnMarks(t testing.TB, client *client) {
	t.Helper()
	answer, err := client.askMarks(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	client.marks = answer.Revision
}

// connected starts a server and returns a client that has a session with it.
func connected(t testing.TB, server *Server) (*network, *client) {
	t.Helper()
	connection := &network{}
	connection.start(t, server)
	client := connection.client(t, testKey)
	connectClient(t, client)
	return connection, client
}
