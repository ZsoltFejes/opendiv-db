// Package server offers a database to other programs over HTTPS. Everybody who has the password can read and change everything
// in it. The other programs use the package client.
//
// It is for a Go program that uses its database itself too. The command opendivdb does the same with a settings file, and can
// also keep a live backup.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"time"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const (
	defaultMaxDocumentSize  = 16 << 20
	defaultMaxConnections   = 1000
	defaultMaxSubscriptions = 1000
	// minimumPasswordLength is what protects the database, because strangers can try as many passwords as they like.
	minimumPasswordLength = 16
	// largestPassword is in bytes. The password and the names of a request must fit into largestHeader together.
	largestPassword = 1 << 10
)

// Strangers can connect, so everything that a connection can wait for has a limit.
const (
	// longestGreeting is how long a client has from connecting to a request with the right password. The connections of all
	// others are closed then. It is also the limit for the beginning of each later request, and for answers of net/http.
	longestGreeting = 10 * time.Second
	// strangersAtOnce is how many clients that have not sent the password yet are listened to at the same time. Together with
	// largestHeader, requestsPerConnection and largestFrame, it limits how much memory strangers can use.
	strangersAtOnce = 40
	// longestPause is how long nothing may arrive in the body of a request. Slow transfers go on for as long as they take.
	longestPause = 30 * time.Second
	// longestStandstill is how long an answer may stand still. It is much longer than longestPause, because the server does not
	// see each byte that a client reads: Linux wakes a waiting writer only when a third of its send buffer is free. That
	// buffer can have 4 MB, so a client must read about 5 KB per second. HTTP/2 notices a dead client by its missing pings.
	longestStandstill = 5 * time.Minute
	// longestIdle is how long a connection stays open without a request. Clients should close idle connections earlier, because
	// a request that is on its way when the server closes the connection fails.
	longestIdle = 2 * time.Minute
	// After pingAfter without a word from the client, HTTP/2 asks whether it is still there. It has pingAnswerTime to answer.
	pingAfter      = 30 * time.Second
	pingAnswerTime = 15 * time.Second
	// stoppingTime is how long requests in progress can go on when the server stops.
	stoppingTime = 5 * time.Second
	// largestHeader has room for the longest ID and the longest name of a collection that any disk accepts, also if each of their bytes is
	// escaped, together with largestPassword.
	largestHeader = 8 << 10
	// requestsPerConnection is for HTTP/2. A client that has more at the same time opens another connection. It must not be less
	// than 100, because Go's client sends that many before it knows the limit, and some of the requests above it would fail.
	requestsPerConnection = 100
	// largestFrame is the smallest limit that HTTP/2 allows. The server reserves this much memory when a frame begins.
	largestFrame = 16 << 10
)

// Config describes a server.
type Config struct {
	// Password is what clients need for every request. It must have at least 16 characters and at most 1024 bytes, and
	// should be random.
	Password string
	// Certificate proves to the clients that they are connected to this server.
	Certificate tls.Certificate
	// MaxDocumentSize is the size of the largest value that clients can save, in bytes. Zero means 16 MiB.
	MaxDocumentSize int64
	// MaxConnections is how many clients can be connected at the same time. Others are disconnected at once. Zero means 1000.
	MaxConnections int
	// MaxSubscriptions is how many subscriptions all clients can have together. Zero means 1000.
	MaxSubscriptions int
	// Log gets the few things that whoever runs the server needs to know. It never gets a password or the content of a
	// document. Nil means no log.
	Log *slog.Logger
}

// String returns the limits, but neither the password nor the certificate with its key.
func (c Config) String() string {
	return fmt.Sprintf("{MaxDocumentSize:%d MaxConnections:%d MaxSubscriptions:%d}", c.MaxDocumentSize, c.MaxConnections, c.MaxSubscriptions)
}

// Format makes fmt print the same as String, together with the type for %#v. It cannot do that for the verbs p and w, which are
// not for structs: with them, fmt prints all fields. Converting a Config to JSON and printing a struct that has it in an
// unexported field also show the password and the key.
func (c Config) Format(state fmt.State, verb rune) {
	if verb == 'v' && state.Flag('#') {
		io.WriteString(state, "server.Config")
	}
	io.WriteString(state, c.String())
}

func (c Config) validate() error {
	switch length := utf8.RuneCountInString(c.Password); {
	case length < minimumPasswordLength:
		return fmt.Errorf("the password has %d characters and needs at least %d", length, minimumPasswordLength)
	case len(c.Password) > largestPassword:
		return fmt.Errorf("the password has %d bytes and must not have more than %d", len(c.Password), largestPassword)
	case len(c.Certificate.Certificate) == 0 || c.Certificate.PrivateKey == nil:
		return errors.New("the certificate or its key is missing")
	case c.MaxDocumentSize < 0:
		return errors.New("negative limit for the size of documents")
	case c.MaxConnections < 0:
		return errors.New("negative limit for connections")
	case c.MaxSubscriptions < 0:
		return errors.New("negative limit for subscriptions")
	}
	return nil
}

func (c Config) withDefaults() Config {
	if c.MaxDocumentSize == 0 {
		c.MaxDocumentSize = defaultMaxDocumentSize
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = defaultMaxConnections
	}
	if c.MaxSubscriptions == 0 {
		c.MaxSubscriptions = defaultMaxSubscriptions
	}
	if c.Log == nil {
		c.Log = slog.New(slog.DiscardHandler)
	}
	return c
}

// Server answers the requests of clients with a database, which the program itself can use as usual meanwhile.
type Server struct {
	database *opendivdb.Database
	config   Config
	password password
	// routes has the requests that the server answers, by path and method.
	routes  map[string]map[string]route
	running atomic.Bool
}

// String returns the limits of the server and nothing secret.
func (s *Server) String() string {
	return "server.Server" + s.config.String()
}

// Format makes fmt print the same as String, except for the verbs p and w.
func (s *Server) Format(state fmt.State, _ rune) {
	io.WriteString(state, s.String())
}

// New returns a Server for the database.
func New(database *opendivdb.Database, config Config) (*Server, error) {
	if err := config.validate(); err != nil {
		return nil, fmt.Errorf("creating server: %w", err)
	}
	server := &Server{database: database, config: config.withDefaults(), password: sha256.Sum256([]byte(config.Password))}
	server.config.Password = "" // The hash is enough.
	server.routes = server.documentRoutes()
	return server, nil
}

// ListenAndServe answers clients at a TCP address such as ":7500" until ctx ends, and returns nil then. It returns an error
// straight away if it cannot use the address. See Serve for how it ends.
func (s *Server) ListenAndServe(ctx context.Context, address string) error {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", address)
	if ctx.Err() != nil && err != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("server: %w", err)
	}
	return s.Serve(ctx, listener)
}

var errRunning = errors.New("server: this is running already")

// Serve does the same as ListenAndServe with a listener, which it closes. The listener must not encrypt anything itself.
//
// When ctx ends, Serve accepts no more requests, ends all subscriptions, and gives the other requests in progress 5 seconds.
// Then it closes all connections. Everything that it started has ended when it returns. A request can take a
// moment longer, because only reading many documents can be interrupted, and not saving one or sorting them.
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	if !s.running.CompareAndSwap(false, true) {
		return errRunning
	}
	defer s.running.Store(false)

	// Connections and the requests in progress go on for a while after ctx has ended.
	connected, disconnect := context.WithCancel(context.WithoutCancel(ctx))
	defer disconnect()
	serving, stopServing := context.WithCancel(ctx)
	defer stopServing()
	session := newSession(serving, s)
	web := session.webServer(connected)
	served := make(chan struct{})
	var err error
	go func() {
		defer close(served)
		err = web.ServeTLS(session.guard(listener, connected), "", "")
	}()
	s.config.Log.Info("clients can connect", "address", listener.Addr().String())

	select {
	case <-served:
	case <-ctx.Done():
	}
	stopServing() // The subscriptions also have to end if the listener failed.
	session.stop(web, connected, disconnect)
	<-served
	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("server: %w", err)
}
