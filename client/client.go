// Package client uses a database on a server, which can be on another computer, with the same methods as the package
// opendivdb. The methods that use the network take a context first. Several programs can use the same database at the same
// time.
//
// An error of the server is the same as in the package, so that errors.Is finds for example opendivdb.ErrNotFound. If the
// connection breaks, the methods return an error and do not try again. A change can have been saved then or not. To repeat
// adding safely, choose the ID yourself and use Write.
//
// Without a deadline in the context, a request takes as long as the server needs, but no longer than a minute if the server
// cannot be reached or does not react any more.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

const (
	// longestDialing and longestHandshake limit each step of connecting. When many clients connect at once, the server lets them
	// wait for up to 10 seconds.
	longestDialing   = 30 * time.Second
	longestHandshake = 30 * time.Second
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

// Config says how to connect to a server.
type Config struct {
	// Address is the name and the port of the server, for example "db.example:7500". The certificate must be valid for the name.
	Address string
	// Password is the one of the server.
	Password string
	// CAFile is a file in PEM format with the certificates to trust: the one of an own authority, or the self-signed one of the
	// server. If it is empty, the authorities of the operating system are trusted.
	CAFile string
}

// String returns the configuration without the password, so that it can be printed.
func (c Config) String() string {
	return fmt.Sprintf("{Address:%s CAFile:%s}", c.Address, c.CAFile)
}

// authorities returns nil for those of the operating system.
func (c Config) authorities() (*x509.CertPool, error) {
	if c.CAFile == "" {
		return nil, nil
	}
	content, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, fmt.Errorf("reading CA file: %w", err)
	}
	authorities := x509.NewCertPool()
	if !authorities.AppendCertsFromPEM(content) {
		return nil, fmt.Errorf("there is no certificate in %s", c.CAFile)
	}
	return authorities, nil
}

func (c Config) validate() error {
	address, err := url.Parse("https://" + c.Address)
	if err != nil || address.Host != c.Address || address.Hostname() == "" || address.Port() == "" {
		return fmt.Errorf("the address %q is not a name and a port, such as db.example:7500", c.Address)
	}
	return nil
}

// Database is a database on a server. It is safe for concurrent use. All requests share a few connections, and a broken one is
// replaced by the next request.
type Database struct {
	address   string
	transport *http.Transport
	// authorize adds the password to a request. It is a function so that the password is not printed with the Database.
	authorize func(request *http.Request)
	// opened ends with Close.
	opened context.Context
	close  context.CancelFunc
}

// Connect returns the database on a server. It returns an error if the server cannot be reached or its certificate is not
// trusted, and ErrWrongPassword if it does not accept the password. Close ends the connection.
func Connect(ctx context.Context, config Config) (*Database, error) {
	return connect(ctx, config, (&net.Dialer{Timeout: longestDialing}).DialContext)
}

type dialFunc func(ctx context.Context, network, address string) (net.Conn, error)

func connect(ctx context.Context, config Config, dial dialFunc) (*Database, error) {
	database, err := open(config, dial)
	if err != nil {
		return nil, fmt.Errorf("connecting to the database: %w", err)
	}
	if err := database.ping(ctx); err != nil {
		database.close()
		return nil, err
	}
	return database, nil
}

// open returns a Database that connects with its first request.
func open(config Config, dial dialFunc) (*Database, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	authorities, err := config.authorities()
	if err != nil {
		return nil, err
	}
	database := &Database{
		address:   config.Address,
		authorize: func(request *http.Request) { request.SetBasicAuth("", config.Password) },
	}
	database.opened, database.close = context.WithCancel(context.Background())
	// There is no Proxy, not even from the environment, so nobody else can say where the connections go.
	database.transport = &http.Transport{
		DialContext:         database.dialWith(dial),
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: authorities, VerifyConnection: needHTTP2},
		TLSHandshakeTimeout: longestHandshake,
		ForceAttemptHTTP2:   true,
		HTTP2:               &http.HTTP2Config{SendPingTimeout: pingAfter, PingTimeout: pingAnswerTime},
		IdleConnTimeout:     longestIdle,
		MaxConnsPerHost:     connectionsAtOnce,
		DisableCompression:  true,
	}
	return database, nil
}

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

// Close ends all requests and connections. Requests in progress and later ones return ErrClosed. Closing again does nothing.
func (d *Database) Close() error {
	d.close()
	return nil
}

func (d *Database) ping(ctx context.Context) error {
	if err := d.ask(ctx, request{method: http.MethodGet, path: protocol.PingPath}, nil); err != nil {
		return fmt.Errorf("connecting to %s: %w", d.address, err)
	}
	return nil
}

// Collection returns the collection called name. It does not have to exist: writing its first document creates it.
func (d *Database) Collection(name string) *Collection {
	return &Collection{database: d, name: name}
}

// Collections returns all collections in alphabetical order, also those that are there but cannot be used. Their error is
// opendivdb.ErrUnavailable, or opendivdb.ErrInvalidName if the name is not valid UTF-8.
func (d *Database) Collections(ctx context.Context) ([]opendivdb.CollectionState, error) {
	var answer protocol.CollectionsAnswer
	err := d.ask(ctx, request{method: http.MethodGet, path: protocol.CollectionsPath}, &answer)
	if err == nil && answer.Collections == nil {
		err = errForeignAnswer
	}
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	states := make([]opendivdb.CollectionState, 0, len(answer.Collections))
	for _, collection := range answer.Collections {
		state := opendivdb.CollectionState{Name: collection.Name}
		if collection.Problem != nil {
			state.Err = collection.Problem.Err()
		}
		states = append(states, state)
	}
	return states, nil
}
