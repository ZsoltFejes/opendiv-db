// Package client uses a database on a server, which can be on another computer, with the same methods as the package
// opendivdb. The methods that use the network take a context first. Several programs can use the same database at the same
// time.
//
// For an error of the server, errors.Is finds the same as in the package, for example opendivdb.ErrNotFound. Only a collection that
// has another key, or whose folder another program uses, is just opendivdb.ErrUnavailable here. errors.As finds no
// opendivdb.DamageError and no opendivdb.OccupiedError. The text has the details of all these. If the connection breaks or does not
// come in time, the methods return an error and do not try again. A change can have been saved then or not. To repeat adding safely,
// choose the ID yourself and use Write.
//
// A Subscription returns the result of a query each time it changes, whoever changes it. It survives broken connections and
// restarts of the server.
//
// Without a deadline in the context, a request takes as long as the server needs. It gives up after a minute without a
// connection, and when the server has not reacted for 45 seconds.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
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

// String returns the configuration without the password.
func (c Config) String() string {
	return fmt.Sprintf("{Address:%q CAFile:%q}", c.Address, c.CAFile)
}

// Format makes fmt print the same as String, together with the type for %#v. It cannot do that for the verbs p and w, which are
// not for structs: with them, fmt prints all fields. Converting a Config to JSON and printing a struct that has it in an
// unexported field also show the password.
func (c Config) Format(state fmt.State, verb rune) {
	if verb == 'v' && state.Flag('#') {
		io.WriteString(state, "client.Config")
	}
	io.WriteString(state, c.String())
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
	// lastFailure says why the latest attempt to connect failed. It is nil if that succeeded.
	lastFailure atomic.Pointer[error]
}

// Connect returns the database on a server. It returns an error if the server cannot be reached or its certificate is not
// trusted, and ErrWrongPassword if it does not accept the password. Close ends the connection.
func Connect(ctx context.Context, config Config) (*Database, error) {
	return connect(ctx, config, (&net.Dialer{Timeout: longestDialing}).DialContext)
}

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

// Close ends all requests, subscriptions and connections. Requests in progress and later ones return ErrClosed, and so does
// Subscription.Next. Closing again does nothing.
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

// Collections returns all collections in alphabetical order, also those that cannot be used. Their error is opendivdb.ErrUnavailable.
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

// DeleteCollection deletes a collection with all its documents. From then on, everybody who uses it gets opendivdb.ErrCollectionDeleted.
// RestoreCollection can bring it back for the time that is set on the server. Then its files are removed, and the name is free again.
//
// DeleteCollection returns opendivdb.ErrNotFound if there is no such collection, and nil if it is deleted already, which does not start the
// time again. If the error is opendivdb.ErrCollectionDeleted, the collection was deleted, but its latest writes may not be on the drive.
func (d *Database) DeleteCollection(ctx context.Context, name string) error {
	return d.changeCollection(ctx, "deleting", name, request{method: http.MethodDelete, path: protocol.CollectionPath})
}

// RestoreCollection brings a deleted collection back, with all documents. It returns nil if the collection is not deleted, and
// opendivdb.ErrNotFound if there is none or if the time for restoring it is over. A collection that could not be used when it was deleted
// comes back like that: Collections says why.
func (d *Database) RestoreCollection(ctx context.Context, name string) error {
	return d.changeCollection(ctx, "restoring", name, request{method: http.MethodPost, path: protocol.RestorePath})
}

func (d *Database) changeCollection(ctx context.Context, doing, name string, request request) (err error) {
	if request.names, err = namesOf(name); err == nil {
		err = d.ask(ctx, request, nil)
	}
	if err == nil || strings.Contains(err.Error(), strconv.Quote(name)) { // Most errors of the server say which collection it is.
		return err
	}
	return fmt.Errorf("%s collection %q: %w", doing, name, err)
}

// DeletedCollections returns the collections that RestoreCollection can bring back, in alphabetical order.
func (d *Database) DeletedCollections(ctx context.Context) ([]opendivdb.DeletedCollection, error) {
	var answer protocol.DeletedCollectionsAnswer
	err := d.ask(ctx, request{method: http.MethodGet, path: protocol.DeletedCollectionsPath}, &answer)
	if err == nil && answer.Collections == nil {
		err = errForeignAnswer
	}
	if err != nil {
		return nil, fmt.Errorf("listing deleted collections: %w", err)
	}
	collections := make([]opendivdb.DeletedCollection, 0, len(answer.Collections))
	for _, collection := range answer.Collections {
		collections = append(collections, opendivdb.DeletedCollection(collection))
	}
	return collections, nil
}
