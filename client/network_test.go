package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v3/server"
)

const (
	testPassword = "correct horse battery staple"
	testAddress  = "db.example:7500"
)

// setup is a server and the network to it.
type setup struct {
	testnetwork.Network
	certificate tls.Certificate
	config      Config
	// folder and database belong to the server. They are empty if it is not one of this project.
	folder   string
	database *opendivdb.Database
	// stop ends the server. The network stays, so that another server can be started.
	stop func()
}

// newSetup returns a network without a server, and the certificate that the server can use.
func newSetup(t testing.TB) *setup {
	t.Helper()
	prepared := &setup{stop: func() {}}
	prepared.SendBuffer = 64 << 10
	prepared.certificate, _ = testnetwork.Certificate(t, "db.example")
	prepared.config = Config{Address: testAddress, Password: testPassword, CAFile: caFile(t, prepared.certificate)}
	return prepared
}

// caFile returns a file with the certificate, in the format of CAFile.
func caFile(t testing.TB, certificate tls.Certificate) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	content := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]})
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// started returns a server with an empty database.
func started(t testing.TB) *setup {
	t.Helper()
	running := newSetup(t)
	running.folder = t.TempDir()
	var err error
	if running.database, err = opendivdb.Open(opendivdb.Config{Path: running.folder}); err != nil {
		t.Fatal(err)
	}
	running.serve(t, running.database)
	return running
}

// serve starts a server for the database. It runs until stop is called or the test ends.
func (s *setup) serve(t testing.TB, database *opendivdb.Database) {
	t.Helper()
	running, err := server.New(database, server.Config{Password: testPassword, Certificate: s.certificate})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	listener, ended := s.Listen(), make(chan error, 1)
	go func() { ended <- running.Serve(ctx, listener) }()
	s.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-ended; err != nil {
			t.Errorf("the server ended with %v", err)
		}
	})
	t.Cleanup(s.stop)
}

// foreign returns a server that is not one of this project. change can be nil.
func foreign(t testing.TB, handler http.HandlerFunc, change func(web *http.Server)) *setup {
	t.Helper()
	running := newSetup(t)
	running.serveForeign(t, handler, change)
	return running
}

func (s *setup) serveForeign(t testing.TB, handler http.HandlerFunc, change func(web *http.Server)) {
	t.Helper()
	web := &http.Server{
		Handler:   handler,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{s.certificate}},
		ErrorLog:  log.New(io.Discard, "", 0),
	}
	if change != nil {
		change(web)
	}
	listener, ended := s.Listen(), make(chan error, 1)
	go func() { ended <- web.ServeTLS(listener, "", "") }()
	s.stop = sync.OnceFunc(func() {
		web.Close()
		if err := <-ended; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("the server ended with %v", err)
		}
	})
	t.Cleanup(s.stop)
}

// open connects without sending anything yet.
func (s *setup) open(t testing.TB) *Database {
	t.Helper()
	database, err := open(s.config, s.Dial)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return database
}

// connect returns a client that is connected already.
func (s *setup) connect(t testing.TB) *Database {
	t.Helper()
	database := s.open(t)
	if err := database.ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	return database
}

// expectData checks what is in a document of the server.
func (s *setup) expectData(t testing.TB, collection, id, want string) {
	t.Helper()
	document, err := s.database.Collection(collection).Stored(id)
	if err != nil || string(document.Data) != want {
		t.Errorf("%s/%s has %.100s, %v, want %.100s", collection, id, document.Data, err, want)
	}
}

// slowSender sends a number of bytes per second. What is written waits in a queue, like in an operating system, so that nobody
// has to wait with a mutex held, because time stands still in a bubble then.
type slowSender struct {
	net.Conn
	queue     chan []byte
	closed    chan struct{}
	closeOnce sync.Once
}

func newSlowSender(fast net.Conn, bytesPerSecond int) net.Conn {
	slow := &slowSender{Conn: fast, queue: make(chan []byte, 10_000), closed: make(chan struct{})}
	go func() {
		for {
			select {
			case content := <-slow.queue:
				select {
				case <-time.After(time.Duration(len(content)) * time.Second / time.Duration(bytesPerSecond)):
					_, _ = fast.Write(content) // The next Read reports a broken connection.
				case <-slow.closed:
					return
				}
			case <-slow.closed:
				return
			}
		}
	}()
	return slow
}

func (c *slowSender) Write(content []byte) (int, error) {
	select {
	case c.queue <- bytes.Clone(content):
		return len(content), nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *slowSender) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// deafConnection can stop to receive, while the server still gets everything.
type deafConnection struct {
	net.Conn
	deaf chan struct{}
}

func (c deafConnection) Read(buffer []byte) (int, error) {
	for {
		count, err := c.Conn.Read(buffer)
		select {
		case <-c.deaf:
			if err != nil {
				return 0, err
			}
		default:
			return count, err
		}
	}
}
