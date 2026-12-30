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
	"sync/atomic"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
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
	// serverConfig is what a server of this project uses from its next start on, together with the certificate.
	serverConfig server.Config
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
	prepared.serverConfig.Password = testPassword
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
	running.start(t)
	return running
}

// start starts a server with an empty database.
func (s *setup) start(t testing.TB) {
	t.Helper()
	s.folder = t.TempDir()
	var err error
	if s.database, err = opendivdb.Open(opendivdb.Config{Path: s.folder}); err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, s.database)
	s.serve(t, s.database)
}

// closeAtEnd closes a database or a replica at the end of a test, after everything that is started later has ended.
func closeAtEnd(t testing.TB, database io.Closer) {
	t.Helper()
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("closing the database: %v", err)
		}
	})
}

// serve starts a server for the database. It runs until stop is called or the test ends.
func (s *setup) serve(t testing.TB, database *opendivdb.Database) {
	t.Helper()
	config := s.serverConfig
	config.Certificate = s.certificate
	running, err := server.New(database, config)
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

// acceptOnly starts a server that accepts connections and says nothing.
func (s *setup) acceptOnly(t testing.TB) {
	listener := s.Listen()
	go func() {
		for {
			if _, err := listener.Accept(); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { listener.Close() })
}

// refuseRequests starts a server that answers every request with the HTTP/2 error for one that it has not looked at.
func (s *setup) refuseRequests(t testing.TB) (refused *atomic.Int32) {
	refused = new(atomic.Int32)
	listener := s.Listen()
	config := &tls.Config{Certificates: []tls.Certificate{s.certificate}, NextProtos: []string{"h2"}}
	go func() {
		for {
			plain, err := listener.Accept()
			if err != nil {
				return
			}
			go refuse(tls.Server(plain, config), refused)
		}
	}()
	t.Cleanup(func() { listener.Close() })
	return refused
}

func refuse(connection net.Conn, refused *atomic.Int32) {
	defer connection.Close()
	const headers, reset, settings, headerLength, refusedStream = 1, 3, 4, 9, 7
	if _, err := io.CopyN(io.Discard, connection, int64(len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))); err != nil {
		return
	}
	_, _ = connection.Write([]byte{0, 0, 0, settings, 0, 0, 0, 0, 0})
	for {
		header := make([]byte, headerLength)
		if _, err := io.ReadFull(connection, header); err != nil {
			return
		}
		length := int64(header[0])<<16 | int64(header[1])<<8 | int64(header[2])
		if _, err := io.CopyN(io.Discard, connection, length); err != nil {
			return
		}
		if header[3] == headers {
			refused.Add(1)
			answer := append([]byte{0, 0, 4, reset, 0}, header[5:]...) // The end of the header says which request it is.
			_, _ = connection.Write(append(answer, 0, 0, 0, refusedStream))
		}
	}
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
	document, err := s.database.Collection(collection).Document(id)
	if err != nil || string(document.Data) != want {
		t.Errorf("%s/%s has %.100s, %v, want %.100s", collection, id, document.Data, err, want)
	}
}

// lateSender sends later than it is asked to. What is written waits in a queue, like in an operating system, so that nobody
// has to wait with a mutex held, because time stands still in a bubble then.
type lateSender struct {
	net.Conn
	// delay returns how long the next bytes take.
	delay     func(length int) time.Duration
	queue     chan []byte
	closed    chan struct{}
	closeOnce sync.Once
}

func newLateSender(fast net.Conn, delay func(length int) time.Duration) net.Conn {
	late := &lateSender{Conn: fast, delay: delay, queue: make(chan []byte, 10_000), closed: make(chan struct{})}
	go late.send()
	return late
}

func newSlowSender(fast net.Conn, bytesPerSecond int) net.Conn {
	return newLateSender(fast, func(length int) time.Duration {
		return time.Duration(length) * time.Second / time.Duration(bytesPerSecond)
	})
}

// newPausingSender stands still once, when it has sent about as many bytes as after says.
func newPausingSender(fast net.Conn, after int, pause time.Duration) net.Conn {
	sent := 0
	return newLateSender(fast, func(length int) time.Duration {
		if sent += length; sent > after && sent-length <= after {
			return pause
		}
		return 0
	})
}

func (c *lateSender) send() {
	for {
		select {
		case content := <-c.queue:
			select {
			case <-time.After(c.delay(len(content))):
				_, _ = c.Conn.Write(content) // The next Read reports a broken connection.
			case <-c.closed:
				return
			}
		case <-c.closed:
			return
		}
	}
}

func (c *lateSender) Write(content []byte) (int, error) {
	select {
	case c.queue <- bytes.Clone(content):
		return len(content), nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *lateSender) Close() error {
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
