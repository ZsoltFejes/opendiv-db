package server

import (
	"context"
	"crypto/tls"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// session is one run of a Server.
type session struct {
	*Server
	requests requestCounter
	// connections are counted twice, because only a WaitGroup can wait, and only a number can be compared.
	connections     sync.WaitGroup
	connectionCount atomic.Int64

	wrongPasswords     *summary
	refusedConnections *summary
	summaries          sync.WaitGroup
	allRequestsEnded   chan struct{}
}

func newSession(server *Server) *session {
	started := &session{
		Server:             server,
		wrongPasswords:     newSummary(server.config.Log, "refused requests without the right password"),
		refusedConnections: newSummary(server.config.Log, "closed connections because there were too many"),
		allRequestsEnded:   make(chan struct{}),
	}
	started.summaries.Go(func() { started.wrongPasswords.writeUntil(started.allRequestsEnded) })
	started.summaries.Go(func() { started.refusedConnections.writeUntil(started.allRequestsEnded) })
	return started
}

// webServer returns the HTTP server of the session, whose requests have the context connected.
func (s *session) webServer(connected context.Context) *http.Server {
	return &http.Server{
		Handler:     s,
		TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{s.config.Certificate}},
		BaseContext: func(net.Listener) context.Context { return connected },
		ConnState:   s.countConnection,

		ReadHeaderTimeout: longestGreeting, // It is also the limit for setting up the encryption.
		IdleTimeout:       longestIdle,
		// This is for what net/http answers itself, for example to a broken request. An exchange sets its own limits.
		WriteTimeout:   longestPause,
		MaxHeaderBytes: largestHeader,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: requestsPerConnection,
			SendPingTimeout:      pingAfter,
			PingTimeout:          pingAnswerTime,
			WriteByteTimeout:     longestPause,
		},

		// Otherwise net/http answers "OPTIONS *" itself, without a password.
		DisableGeneralOptionsHandler: true,
		// Strangers can cause errors as often as they like, and a library does not print. The text of a panic could have the
		// content of a document in it.
		ErrorLog: log.New(io.Discard, "", 0),
	}
}

func (s *session) countConnection(connection net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		s.connections.Add(1)
		if s.connectionCount.Add(1) > int64(s.config.MaxConnections) {
			s.refusedConnections.add(connection.RemoteAddr().String())
			connection.Close()
		}
	case http.StateClosed:
		s.connectionCount.Add(-1)
		s.connections.Done()
	}
}

// stop ends the session and everything that belongs to it. disconnect ends the context connected.
func (s *session) stop(web *http.Server, connected context.Context, disconnect context.CancelFunc) {
	completed := make(chan struct{})
	var limit sync.WaitGroup
	limit.Go(func() {
		defer disconnect()
		select {
		case <-completed:
		case <-time.After(stoppingTime):
			if count := s.requests.count(); count > 0 {
				s.config.Log.Warn("cut off requests that took too long to stop", "count", count)
			}
		}
	})
	// It returns when all connections are closed or connected ends. What is left is closed then.
	_ = web.Shutdown(connected)
	close(completed)
	limit.Wait()
	web.Close()

	s.requests.endAll()
	s.connections.Wait()
	close(s.allRequestsEnded)
	s.summaries.Wait()
}

// requestCounter waits for requests apart from their connections, because with HTTP/2 a request can still be busy, or not even
// have started, when its connection is reported as closed.
type requestCounter struct {
	mutex   sync.Mutex
	running int
	ended   bool
	all     sync.WaitGroup
}

// begin returns false if the request came too late and must not do anything. Otherwise end must be called after it.
func (r *requestCounter) begin() bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.ended {
		return false
	}
	r.running++
	r.all.Add(1)
	return true
}

func (r *requestCounter) end() {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.running--
	r.all.Done()
}

func (r *requestCounter) count() int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.running
}

// endAll lets no request begin any more and waits for the others.
func (r *requestCounter) endAll() {
	r.mutex.Lock()
	r.ended = true
	r.mutex.Unlock()
	r.all.Wait()
}

// boundListener accepts connections that close themselves when ctx ends. http.Server closes one after the other and says
// goodbye to each client before, which takes 5 seconds for each one that does not read.
type boundListener struct {
	net.Listener
	ctx context.Context
}

func (l boundListener) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &boundConnection{Conn: connection, forget: context.AfterFunc(l.ctx, func() { connection.Close() })}, nil
}

type boundConnection struct {
	net.Conn
	forget func() bool
}

func (c *boundConnection) Close() error {
	c.forget()
	return c.Conn.Close()
}
