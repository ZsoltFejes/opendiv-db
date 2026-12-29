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
	// serving ends when the server stops. The context of a request ends up to stoppingTime later.
	serving  context.Context
	requests requestCounter
	// subscriptions has a value for each one that is open.
	subscriptions chan struct{}
	// calculations has a value for each query that calculate runs.
	calculations chan struct{}
	// connections are counted twice, because only a WaitGroup can wait, and only a number can be compared.
	connections     sync.WaitGroup
	connectionCount atomic.Int64
	// watching waits for what the connections have started themselves.
	watching sync.WaitGroup

	summary          *summary
	summaryWritten   sync.WaitGroup
	allRequestsEnded chan struct{}
}

func newSession(serving context.Context, server *Server) *session {
	started := &session{
		Server:           server,
		serving:          serving,
		subscriptions:    make(chan struct{}, server.config.MaxSubscriptions),
		calculations:     make(chan struct{}, calculationsAtOnce),
		summary:          newSummary(server.config.Log),
		allRequestsEnded: make(chan struct{}),
	}
	started.summaryWritten.Go(func() { started.summary.writeUntil(started.allRequestsEnded) })
	return started
}

// guard returns a listener whose connections end with connected, and which keeps strangers from using up the server.
func (s *session) guard(listener net.Listener, connected context.Context) net.Listener {
	return guardedListener{
		Listener: listener,
		ctx:      connected,
		places:   make(chan struct{}, strangersAtOnce),
		report:   s.summary.add,
		watching: &s.watching,
	}
}

// webServer returns the HTTP server of the session, whose requests have the context connected.
func (s *session) webServer(connected context.Context) *http.Server {
	return &http.Server{
		Handler:     s,
		TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{s.config.Certificate}},
		BaseContext: func(net.Listener) context.Context { return connected },
		ConnContext: withConnection,
		ConnState:   s.followConnection,

		// There is no IdleTimeout, because the connections have their own. With HTTP/2, net/http starts the timer for it again
		// when a connection with open requests is closed, and keeps the connection in memory until the timer ends.
		ReadHeaderTimeout: longestGreeting,
		// This is for what net/http answers itself, for example to a broken request. An exchange sets its own limits. The
		// shorter one of this and ReadHeaderTimeout is also the limit for setting up the encryption.
		WriteTimeout:   longestGreeting,
		MaxHeaderBytes: largestHeader,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: requestsPerConnection,
			MaxReadFrameSize:     largestFrame,
			SendPingTimeout:      pingAfter,
			PingTimeout:          pingAnswerTime,
			WriteByteTimeout:     longestStandstill,
		},

		// Otherwise net/http answers "OPTIONS *" itself, without a password.
		DisableGeneralOptionsHandler: true,
		// Strangers can cause errors as often as they like, and a library does not print. The text of a panic could have the
		// content of a document in it.
		ErrorLog: log.New(io.Discard, "", 0),
	}
}

// followConnection is called by net/http when the state of a connection changes.
func (s *session) followConnection(connection net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		s.connections.Add(1)
		if s.connectionCount.Add(1) > int64(s.config.MaxConnections) {
			s.summary.add(refusedConnection, connection.RemoteAddr().String())
			connection.Close()
		}
	case http.StateActive, http.StateIdle:
		guardedBelow(connection).setIdle(state == http.StateIdle)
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
	s.watching.Wait()
	close(s.allRequestsEnded)
	s.summaryWritten.Wait()
}

// requestCounter waits for requests apart from their connections, because with HTTP/2 a request can still be busy, or not even
// have started, when its connection is reported as closed.
type requestCounter struct {
	mutex sync.Mutex
	ended bool
	// Requests are counted twice like connections, here for the log.
	running int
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
