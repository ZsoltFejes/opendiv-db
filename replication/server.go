package replication

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

const (
	// longestWait is how long the server waits for changes before it answers that there are none.
	longestWait = 30 * time.Second
	// longestSilence is how long a connection may move nothing. Waiting for changes is no problem of the connection.
	longestSilence = longestWait + 60*time.Second
)

// limits keep single answers small. An answer has at least one document, however large that is. requestBytes is far more than
// a backup ever sends.
type limits struct {
	requestBytes      int64
	rememberedChanges int
	listNames         int
	listTime          time.Duration
	answerDocuments   int
	answerBytes       int
}

// Server lets backups copy a database. The database can be used as usual meanwhile, and its writes never wait for a backup.
type Server struct {
	database *opendivdb.Database
	source   *opendivdb.Source
	// advance raises the counter of the database, see opendivdb.Source.
	advance func() (opendivdb.Position, error)
	tls     *tls.Config
	limits  limits
	running atomic.Bool
}

// NewServer returns a Server for the database. Backups need the same key, which must have at least 26 characters and should be
// random. The first call for a database creates a small file in its folder that identifies it. NewServer returns
// opendivdb.ErrReplica for the database of a backup, and opendivdb.ErrIdentity if the file is damaged.
func NewServer(database *opendivdb.Database, key string) (*Server, error) {
	config, err := serverTLS(key)
	if err != nil {
		return nil, fmt.Errorf("creating replication server: %w", err)
	}
	source, err := database.Source()
	if err != nil {
		return nil, fmt.Errorf("creating replication server: %w", err)
	}
	return &Server{
		database: database,
		source:   source,
		advance:  source.Advance,
		tls:      config,
		limits: limits{
			requestBytes:      16 << 20,
			rememberedChanges: 100_000,
			listNames:         10_000,
			listTime:          500 * time.Millisecond,
			answerDocuments:   1000,
			answerBytes:       8 << 20,
		},
	}, nil
}

// ListenAndServe answers backups at a TCP address such as ":7400" until ctx ends, and returns nil then. It returns an error
// straight away if it cannot use the address. Everything that it started has ended when it returns.
func (s *Server) ListenAndServe(ctx context.Context, address string) error {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("replication server: %w", err)
	}
	return s.serve(ctx, listener)
}

var errRunning = errors.New("replication: this is running already")

// serve closes the listener.
func (s *Server) serve(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	if !s.running.CompareAndSwap(false, true) {
		return errRunning
	}
	defer s.running.Store(false)
	ctx, cancel := context.WithCancel(ctx)

	session := &session{Server: s, id: rand.Text(), changeLog: newChangeLog(s.limits.rememberedChanges)}
	changes := s.database.WatchChanges()
	var started sync.WaitGroup // the goroutine below and all connections
	started.Go(func() {
		defer changes.Stop()
		for {
			names, err := changes.Next(ctx)
			if err != nil {
				return // ctx has ended.
			}
			session.changeLog.add(names)
		}
	})

	web := &http.Server{
		Handler:           session.handler(),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: longestSilence,
		// Strangers can connect as often as they like, and a library does not print.
		ErrorLog: log.New(io.Discard, "", 0),
		ConnState: func(_ net.Conn, state http.ConnState) {
			switch state {
			case http.StateNew:
				started.Add(1)
			case http.StateClosed:
				started.Done()
			}
		},
	}
	stopClosing := context.AfterFunc(ctx, func() { web.Close() })
	err := web.Serve(tls.NewListener(watchedListener{Listener: listener, ctx: ctx, limit: longestSilence}, s.tls))
	ended := ctx.Err() != nil
	stopClosing()
	cancel()
	web.Close()
	started.Wait()
	if ended {
		return nil
	}
	return fmt.Errorf("replication server: %w", err)
}
