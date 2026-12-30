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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const (
	// longestWait is how long the server waits for changes before it answers that there are none.
	longestWait = 30 * time.Second
	// longestSilence is how long a connection may move nothing. Waiting for changes is no problem of the connection.
	longestSilence = longestWait + 60*time.Second
	// longestGreeting is how long the other side has for proving that it has the key, and for each beginning of a request.
	longestGreeting = 30 * time.Second
	// lookInterval is the time between two looks for collections that arrived.
	lookInterval = 10 * time.Second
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
	// strangers and backups are how many connections can be open at the same time, see admission.
	strangers, backups int
}

// Server lets backups copy a database. The database can be used as usual meanwhile, and its writes never wait for
// the network.
type Server struct {
	database *opendivdb.Database
	source   *opendivdb.Source
	// advance raises the counter of the database, see opendivdb.Source.
	advance func() (opendivdb.Position, error)
	tls     *tls.Config
	limits  limits
	// refusals are of all runs together.
	refusals refusals
	running  atomic.Bool
	// current is the session while the server runs, and nil otherwise.
	current atomic.Pointer[session]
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
			requestBytes:      2 << 20,
			rememberedChanges: 100_000,
			listNames:         10_000,
			listTime:          500 * time.Millisecond,
			answerDocuments:   1000,
			answerBytes:       8 << 20,
			strangers:         100,
			backups:           100,
		},
	}, nil
}

// ListenAndServe answers backups at a TCP address such as ":7400" until ctx ends, and returns nil then. It returns an error
// straight away if it cannot use the address. Everything that it started has ended when it returns, so it does not return while the
// disk does not answer.
func (s *Server) ListenAndServe(ctx context.Context, address string) error {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", address)
	if ctx.Err() != nil && err != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("replication server: %w", err)
	}
	return s.Serve(ctx, listener)
}

var errNotServing = errors.New("the server does not run")

// WaitForBackup waits until a connected backup has stored every change made so far. Call it before the main copy stops for
// good, while ListenAndServe or Serve still runs, so that the backup can take its place without losing anything.
//
// A change was made so far if the Write or Delete had returned before WaitForBackup was called. That collections were deleted, restored or
// removed for ever is a change too. Others can go on writing: if a document is written again meanwhile, the backup has this version or a later
// one, or none if it was deleted in between. Other later changes are not waited for.
//
// Documents of a deleted collection are not waited for. If the backup was behind, what was written shortly before the deletion may never have
// been copied, and is missing if somebody restores the collection after Promote.
//
// A backup counts only after it has compared all documents once since the server started, and once more if it was too slow for
// all changes or if a collection can be used that could not before, because only then nothing from before is missing. It counts
// until its connection is closed. If the network is cut without a sign, the server closes it only after up to two minutes.
//
// One backup that has everything is enough, and WaitForBackup does not say which one it is. If there are several, stop all
// except the one that takes over before. Its Status reports documents that cannot be copied. They do not keep WaitForBackup
// from returning nil.
//
// It returns an error at once if the server does not run, as soon as the server ends, and at the latest when ctx ends. An error
// means that nobody confirmed the changes, and says why. The backup can have them nevertheless.
func (s *Server) WaitForBackup(ctx context.Context) error {
	err := errNotServing
	if session := s.current.Load(); session != nil {
		err = session.waitForBackup(ctx)
	}
	if err != nil {
		return fmt.Errorf("waiting for the backup: %w", err)
	}
	return nil
}

var errRunning = errors.New("replication: this is running already")

// Serve does the same as ListenAndServe with a listener, which it closes. The listener must not encrypt anything itself.
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	if !s.running.CompareAndSwap(false, true) {
		return errRunning
	}
	defer s.running.Store(false)
	ctx, cancel := context.WithCancel(ctx)

	changes := s.database.WatchChanges()
	session := &session{
		Server:    s,
		id:        rand.Text(),
		ended:     ctx.Done(),
		collected: changes,
		changeLog: newChangeLog(s.limits.rememberedChanges),
		arrivals:  newArrivals(),
		looks:     make(chan chan struct{}),
	}
	s.current.Store(session)
	defer s.current.Store(nil)
	var started sync.WaitGroup // the goroutines below and all connections
	started.Go(func() {
		defer changes.Stop()
		for {
			changed, err := changes.Next(ctx)
			if err != nil {
				// If the database was closed, every answer is an error now. WaitForBackup can find out why until the server ends.
				<-ctx.Done()
				return
			}
			session.changeLog.add(changed)
		}
	})

	started.Go(func() { session.lookForCollections(ctx) })

	admission := &admission{
		ctx:          ctx,
		maxStrangers: s.limits.strangers,
		maxBackups:   s.limits.backups,
		refusals:     &s.refusals,
		backups:      make(map[net.Conn]struct{}),
	}
	web := &http.Server{
		Handler:           session.handler(),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ConnContext:       session.arrivals.open,
		ReadHeaderTimeout: longestGreeting,
		// Strangers can connect as often as they like, and a library does not print.
		ErrorLog: log.New(io.Discard, "", 0),
		ConnState: func(connection net.Conn, state http.ConnState) {
			if state == http.StateNew {
				started.Add(1)
			}
			admission.follow(connection, state)
			if state == http.StateClosed {
				session.arrivals.close(connection)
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

// Refused returns how many connections the server has closed or lost since NewServer because the other side did not prove that
// it has the key, or because there were too many, and the address of the latest one. A connection on which nothing arrived
// counts only if it was kept open, because it can be a check whether the server is there. A backup with another key counts too.
func (s *Server) Refused() (count int64, latestAddress string) {
	return s.refusals.all()
}
