package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

const (
	// longestRequestWait is how much of stoppingTime the server for clients gets at most. It gives requests 5 seconds, and net/http can need half
	// a second more to cut them off. If the server has not ended after that, all its connections are closed, and something in the database
	// keeps it, for example a disk that does not answer.
	longestRequestWait = 6 * time.Second
	// longestBackupWait is how much of stoppingTime the backup gets at most.
	longestBackupWait = 4 * time.Second
	// refusedInterval is the time between two lines about refused connections. Strangers decide how many there are.
	refusedInterval = time.Minute
)

func serveCommand(file string, _ io.Writer) error {
	ctx, release := untilSignal()
	defer release()
	loaded, err := loadSettings(file)
	if err != nil {
		return err
	}
	options, err := loaded.forServe(os.LookupEnv)
	if err != nil {
		return err
	}
	return serve(ctx, options, newLog())
}

// serve offers a database until ctx ends.
func serve(ctx context.Context, options serveOptions, log *slog.Logger) error {
	log.Info("starting the database", "version", version)
	for _, warning := range options.warnings {
		log.Warn(warning)
	}
	if options.selfSignedFile != "" {
		log.Info("clients need this file to trust the server, as their CA file", "certificate", options.selfSignedFile)
	}
	clock := newStopClock(ctx)
	started, err := openServers(ctx, options, log)
	if ctx.Err() != nil {
		err := started.close(clock)
		logStop(log, context.Cause(ctx))
		return err
	}
	if err != nil {
		_ = started.close(clock) // It is in the log.
		return err
	}
	return started.serve(ctx)
}

// servers are a database, the server for clients and the one for backups. backups and its listener are nil if there are none.
type servers struct {
	database       databaseFolder
	clients        *server.Server
	clientListener net.Listener
	backups        *replication.Server
	backupListener net.Listener
	log            *slog.Logger
}

// openServers opens the database and both ports, so that an occupied one is noticed before anybody can connect. If it returns
// an error, the database and the listeners that it opened are still open.
func openServers(ctx context.Context, options serveOptions, log *slog.Logger) (servers, error) {
	opened := servers{log: log}
	databaseConfig := options.database()
	path := filepath.Clean(databaseConfig.Path)
	databaseConfig.CollectionChanged = logDeletions(log, path)
	database, err := opendivdb.Open(databaseConfig)
	if err != nil {
		return opened, folderProblem(err)
	}
	opened.database = databaseFolder{Closer: database, path: path}
	if err := opened.database.logUnusable(database, log); err != nil {
		return opened, err
	}
	config := options.server()
	config.Log = log
	if opened.clients, err = server.New(database, config); err != nil {
		return opened, fmt.Errorf("the server for clients, with the password from %s: %w", passwordSource.origin(), err)
	}
	if options.backupAddress != "" {
		if opened.backups, err = replication.NewServer(database, options.backupKey()); err != nil {
			return opened, copyingProblem("the server for backups", err)
		}
	}
	if opened.clientListener, err = listen(ctx, "address", options.address); err != nil {
		return opened, err
	}
	if opened.backups != nil {
		opened.backupListener, err = listen(ctx, "backup.listen", options.backupAddress)
	}
	return opened, err
}

func listen(ctx context.Context, setting, address string) (net.Listener, error) {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", address)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", setting, err)
	}
	return listener, nil
}

// close closes everything that was opened for servers that do not serve. Its error is a loggedError.
func (s servers) close(clock *stopClock) error {
	for _, listener := range []net.Listener{s.clientListener, s.backupListener} {
		if listener != nil {
			listener.Close()
		}
	}
	if s.database.Closer == nil {
		return nil
	}
	return s.database.close(clock.left(), s.log)
}

// serve runs both servers until ctx ends or one of them fails, and then ends both. The order protects the last changes: only when
// the server for clients has returned, nobody can write any more. Then a backup can still fetch what it does not have, and the
// server for backups ends after that. The database is closed last, because both servers need it.
//
// If the server for clients fails, a backup gets the same time, because the program ends then too, and this system may not come
// back.
//
// All of it ends within stoppingTime, also if the disk does not answer. A server that has not ended then can do no harm: its connections are
// closed, so it confirms nothing any more, and the database is not closed under it.
//
// The error is a loggedError.
func (s servers) serve(ctx context.Context) error {
	serving, stopServing := context.WithCancelCause(ctx)
	defer stopServing(nil)
	clock := newStopClock(serving)
	stopping := make(chan struct{})
	context.AfterFunc(serving, func() {
		defer close(stopping)
		logStop(s.log, context.Cause(serving))
	})

	// This context does not end with ctx.
	backingUp, stopBackingUp := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackingUp()
	var backups *part
	var refusedLogged sync.WaitGroup
	if s.backups != nil {
		refusedLogged.Go(func() { s.logRefused(serving) })
		s.log.Info("backups can connect", "address", s.backupListener.Addr().String())
		backups = startPart(func() error {
			err := s.backups.Serve(backingUp, s.backupListener)
			if err != nil {
				err = fmt.Errorf("the server for backups failed: %w", err)
				stopServing(err)
			}
			return err
		})
	}
	clients := startPart(func() error {
		err := s.clients.Serve(serving, s.clientListener)
		if err != nil {
			err = fmt.Errorf("the server for clients failed: %w", err)
		}
		stopServing(err)
		return err
	})

	<-stopping
	refusedLogged.Wait()
	requestsEnded := clients.endsWithin(longestRequestWait - (stoppingTime - clock.left()))
	parts, logBackup := []*part{clients}, func() {}
	if s.backups != nil {
		logBackup = s.waitForBackup(min(longestBackupWait, clock.left()-shortestClose), requestsEnded)
		parts = append(parts, backups)
	}
	stopBackingUp()
	err := s.database.close(clock.left(), s.log, parts...)
	for _, ended := range parts {
		if !ended.endsWithin(0) || ended.err == nil {
			continue
		}
		if ended.err != context.Cause(serving) { // That one is in the log as the reason for stopping.
			s.log.Error("something else failed while the program stopped", "reason", ended.err)
		}
		err = loggedError{errors.Join(ended.err, err)}
	}
	logBackup() // People look for this line at the end of the log, so nothing can follow it.
	return err
}

// logRefused writes a line when the server for backups has refused connections since the last one, until ctx ends.
func (s servers) logRefused(ctx context.Context) {
	ticker := time.NewTicker(refusedInterval)
	defer ticker.Stop()
	var logged int64
	for ended := false; !ended; {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			ended = true
		}
		if count, address := s.backups.Refused(); count > logged {
			s.log.Warn("closed connections to the server for backups, because they did not prove that they have the key, or were too many",
				"count", count-logged, "latest_address", address)
			logged = count
		}
	}
}

var errRequestsHang = errors.New("requests of clients have not ended in time")

// waitForBackup returns a function that writes into the log whether a backup has everything. That claims no more than the server
// knows: without an answer, the backup can have everything nevertheless, and with one, documents can be missing that could not be read
// or stored. Only the backup knows those, and only when it has ended in the right way, its log certainly names them. While requests have not
// ended, they can still change something, so nobody can say that the backup has everything.
func (s servers) waitForBackup(limit time.Duration, requestsEnded bool) (logResult func()) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	started := time.Now()
	err := s.backups.WaitForBackup(ctx)
	if err == nil && !requestsEnded {
		err = errRequestsHang
	}
	if err != nil {
		waited := time.Since(started).Round(time.Millisecond)
		return func() {
			s.log.Warn("could not confirm that a backup has every change", "waited", waited, "reason", err)
		}
	}
	return func() {
		s.log.Info("a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not")
	}
}
