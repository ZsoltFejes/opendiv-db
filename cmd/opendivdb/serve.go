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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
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
	started, err := openService(ctx, options, log)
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

// service is a database and the server for its clients.
type service struct {
	database       databaseFolder
	clients        *server.Server
	clientListener net.Listener
	log            *slog.Logger
}

// openService opens the database and the port, so that an occupied one is noticed before anybody can connect. If it returns an error, what it
// opened is still open.
func openService(ctx context.Context, options serveOptions, log *slog.Logger) (service, error) {
	opened := service{log: log}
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
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", options.address)
	if err != nil {
		return opened, fmt.Errorf("address: %w", err)
	}
	opened.clientListener = listener
	return opened, nil
}

// close closes everything that was opened for a service that does not serve. Its error is a loggedError.
func (s service) close(clock *stopClock) error {
	if s.clientListener != nil {
		s.clientListener.Close()
	}
	if s.database.Closer == nil {
		return nil
	}
	return s.database.close(clock.left(), s.log)
}

// serve runs the server for clients until ctx ends or the server fails. The database is closed when the server has ended, because the server
// needs it: it gives requests 5 seconds, and net/http can need half a second more to cut them off.
//
// serve waits for both together until stoppingTime is over, and then returns without them. If the server has not ended by then, something in the
// database keeps it, for example a disk that does not answer. Such a server can do no harm: its connections are closed, so it confirms nothing
// any more, and the database is not closed under it.
//
// The error is a loggedError.
func (s service) serve(ctx context.Context) error {
	serving, stopServing := context.WithCancelCause(ctx)
	defer stopServing(nil)
	clock := newStopClock(serving)
	stopping := make(chan struct{})
	context.AfterFunc(serving, func() {
		defer close(stopping)
		logStop(s.log, context.Cause(serving))
	})

	clients := startPart(func() error {
		err := s.clients.Serve(serving, s.clientListener)
		if err != nil {
			err = fmt.Errorf("the server for clients failed: %w", err)
		}
		stopServing(err)
		return err
	})

	<-stopping
	err := s.database.close(clock.left(), s.log, clients)
	if !clients.endsWithin(0) || clients.err == nil {
		return err
	}
	if clients.err != context.Cause(serving) { // That one is in the log as the reason for stopping.
		s.log.Error("something else failed while the program stopped", "reason", clients.err)
	}
	return loggedError{errors.Join(clients.err, err)}
}
