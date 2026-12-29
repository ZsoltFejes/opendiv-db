package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

const (
	// stoppingTime is for the requests in progress and the backup together. Whatever stops the program, for example Docker, must
	// give it 10 seconds before it kills it.
	stoppingTime = 9 * time.Second
	// longestBackupWait is how much of it the backup gets at most.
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
	started, err := openServers(ctx, options, log)
	if ctx.Err() != nil {
		started.close()
		logStop(log, context.Cause(ctx))
		return nil
	}
	if err != nil {
		started.close()
		return err
	}
	return started.serve(ctx)
}

// servers are the server for clients and the one for backups. backups and its listener are nil if there are none.
type servers struct {
	clients        *server.Server
	clientListener net.Listener
	backups        *replication.Server
	backupListener net.Listener
	log            *slog.Logger
}

// openServers opens the database and both ports, so that an occupied one is noticed before anybody can connect. If it returns
// an error, the listeners that it opened are still open.
func openServers(ctx context.Context, options serveOptions, log *slog.Logger) (servers, error) {
	opened := servers{log: log}
	database, err := opendivdb.Open(options.database())
	if err != nil {
		return opened, folderProblem(err)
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

// close closes the listeners of servers that do not serve.
func (s servers) close() {
	for _, listener := range []net.Listener{s.clientListener, s.backupListener} {
		if listener != nil {
			listener.Close()
		}
	}
}

// serve runs both servers until ctx ends or one of them fails, and then ends both. The order protects the last changes: only when
// the server for clients has returned, nobody can write any more. Then a backup can still fetch what it does not have, and the
// server for backups ends last.
//
// If the server for clients fails, a backup gets the same time, because the program ends then too, and this system may not come
// back.
func (s servers) serve(ctx context.Context) error {
	serving, stopServing := context.WithCancelCause(ctx)
	defer stopServing(nil)
	stopping := make(chan time.Time, 1)
	context.AfterFunc(serving, func() {
		began := time.Now()
		logStop(s.log, context.Cause(serving))
		stopping <- began
	})

	// This context does not end with ctx.
	backingUp, stopBackingUp := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackingUp()
	backupsEnded := make(chan error, 1)
	var refusedLogged sync.WaitGroup
	if s.backups != nil {
		refusedLogged.Go(func() { s.logRefused(serving) })
		s.log.Info("backups can connect", "address", s.backupListener.Addr().String())
		go func() {
			err := s.backups.Serve(backingUp, s.backupListener)
			if err != nil {
				err = fmt.Errorf("the server for backups failed: %w", err)
				stopServing(err)
			}
			backupsEnded <- err
		}()
	} else {
		backupsEnded <- nil
	}

	err := s.clients.Serve(serving, s.clientListener)
	if err != nil {
		err = fmt.Errorf("the server for clients failed: %w", err)
	}
	stopServing(err)
	began := <-stopping
	refusedLogged.Wait() // The line about the backup must be the last one.
	if s.backups != nil {
		s.waitForBackup(min(longestBackupWait, stoppingTime-time.Since(began)))
	}
	stopBackingUp()
	return errors.Join(err, <-backupsEnded)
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

// waitForBackup writes into the log whether a backup has everything. It claims no more than the server knows: without an answer,
// the backup can have everything nevertheless, and with one, documents can be missing that could not be read or stored. Only the
// backup knows those, and only when it has ended in the right way, its log certainly names them.
func (s servers) waitForBackup(limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	started := time.Now()
	if err := s.backups.WaitForBackup(ctx); err != nil {
		s.log.Warn("could not confirm that a backup has every change", "waited", time.Since(started).Round(time.Millisecond), "reason", err)
		return
	}
	s.log.Info("a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not")
}
