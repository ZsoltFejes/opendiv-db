package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

func backupCommand(file string, _ io.Writer) error {
	ctx, release := untilSignal()
	defer release()
	loaded, err := loadSettings(file)
	if err != nil {
		return err
	}
	options, err := loaded.forBackup(os.LookupEnv)
	if err != nil {
		return err
	}
	return backup(ctx, options, newLog())
}

// backup copies the main copy until ctx ends.
func backup(ctx context.Context, options backupOptions, log *slog.Logger) error {
	log.Info("starting the backup", "version", version, "main", options.mainAddress)
	for _, warning := range options.warnings {
		log.Warn(warning)
	}
	clock := newStopClock(ctx)
	opened, err := replication.OpenBackup(options.database(), options.mainAddress, options.key())
	if err != nil {
		return copyingProblem("the backup", err)
	}
	database := databaseFolder{Closer: opened, path: filepath.Clean(options.database().Path)}
	if err := database.logUnusable(opened.Database(), log); err != nil {
		_ = database.close(clock.left(), log) // It is in the log.
		return err
	}
	return following{run: opened.Run, status: opened.Status, database: database, log: log}.follow(ctx)
}

// following is an open backup.
type following struct {
	run      func(ctx context.Context) error
	status   func() replication.Status
	database databaseFolder
	log      *slog.Logger
}

// follow runs the backup until ctx ends, and then stops within stoppingTime, also if the disk does not answer. The last line has the number of
// documents that could not be copied, and the lines before name them, or the first 100 if there are more. If the program is killed, that line is
// missing, and nobody knows whether the log names all. The error is a loggedError.
func (f following) follow(ctx context.Context) error {
	ended := make(chan struct{})
	var watching sync.WaitGroup
	written := newStatusLog(f.log, time.Now())
	watching.Go(func() { written.follow(f.status, ended) })
	clock := newStopClock(ctx)
	copying := startPart(func() error { return f.run(ctx) })
	select {
	case <-copying.ended:
	case <-ctx.Done():
	}
	hasEnded := copying.endsWithin(clock.left() - shortestClose)
	close(ended)
	watching.Wait()
	closeErr := f.database.close(clock.left(), f.log, copying)

	if !hasEnded {
		// Nobody knows what became of the document that it was just storing.
		logStop(f.log, context.Cause(ctx), "not_copied", unknownNumber)
		return closeErr
	}
	err := copying.err
	if errors.Is(err, replication.ErrSafetyStop) {
		err = fmt.Errorf(`%w. For opendivdb.Promote, use the command "opendivdb promote"`, err)
	}
	if err != nil {
		err = fmt.Errorf("the backup gave up: %w", err)
		logStop(f.log, err, "not_copied", written.notCopiedAtEnd())
		return loggedError{errors.Join(err, closeErr)}
	}
	logStop(f.log, context.Cause(ctx), "not_copied", written.notCopiedAtEnd())
	return closeErr
}

// copyingProblem explains an error of replication.OpenBackup or replication.NewServer. What does not come from the folder is a
// problem of the key, which part needs.
func copyingProblem(part string, err error) error {
	_, isFromDisk := errors.AsType[*fs.PathError](err)
	for _, ofFolder := range []error{opendivdb.ErrWrongKey, opendivdb.ErrReplica, opendivdb.ErrNotReplica, opendivdb.ErrIdentity, opendivdb.ErrInUse} {
		isFromDisk = isFromDisk || errors.Is(err, ofFolder)
	}
	if isFromDisk {
		return folderProblem(err)
	}
	return fmt.Errorf("%s, with the key from %s: %w", part, backupKeySource.origin(), err)
}
