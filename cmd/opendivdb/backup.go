package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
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

// backup follows the main copy until ctx ends. Its last line has the number of documents that could not be copied, and the lines
// before name them, or the first 100 if there are more. If the program is killed, that line is missing, and nobody knows whether
// the log names all.
func backup(ctx context.Context, options backupOptions, log *slog.Logger) error {
	log.Info("starting the backup", "version", version, "main", options.mainAddress)
	for _, warning := range options.warnings {
		log.Warn(warning)
	}
	opened, err := replication.OpenBackup(options.database(), options.mainAddress, options.key())
	if err != nil {
		return copyingProblem("the backup", err)
	}

	ended := make(chan struct{})
	var watching sync.WaitGroup
	written := newStatusLog(log, time.Now())
	watching.Go(func() { written.follow(opened.Status, ended) })
	err = opened.Run(ctx)
	close(ended)
	watching.Wait()

	if errors.Is(err, replication.ErrSafetyStop) {
		err = fmt.Errorf(`%w. For opendivdb.Promote, use the command "opendivdb promote"`, err)
	}
	if err != nil {
		err = fmt.Errorf("the backup gave up: %w", err)
		logStop(log, err, "not_copied", written.notCopiedAtEnd())
		return err
	}
	logStop(log, context.Cause(ctx), "not_copied", written.notCopiedAtEnd())
	return nil
}

// copyingProblem explains an error of replication.OpenBackup or replication.NewServer. What does not come from the folder is a
// problem of the key, which part needs.
func copyingProblem(part string, err error) error {
	_, isFromDisk := errors.AsType[*fs.PathError](err)
	for _, ofFolder := range []error{opendivdb.ErrWrongKey, opendivdb.ErrReplica, opendivdb.ErrNotReplica, opendivdb.ErrIdentity} {
		isFromDisk = isFromDisk || errors.Is(err, ofFolder)
	}
	if isFromDisk {
		return folderProblem(err)
	}
	return fmt.Errorf("%s, with the key from %s: %w", part, backupKeySource.origin(), err)
}
