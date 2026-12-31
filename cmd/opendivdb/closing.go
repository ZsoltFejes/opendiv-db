package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// stoppingTime is for everything that serve does after the signal. Whatever stops the program, for example Docker, must give it 10 seconds
// before it kills it.
const stoppingTime = 9 * time.Second

// stopClock counts stoppingTime.
type stopClock struct {
	once  sync.Once
	began time.Time
}

// newStopClock returns a stopClock that starts when ctx ends, or when somebody asks how much time is left.
func newStopClock(ctx context.Context) *stopClock {
	clock := new(stopClock)
	context.AfterFunc(ctx, clock.start)
	return clock
}

func (c *stopClock) start() { c.once.Do(func() { c.began = time.Now() }) }

// left returns how much time the program still has.
func (c *stopClock) left() time.Duration {
	c.start()
	return stoppingTime - time.Since(c.began)
}

// part is something that runs until the program stops. It can take longer than the program has time for, because nothing interrupts a call to a
// disk that does not answer.
type part struct {
	ended chan struct{}
	err   error
}

func startPart(run func() error) *part {
	started := &part{ended: make(chan struct{})}
	go func() {
		defer close(started.ended)
		started.err = run()
	}()
	return started
}

// endsWithin waits until the part has ended, but not longer than limit.
func (p *part) endsWithin(limit time.Duration) bool {
	select {
	case <-p.ended:
		return true
	default:
	}
	select {
	case <-p.ended:
		return true
	case <-time.After(limit):
		return false
	}
}

// loggedError is an error that the log has already, so nothing prints it again.
type loggedError struct{ error }

func (e loggedError) Unwrap() error { return e.error }

// databaseFolder is a database that is open, and where it is.
type databaseFolder struct {
	io.Closer
	path string
}

// close lets other programs use the folder of a database, and leaves nothing to do for the next start. It waits for that until limit at most,
// because whoever ends the program does not wait for long either. The program can then end without it: everything that was confirmed is in the
// files already. Closing begins when all users of the database have ended, and limit is for waiting for them too. The error is a loggedError.
func (d databaseFolder) close(limit time.Duration, log *slog.Logger, users ...*part) error {
	closing := startPart(func() error {
		for _, user := range users {
			<-user.ended
		}
		return d.Close()
	})
	switch {
	case !closing.endsWithin(limit):
		log.Warn("closing the database takes too long, so the program ends before that is done. " +
			"This loses nothing that was confirmed, but the next start can take longer")
	case closing.err != nil:
		reason := d.withoutPath(closing.err)
		log.Error("closing the database failed. Some of the latest changes may not be on the drive", "reason", reason)
		return loggedError{fmt.Errorf("closing the database failed: %w", reason)}
	}
	return nil
}

// withoutPath leaves out where the database is, which is a value from the settings. No error shows those.
func (d databaseFolder) withoutPath(err error) error {
	reason := withoutPath(err)
	if text := reason.Error(); d.path != "" && strings.Contains(text, d.path) {
		return errors.New(strings.ReplaceAll(text, d.path, "database.path"))
	}
	return reason
}

// reasonText is the text of an error of the storage. It leaves out only the paths, so it still says what to do about the error.
func (d databaseFolder) reasonText(err error) string {
	return d.withoutPath(errors.New(textWithoutPaths(err))).Error()
}

// logUnusable names the collections that cannot be used, and the folders that are not used. Otherwise, only clients that ask for them would find
// out.
func (d databaseFolder) logUnusable(database *opendivdb.Database, log *slog.Logger) error {
	collections, err := database.Collections()
	if err != nil {
		return fmt.Errorf("listing the collections: %w", d.withoutPath(err))
	}
	for _, collection := range collections {
		if collection.Err != nil {
			log.Log(context.Background(), levelFor(collection.Err), "a collection cannot be used",
				"collection", collection.Name, "reason", d.reasonText(collection.Err))
		}
	}
	unlisted, err := database.UnlistedFolders()
	if err != nil {
		return fmt.Errorf("listing the other folders: %w", d.withoutPath(err))
	}
	for _, folder := range unlisted {
		log.Warn("a folder is not in the list of the collections, so it is not used", "folder", folder)
	}
	return nil
}

// levelFor returns the level of a line that names a collection that cannot be used because of err. A missing one is an error, because all of its
// files are gone although nobody deleted it, so its documents can be lost.
func levelFor(err error) slog.Level {
	if errors.Is(err, opendivdb.ErrCollectionMissing) {
		return slog.LevelError
	}
	return slog.LevelWarn
}
