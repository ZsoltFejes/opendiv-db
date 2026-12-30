package replication

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const (
	// shortestPause is the time before the first new attempt after a problem. It doubles with each attempt up to longestPause.
	shortestPause = time.Second
	longestPause  = time.Minute
	// longestDial is how long connecting may take.
	longestDial = 30 * time.Second
	// longestReading is how long a comparison reads documents of the backup before changes are copied again.
	longestReading = 500 * time.Millisecond
)

// Backup keeps a copy of a database that a Server offers. The copy can be read at any time. Only the Backup changes it.
//
// It deletes, restores and removes collections when the main copy does. It removes the files of a collection only if it heard of the
// deletion before the time for restoring was over. If the main copy only misses a collection, the Backup keeps its copy and reports
// ErrCollectionMissing.
type Backup struct {
	replica  *opendivdb.Replica
	address  string
	tls      *tls.Config
	dial     dialFunc
	readTime time.Duration
	running  atomic.Bool
	board    statusBoard
}

// OpenBackup returns a Backup that follows the Server at a TCP address such as "main.example:7400". Both need the same key.
// The folder in config must be new or have been used for a backup before. Its encryption key can differ from that of the main
// copy. Nothing is copied until Run is called. Close must be called when the Backup is no longer needed.
func OpenBackup(config opendivdb.Config, address, key string) (*Backup, error) {
	encryption, err := clientTLS(key)
	if err != nil {
		return nil, fmt.Errorf("opening backup: %w", err)
	}
	if _, _, err := net.SplitHostPort(address); err != nil {
		return nil, fmt.Errorf("opening backup: %w", err)
	}
	replica, err := opendivdb.OpenReplica(config)
	if err != nil {
		return nil, fmt.Errorf("opening backup: %w", err)
	}
	return &Backup{
		replica:  replica,
		address:  address,
		tls:      encryption,
		dial:     (&net.Dialer{Timeout: longestDial}).DialContext,
		readTime: longestReading,
		board:    statusBoard{notCopied: make(map[subject]report)},
	}, nil
}

// Database returns the copy for reading. Its methods that change documents return opendivdb.ErrReadOnly.
func (b *Backup) Database() *opendivdb.Database {
	return b.replica.Database()
}

// Close closes the copy, so that others can use its folder. End Run before. Otherwise, Run notices it within about a minute and
// returns opendivdb.ErrClosed.
func (b *Backup) Close() error {
	return b.replica.Close()
}

// Status returns the current status. It can be called at any time.
func (b *Backup) Status() Status {
	return b.board.status()
}

// Run follows the main copy until ctx ends, and returns nil then. While something does not work, for example because the main
// copy cannot be reached, it reports that in Status and keeps trying. It gives up and returns an error only if trying again
// cannot help: ErrSafetyStop if the main copy is another database than before or was restored to an earlier state,
// opendivdb.ErrOutdated if the main copy has not answered for more than 30 days, and opendivdb.ErrIdentity if the folder is no
// longer that of this backup. Nothing in the backup is changed then. After Close, it returns opendivdb.ErrClosed.
func (b *Backup) Run(ctx context.Context) error {
	if !b.running.CompareAndSwap(false, true) {
		return errRunning
	}
	defer b.running.Store(false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // This closes the connection.

	// If this fails, the backup counts as outdated up to an hour earlier.
	defer func() { _ = b.replica.SaveContact() }()

	follower := &follower{Backup: b, client: newClient(ctx, b.address, b.tls, b.dial), pause: shortestPause}
	follower.client.noteContact = b.replica.NoteContact
	for {
		err := follower.follow(ctx)
		b.board.setConnected(false)
		if endsRun(err) {
			b.board.setProblem(err)
			return fmt.Errorf("following the main copy: %w", err)
		}
		if ctx.Err() != nil {
			return nil
		}
		b.board.setProblem(err)
		pause := follower.pause
		follower.pause = min(2*pause, longestPause)
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return nil
		}
	}
}

// endsRun reports whether trying again cannot help.
func endsRun(err error) bool {
	for _, final := range []error{ErrSafetyStop, opendivdb.ErrOutdated, opendivdb.ErrIdentity, opendivdb.ErrClosed} {
		if errors.Is(err, final) {
			return true
		}
	}
	return false
}
