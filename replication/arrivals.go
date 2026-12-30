package replication

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
)

// arrivals finds out from the requests of the connected backups which changes have arrived, during one run of a Server. It is
// safe for concurrent use.
//
// A backup asks for the changes after the last one that it has stored. That says nothing about documents from before the
// session, or about changes that it was too slow for. Only a comparison finds those, and meanwhile the backup already follows
// the latest changes. But it lets the server wait for changes only while it does not compare, which shows that it has finished.
//
// There is one exception. After an answer that its number is not known any more, a backup waits for changes for a minute
// before it compares. So after such an answer, it counts only when it has begun to compare. If it connects again in between,
// nobody can tell which backup it is, so this then applies to every backup that connects.
type arrivals struct {
	mutex sync.Mutex
	// backups has an entry for each open connection. What a backup has stored counts only until its connection is closed, because
	// it may never come back, and another one may take its place.
	backups map[net.Conn]*askingBackup
	// hasUnknown says that a backup asked with a number that is not known.
	hasUnknown bool
	// news is closed and replaced when something changes for those who wait.
	news chan struct{}
}

// askingBackup is what is known about the backup at the other end of a connection. The mutex of arrivals protects it.
type askingBackup struct {
	// connected says that it sent a request. Before that, it can be a stranger.
	connected bool
	// compares says that it began to compare on this connection, and that its number was known since.
	compares bool
	// complete says that it has every document up to what is stored, with which it asked last.
	complete bool
	stored   progress
}

// progress says how much of what happens on the main copy a backup has stored: all changes up to a number, and the marks of a revision.
type progress struct {
	changes, marks uint64
}

func (p progress) reaches(wanted progress) bool {
	return p.changes >= wanted.changes && p.marks >= wanted.marks
}

func newArrivals() *arrivals {
	return &arrivals{backups: make(map[net.Conn]*askingBackup), news: make(chan struct{})}
}

type askingBackupKey struct{}

// open returns the context for all requests of a connection. No two backups share one.
func (a *arrivals) open(ctx context.Context, connection net.Conn) context.Context {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	backup := &askingBackup{}
	a.backups[connection] = backup
	return context.WithValue(ctx, askingBackupKey{}, backup)
}

// close is called when a connection is closed.
func (a *arrivals) close(connection net.Conn) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	delete(a.backups, connection)
	a.tell()
}

func askingBackupOf(ctx context.Context) *askingBackup {
	return ctx.Value(askingBackupKey{}).(*askingBackup)
}

func (a *arrivals) tell() {
	close(a.news)
	a.news = make(chan struct{})
}

// connect is called when a backup connects.
func (a *arrivals) connect(backup *askingBackup) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	backup.connected = true
	a.tell()
}

// compare is called for each request that backups send only for a comparison.
func (a *arrivals) compare(backup *askingBackup) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	backup.connected, backup.compares = true, true
	a.tell()
}

// ask is called for each request for changes before it is answered. known says whether its number is known. If not, the backup
// has to compare.
func (a *arrivals) ask(backup *askingBackup, request changesRequest, known bool) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	defer a.tell()
	if !known {
		a.hasUnknown = true
		*backup = askingBackup{connected: true}
		return
	}
	backup.connected, backup.stored = true, progress{changes: request.After, marks: request.Marks}
	if request.Marks == 0 {
		backup.complete = false // What it does because of the marks can need a comparison.
	}
	if request.Wait && (backup.compares || !a.hasUnknown) {
		backup.complete = true
	}
}

var errServerEnded = errors.New("the server ended")

// wait waits until a connected backup has stored everything that is wanted, or until ended is closed because the server ends.
func (a *arrivals) wait(ctx context.Context, ended <-chan struct{}, wanted progress) error {
	for {
		unknown, news := a.unknown(wanted)
		if unknown == "" {
			return nil
		}
		select {
		case <-news:
		case <-ended:
			return fmt.Errorf("%s: %w", unknown, errServerEnded)
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", unknown, ctx.Err())
		}
	}
}

// unknown says what is not known yet about the connected backups, or nothing if one of them has certainly stored everything
// that is wanted. news is closed when that can have changed.
func (a *arrivals) unknown(wanted progress) (unknown string, news <-chan struct{}) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	connected, complete := false, false
	for _, backup := range a.backups {
		if backup.complete && backup.stored.reaches(wanted) {
			return "", nil
		}
		connected = connected || backup.connected
		complete = complete || backup.complete
	}
	switch {
	case !connected:
		return "no backup is connected", a.news
	case !complete:
		return "no connected backup is known to have compared all documents", a.news
	}
	return "no connected backup has confirmed the latest changes", a.news
}
