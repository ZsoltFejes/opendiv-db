package replication

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
)

// arrivals finds out from the requests of all backups which changes have arrived, during one run of a Server. It is safe for
// concurrent use.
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
	// connected says that there was any backup, and complete that there was one with every document up to a number.
	connected, complete bool
	// stored is the highest number up to which a single backup has stored everything.
	stored uint64
	// hasUnknown says that a backup asked with a number that is not known.
	hasUnknown bool
	// news is closed and replaced when something above changes for those who wait.
	news chan struct{}
}

// askingBackup is what is known about the backup at the other end of a connection. The mutex of arrivals protects it.
type askingBackup struct {
	// compares says that it began to compare on this connection, and that its number was known since.
	compares bool
	// complete says that it has every document up to the number with which it asks.
	complete bool
}

func newArrivals() *arrivals {
	return &arrivals{news: make(chan struct{})}
}

type askingBackupKey struct{}

// withAskingBackup prepares the context for all requests of a connection. No two backups share one.
func withAskingBackup(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, askingBackupKey{}, &askingBackup{})
}

func askingBackupOf(ctx context.Context) *askingBackup {
	return ctx.Value(askingBackupKey{}).(*askingBackup)
}

func (a *arrivals) tell() {
	close(a.news)
	a.news = make(chan struct{})
}

// connect is called when a backup connects.
func (a *arrivals) connect() {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if !a.connected {
		a.connected = true
		a.tell()
	}
}

// compare is called for each request that backups send only for a comparison.
func (a *arrivals) compare(backup *askingBackup) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	backup.compares = true
}

// ask is called when a backup asks for the changes after a number that is known. waits says that it lets the server wait.
func (a *arrivals) ask(backup *askingBackup, number uint64, waits bool) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if waits && (backup.compares || !a.hasUnknown) {
		backup.complete = true
	}
	if backup.complete && (!a.complete || number > a.stored) {
		a.complete, a.stored = true, number
		a.tell()
	}
}

// startOver is called before a backup is told that its number is not known, so that it has to compare.
func (a *arrivals) startOver(backup *askingBackup) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.hasUnknown = true
	*backup = askingBackup{}
}

var errServerEnded = errors.New("the server ended")

// wait waits until a backup has stored everything up to a number, or until ended is closed because the server ends.
func (a *arrivals) wait(ctx context.Context, ended <-chan struct{}, number uint64) error {
	for {
		missing, news := a.missing(number)
		if missing == "" {
			return nil
		}
		select {
		case <-news:
		case <-ended:
			return fmt.Errorf("%s: %w", missing, errServerEnded)
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", missing, ctx.Err())
		}
	}
}

// missing says what is missing until a backup has stored everything up to a number, or nothing if one has. news is closed when
// that can have changed.
func (a *arrivals) missing(number uint64) (missing string, news <-chan struct{}) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	switch {
	case !a.connected:
		return "no backup has connected since the server started", a.news
	case !a.complete:
		return "no backup has compared all documents since the server started", a.news
	case a.stored < number:
		return "no backup has stored the latest changes", a.news
	}
	return "", nil
}
