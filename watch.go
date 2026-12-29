package opendivdb

import (
	"context"
	"maps"
	"slices"
	"sync"
)

// DocumentName identifies a document of a database. Without an ID, it stands for the whole collection, see Changes.Next.
type DocumentName struct {
	Collection, ID string
}

// Changes collects all documents that are written or deleted, and collections that arrive. It is safe for concurrent use.
type Changes struct {
	repository *repository
	// changed holds a value if there may be names that Next has not returned.
	changed  chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once

	mutex sync.Mutex
	// names are the documents that changed since the last call of Next.
	names map[DocumentName]struct{}
	// added counts all changes so far, taken those that a call of Next took, and finished those that were taken before the latest
	// call of Next began.
	added, taken, finished uint64
	// progress is closed and replaced when finished grows.
	progress chan struct{}
}

// WatchChanges starts to collect changed documents. Writing never waits for the caller of Next, but the changes need memory
// until Next returns them. Stop must be called when they are no longer needed.
//
// A change can be returned before it is on the drive, also with Config.FlushWrites. If the write then returns an error, the change can be
// gone after a power failure.
func (d *Database) WatchChanges() *Changes {
	changes := &Changes{
		repository: d.repository,
		changed:    make(chan struct{}, 1),
		stopped:    make(chan struct{}),
		names:      make(map[DocumentName]struct{}),
		progress:   make(chan struct{}),
	}
	d.repository.changes.watch(changes)
	return changes
}

func (c *Changes) add(name DocumentName) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.names[name] = struct{}{}
	c.added++
	setFlag(c.changed)
}

func (c *Changes) take() map[DocumentName]struct{} {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	names := c.names
	c.names = make(map[DocumentName]struct{})
	c.taken = c.added
	return names
}

// finish notes that whoever calls Next again has dealt with everything that it returned before.
func (c *Changes) finish() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.finished == c.taken {
		return
	}
	c.finished = c.taken
	close(c.progress)
	c.progress = make(chan struct{})
}

func (c *Changes) counted() (added, finished uint64, progress <-chan struct{}) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.added, c.finished, c.progress
}

// Next waits until there are changes and returns the names of the documents, each once and in no particular order. Whoever reads a document
// afterwards gets this change or a later one, and ErrNotFound if it was deleted. A call of Delete counts as a change even if there was no such
// document.
//
// A name without an ID says that a collection, or a part of it, can be used now and could not before, for example because its volume was not
// there, or because Replica.Settle ended a damage. Nobody announced the documents in it, so each of them can be new or different. A collection
// that a write created is not announced.
//
// Next returns the error of ctx when ctx ends, ErrSubscriptionClosed after Stop, and ErrClosed after the database was closed.
func (c *Changes) Next(ctx context.Context) ([]DocumentName, error) {
	c.finish()
	for {
		if err := c.ended(ctx); err != nil {
			return nil, err
		}
		select {
		case <-c.changed:
			if names := c.take(); len(names) > 0 {
				return slices.Collect(maps.Keys(names)), nil
			}
		case <-c.stopped:
		case <-c.repository.lifetime.ended:
		case <-ctx.Done():
		}
	}
}

// ended returns the reason why nobody must wait any longer, or nil.
func (c *Changes) ended(ctx context.Context) error {
	select {
	case <-c.stopped:
		return ErrSubscriptionClosed
	default:
	}
	if err := c.repository.lifetime.check(); err != nil {
		return err
	}
	return ctx.Err()
}

// Drained waits until Next has returned every change made so far and was called again. If one goroutine calls Next in a loop, it
// has then dealt with all of them. If several do, others can still be busy with what they got.
//
// A change was made so far if the Write or Delete had returned before Drained was called. Drained does not wait for later ones.
// Any call of Next counts as called again, also one that returns an error.
//
// Drained returns the error of ctx when ctx ends before that, ErrSubscriptionClosed after Stop, and ErrClosed after the database was closed.
func (c *Changes) Drained(ctx context.Context) error {
	// If Stop was called before this, changes can be missing in the count.
	wanted, finished, progress := c.counted()
	if err := c.ended(context.WithoutCancel(ctx)); err != nil {
		return err
	}
	for finished < wanted {
		if err := c.ended(ctx); err != nil {
			return err
		}
		select {
		case <-progress:
		case <-c.stopped:
		case <-c.repository.lifetime.ended:
		case <-ctx.Done():
		}
		_, finished, progress = c.counted()
	}
	return nil
}

// Stop ends collecting and every waiting call of Next and Drained. It can be called more than once.
func (c *Changes) Stop() {
	c.stopOnce.Do(func() {
		// In the other order, a change in between would be missing without a sign, and Drained could say that nothing is.
		close(c.stopped)
		c.repository.changes.unwatch(c)
	})
}
