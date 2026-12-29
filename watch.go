package opendivdb

import (
	"context"
	"sync"
)

// DocumentName identifies a document of a database.
type DocumentName struct {
	Collection, ID string
}

// Change is a document that was written or deleted. Deleted says that the last thing that happened to it was a call of Delete,
// so a document that is missing although Deleted is false was lost in another way. If goroutines write and delete the same
// document at the same time, or name its collection in different ways, Deleted can also be false after a call of Delete.
type Change struct {
	DocumentName
	Deleted bool
}

// Changes collects all documents that are written or deleted. It is safe for concurrent use.
type Changes struct {
	repository *repository
	// changed holds a value if there may be names that Next has not returned.
	changed  chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once

	mutex sync.Mutex
	// deleted has the changes since the last call of Next, with the names as they are and not by their keys, because documents
	// with similar names can both have changed.
	deleted map[DocumentName]bool
	// added counts all changes so far, taken those that a call of Next took, and finished those that were taken before the latest
	// call of Next began.
	added, taken, finished uint64
	// progress is closed and replaced when finished grows.
	progress chan struct{}
}

// WatchChanges starts to collect changed documents. Writing never waits for the caller of Next, but the changes need memory
// until Next returns them. Stop must be called when they are no longer needed.
func (d *Database) WatchChanges() *Changes {
	changes := &Changes{
		repository: d.repository,
		changed:    make(chan struct{}, 1),
		stopped:    make(chan struct{}),
		deleted:    make(map[DocumentName]bool),
		progress:   make(chan struct{}),
	}
	d.repository.changes.watch(changes)
	return changes
}

func (c *Changes) add(change Change) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.deleted[change.DocumentName] = change.Deleted
	c.added++
	setFlag(c.changed)
}

func (c *Changes) take() map[DocumentName]bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	deleted := c.deleted
	c.deleted = make(map[DocumentName]bool)
	c.taken = c.added
	return deleted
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

// Next waits until there are changes and returns them, each document once and in no particular order.
// Whoever reads a document afterwards gets this change or a later one. Collections have the names of their folders, which can
// differ from the name used for writing in letter case or in how Unicode builds the letters. If the folder is missing, the
// collection has the name used for writing.
//
// Next returns the error of ctx when ctx ends, and ErrSubscriptionClosed after Stop.
func (c *Changes) Next(ctx context.Context) ([]Change, error) {
	c.finish()
	for {
		if err := c.ended(ctx); err != nil {
			return nil, err
		}
		select {
		case <-c.changed:
			if deleted := c.take(); len(deleted) > 0 {
				return c.spelledAsFolders(deleted), nil
			}
		case <-c.stopped:
		case <-ctx.Done():
		}
	}
}

func (c *Changes) ended(ctx context.Context) error {
	select {
	case <-c.stopped:
		return ErrSubscriptionClosed
	default:
		return ctx.Err()
	}
}

func (c *Changes) spelledAsFolders(deleted map[DocumentName]bool) []Change {
	folders := make(map[string]string)
	places := make(map[DocumentName]int, len(deleted))
	changes := make([]Change, 0, len(deleted))
	for name, isDeleted := range deleted {
		folder, known := folders[name.Collection]
		if !known {
			var err error
			if folder, err = c.repository.store.FolderName(name.Collection); err != nil {
				folder = name.Collection
			}
			folders[name.Collection] = folder
		}
		name.Collection = folder
		if place, found := places[name]; found {
			changes[place].Deleted = changes[place].Deleted && isDeleted
			continue
		}
		places[name] = len(changes)
		changes = append(changes, Change{DocumentName: name, Deleted: isDeleted})
	}
	return changes
}

// Drained waits until Next has returned every change made so far and was called again. If one goroutine calls Next in a loop, it
// has then dealt with all of them. If several do, others can still be busy with what they got.
//
// A change was made so far if the Write or Delete had returned before Drained was called. Drained does not wait for later ones.
// Any call of Next counts as called again, also one that returns an error.
//
// Drained returns the error of ctx when ctx ends before that, and ErrSubscriptionClosed after Stop.
func (c *Changes) Drained(ctx context.Context) error {
	// If Stop was called before this, changes can be missing in the count.
	wanted, finished, progress := c.counted()
	select {
	case <-c.stopped:
		return ErrSubscriptionClosed
	default:
	}
	for finished < wanted {
		if err := c.ended(ctx); err != nil {
			return err
		}
		select {
		case <-progress:
		case <-c.stopped:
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
