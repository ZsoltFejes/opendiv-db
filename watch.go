package opendivdb

import (
	"context"
	"sync"
)

// DocumentName identifies a document of a database.
type DocumentName struct {
	Collection, ID string
}

// Changes collects the names of all documents that are written or deleted. It is safe for concurrent use.
type Changes struct {
	repository *repository
	// changed holds a value if there may be names that Next has not returned.
	changed  chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once

	mutex sync.Mutex
	// names has the names since the last call of Next. They are kept as they are and not by nameKey, because documents with
	// similar names can both have changed.
	names map[DocumentName]struct{}
}

// WatchChanges starts to collect the names of changed documents. Writing never waits for the caller of Next, but the names
// need memory until Next returns them. Stop must be called when they are no longer needed.
func (d *Database) WatchChanges() *Changes {
	changes := &Changes{
		repository: d.repository,
		changed:    make(chan struct{}, 1),
		stopped:    make(chan struct{}),
		names:      make(map[DocumentName]struct{}),
	}
	d.repository.changes.watch(changes)
	return changes
}

func (c *Changes) add(name DocumentName) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.names[name] = struct{}{}
	setFlag(c.changed)
}

func (c *Changes) take() map[DocumentName]struct{} {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	names := c.names
	c.names = make(map[DocumentName]struct{})
	return names
}

// Next waits until there are changes and returns the names of the changed documents, each once and in no particular order.
// Whoever reads a document afterwards gets this change or a later one. Collections have the names of their folders, which can
// differ from the name used for writing in letter case or in how Unicode builds the letters. If the folder is missing, the
// collection has the name used for writing.
//
// Next returns the error of ctx when ctx ends, and ErrSubscriptionClosed after Stop.
func (c *Changes) Next(ctx context.Context) ([]DocumentName, error) {
	for {
		if err := c.ended(ctx); err != nil {
			return nil, err
		}
		select {
		case <-c.changed:
			if names := c.take(); len(names) > 0 {
				return c.spelledAsFolders(names), nil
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

func (c *Changes) spelledAsFolders(names map[DocumentName]struct{}) []DocumentName {
	folders := make(map[string]string)
	seen := make(map[DocumentName]struct{}, len(names))
	spelled := make([]DocumentName, 0, len(names))
	for name := range names {
		folder, known := folders[name.Collection]
		if !known {
			var err error
			if folder, err = c.repository.store.FolderName(name.Collection); err != nil {
				folder = name.Collection
			}
			folders[name.Collection] = folder
		}
		name.Collection = folder
		if _, found := seen[name]; !found {
			seen[name] = struct{}{}
			spelled = append(spelled, name)
		}
	}
	return spelled
}

// Stop ends collecting and every waiting call of Next. It can be called more than once.
func (c *Changes) Stop() {
	c.stopOnce.Do(func() {
		c.repository.changes.unwatch(c)
		close(c.stopped)
	})
}
