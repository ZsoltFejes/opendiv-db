package folder

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// retryAfter is how long a collection that could not be opened is left alone.
const retryAfter = time.Second

// collection is a folder that is or can become a collection.
type collection struct {
	folder   *Folder
	name     string
	settings func(collection string) shelf.Settings

	// opening is held while the collection is opened, created or closed.
	opening sync.Mutex
	// latest is replaced only with opening held.
	latest atomic.Pointer[attempt]
}

// attempt is the result of opening a collection.
type attempt struct {
	// shelf is nil if the collection could not be opened. Err says why then, and is shelf.ErrNotFound if there is none.
	shelf *shelf.Shelf
	err   error
	// found is what was last seen in the folder. It never becomes less if there were files.
	found content
	// hasLooked is true if this attempt could look into the folder.
	hasLooked bool
	endedAt   time.Time
}

func newCollection(f *Folder, name string, settings func(collection string) shelf.Settings) *collection {
	created := &collection{folder: f, name: name, settings: settings}
	created.latest.Store(&attempt{err: missingError(name)})
	return created
}

func missingError(name string) error {
	return fmt.Errorf("%w: there is no collection %q", shelf.ErrNotFound, name)
}

func closedError(name string) error { return fmt.Errorf("collection %q: %w", name, shelf.ErrClosed) }

// belongsToOthers reports whether the folder seems to belong to another program. Nobody knows what is in a hidden folder that cannot be read,
// but usually it is one of the operating system, or a link that a program uses as a lock.
func (c *collection) belongsToOthers() bool {
	latest := c.latest.Load()
	return latest.err != nil && (latest.found <= nothing || latest.found == foreign) && mayBelongToOthers(c.name)
}

// isRecent reports whether it is too early to try again.
func (a *attempt) isRecent() bool { return a.shelf != nil || time.Since(a.endedAt) < retryAfter }

// get returns the open collection, and tries to open it if the last attempt was long enough ago.
func (c *collection) get() (*shelf.Shelf, error) {
	latest := c.latest.Load()
	if !latest.isRecent() {
		latest = c.tryAgain()
	}
	return latest.shelf, latest.err
}

func (c *collection) tryAgain() *attempt {
	c.opening.Lock()
	defer c.opening.Unlock()
	if latest := c.latest.Load(); latest.isRecent() { // Somebody else was faster.
		return latest
	}
	if c.folder.isClosed.Load() {
		return &attempt{err: closedError(c.name)}
	}
	return c.open(unfinished)
}

// tryNow tries to open the collection again, also if the last attempt was just now.
func (c *collection) tryNow() {
	c.opening.Lock()
	defer c.opening.Unlock()
	if c.latest.Load().shelf == nil && !c.folder.isClosed.Load() {
		c.open(unfinished)
	}
}

// try opens the collection if its folder has at least this content.
func (c *collection) try(least content) {
	c.opening.Lock()
	defer c.opening.Unlock()
	c.open(least)
}

// refuseName says that the collection can never be used, unless its folder has nothing.
func (c *collection) refuseName() {
	found, err := inspect(c.folder.disk, filepath.Join(c.folder.path, c.name))
	if found == nothing {
		return
	}
	reason := errors.Join(CheckCollection(c.name), err)
	c.latest.Store(&attempt{err: fmt.Errorf("collection %q: %w: %w", c.name, shelf.ErrUnavailable, reason), found: found})
}

// create opens the collection whatever its folder has, unless the files belong to somebody else.
func (c *collection) create() (*shelf.Shelf, error) {
	c.opening.Lock()
	defer c.opening.Unlock()
	before := c.latest.Load()
	if !errors.Is(before.err, shelf.ErrNotFound) { // Somebody opened it just now.
		return before.shelf, before.err
	}
	result := c.open(nothing)
	if result.err != nil && result.hasLooked && result.found < foreign {
		// Nobody ever wrote to it, so it still does not exist, and the next call can try at once.
		c.latest.Store(&attempt{err: missingError(c.name), endedAt: result.endedAt})
	}
	return result.shelf, result.err
}

// open opens the collection if its folder has at least this content, and keeps the result. It is called with opening held.
func (c *collection) open(least content) *attempt {
	result := &attempt{found: c.latest.Load().found}
	err := withoutPanic(func() (err error) {
		result.shelf, err = c.openShelf(least, result)
		return err
	})
	if errors.Is(err, errForeign) {
		result.found = foreign
	}
	switch {
	case errors.Is(err, shelf.ErrNotFound):
		result.err = missingError(c.name)
	case err != nil:
		if !errors.Is(err, shelf.ErrUnavailable) {
			err = fmt.Errorf("%w: %w", shelf.ErrUnavailable, err)
		}
		result.err = fmt.Errorf("collection %q: %w", c.name, err)
	}
	result.endedAt = time.Now()
	if arrived := c.folder.arrived; arrived != nil && result.shelf != nil && result.found > nothing && c.folder.isOpened() {
		arrived(c.name)
	}
	c.latest.Store(result)
	return result
}

// openShelf returns shelf.ErrNotFound if the folder has less than the least content. It notes in result what it saw.
func (c *collection) openShelf(least content, result *attempt) (*shelf.Shelf, error) {
	f := c.folder
	path := filepath.Join(f.path, c.name)
	found, err := inspect(f.disk, path)
	// What is in another folder says nothing about this collection.
	if err := f.CheckPlace(); err != nil {
		return nil, err
	}
	before := result.found
	switch {
	case err != nil && found == unknown:
		if before < foreign && least > nothing && f.isGone(c.name) {
			return nil, shelf.ErrNotFound // Nobody ever saw anything in it.
		}
		return nil, err
	case before >= foreign && found < foreign:
		return nil, errFilesGone
	}
	result.found, result.hasLooked = found, true
	switch {
	case err != nil:
		return nil, err
	case found < least:
		return nil, shelf.ErrNotFound
	case found == unfinished || found == withoutJournal:
		if err := f.checkKeyFor(c.name, found); err != nil {
			return nil, err
		}
	}
	opened, err := shelf.Open(guardedDisk{Disk: f.disk, path: path, seen: found, checkPlace: f.CheckPlace}, path, c.settings(c.name))
	if err != nil {
		return nil, err
	}
	// If the folder of the database was replaced meanwhile, some files of the collection are in the wrong one.
	if err := f.CheckPlace(); err != nil {
		return nil, errors.Join(err, opened.Close())
	}
	return opened, nil
}

// withoutPanic returns a panic as an error, because it would end the whole program in a goroutine of this package.
func withoutPanic(do func() error) (err error) {
	defer func() {
		if reason := recover(); reason != nil {
			err = fmt.Errorf("%w: panic: %v", shelf.ErrUnavailable, reason)
		}
	}()
	return do()
}

func (c *collection) close() error {
	c.opening.Lock()
	defer c.opening.Unlock()
	opened := c.latest.Load().shelf
	if opened == nil {
		return nil
	}
	if err := withoutPanic(opened.Close); err != nil {
		return fmt.Errorf("closing collection %q: %w", c.name, err)
	}
	return nil
}
