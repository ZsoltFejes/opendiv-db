package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/names"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// retryAfter is how long a collection that could not be opened is left alone.
const retryAfter = time.Second

// collection is a folder that is or can become a collection.
type collection struct {
	folder   *Folder
	name     string
	settings func(collection string) shelf.Settings

	// opening is held while the collection is opened, created, closed, deleted, restored or removed.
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
	// deletion is nil unless the collection is deleted. Then err is ErrDeleted, and nobody opens the collection.
	deletion *deletion
}

func newCollection(f *Folder, name string, settings func(collection string) shelf.Settings) *collection {
	created := &collection{folder: f, name: name, settings: settings}
	created.latest.Store(&attempt{err: missingError(name)})
	return created
}

// ErrMissing reports that a collection was there earlier, that nobody deleted it, and that it is not there now.
var ErrMissing = errors.New("the collection is missing, although nobody deleted it. Bring its folder back, for example by mounting its " +
	"volume, or delete the collection if it is not needed any more")

func missingError(name string) error {
	return fmt.Errorf("%w: there is no collection %q", shelf.ErrNotFound, name)
}

// unavailableError is what everybody gets who uses a collection that cannot be opened.
func unavailableError(name string, reason error) error {
	if !errors.Is(reason, shelf.ErrUnavailable) {
		reason = fmt.Errorf("%w: %w", shelf.ErrUnavailable, reason)
	}
	return fmt.Errorf("collection %q: %w", name, reason)
}

func closedError(name string) error { return fmt.Errorf("collection %q: %w", name, shelf.ErrClosed) }

// setDeleted reports whether the list says that the collection is deleted, and lets everybody know if it is. It is called before anybody can
// use the collection.
func (c *collection) setDeleted() bool {
	entry := c.folder.list.Entry(c.name)
	if entry.State != register.Deleted && entry.State != register.Removing {
		return false
	}
	deleted := c.folder.newDeletion(entry)
	c.latest.Store(&attempt{err: deletedErrorOf(c.name, deleted), deletion: deleted})
	return true
}

// isRemoved reports whether the collection was deleted and its files were removed.
func (c *collection) isRemoved() bool { return c.folder.list.Entry(c.name).State == register.Gone }

// id returns the ID of the collection, or zero if nobody can find it out. While the collection cannot be used, the one in the list counts, also
// if there are other files now.
func (c *collection) id() record.CollectionID {
	f, latest := c.folder, c.latest.Load()
	if latest.shelf != nil {
		return latest.shelf.ID()
	}
	if listed := f.list.Entry(c.name).ID; listed != (record.CollectionID{}) {
		return listed
	}
	path := filepath.Join(f.path, c.name)
	if _, err := c.look(path); err != nil || f.CheckPlace() != nil {
		return record.CollectionID{}
	}
	found, _ := shelf.IDOf(f.disk, path)
	return found
}

// belongsToOthers reports whether the folder seems to belong to another program. Nobody knows what is in a hidden folder that cannot be read,
// but usually it is one of the operating system, or a link that a program uses as a lock.
func (c *collection) belongsToOthers() bool {
	latest := c.latest.Load()
	return latest.err != nil && !c.folder.expects(c.name) && (latest.found <= nothing || latest.found == foreign) && mayBelongToOthers(c.name)
}

// isUnopened reports whether there is a collection that could not be opened, but that this version can open later.
func (c *collection) isUnopened() bool {
	latest := c.latest.Load()
	isMissing := errors.Is(latest.err, shelf.ErrNotFound)
	isUnusable := latest.found == foreign || CheckCollection(c.name) != nil
	return latest.shelf == nil && latest.deletion == nil && !isMissing && !isUnusable && !c.belongsToOthers()
}

// provesKey reports whether the key of the database is right. It is, although the collection cannot be used, if only its name is wrong.
func (a *attempt) provesKey() bool { return a.shelf != nil || errors.Is(a.err, shelf.ErrOtherName) }

// isRecent reports whether it is too early to try again.
func (a *attempt) isRecent() bool {
	return a.shelf != nil || a.deletion != nil || time.Since(a.endedAt) < retryAfter
}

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
	if latest := c.latest.Load(); latest.shelf == nil && latest.deletion == nil && !c.folder.isClosed.Load() {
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
	c.latest.Store(&attempt{err: unavailableError(c.name, reason), found: found})
}

// create opens the collection whatever its folder has, unless the files belong to somebody else. It calls makeFolder before, while nobody
// can remove the folder of an earlier collection with this name.
func (c *collection) create(makeFolder func() error) (*shelf.Shelf, error) {
	c.opening.Lock()
	defer c.opening.Unlock()
	before := c.latest.Load()
	if !errors.Is(before.err, shelf.ErrNotFound) { // Somebody opened it just now.
		return before.shelf, before.err
	}
	if err := makeFolder(); err != nil {
		return nil, err
	}
	result := c.open(nothing)
	if result.err != nil && result.hasLooked && (result.found < foreign || c.isRemoved() && result.found == foreign) {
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
		result.err = unavailableError(c.name, err)
	}
	result.endedAt = time.Now()
	isUsable := result.shelf != nil && c.folder.isOpened()
	if arrived := c.folder.arrived; arrived != nil && isUsable && result.found > nothing {
		arrived(c.name)
	}
	c.latest.Store(result)
	if isUsable {
		c.folder.notifyChange(c.name)
	}
	return result
}

// look finds out what is in the folder.
func (c *collection) look(path string) (content, error) {
	f := c.folder
	// Until OpenCollections is done, all names are from the list of the disk. Later, the folder can be gone, and on some disks, the path
	// leads to one with a similar name then.
	if f.isOpened() {
		entries, err := f.disk.Entries(f.path)
		if err != nil {
			return unknown, fmt.Errorf("listing collections: %w", err)
		}
		if !hasName(entries, c.name) {
			return unknown, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
		}
	}
	return inspect(f.disk, path)
}

// openShelf returns shelf.ErrNotFound if the folder has less than the least content. It notes in result what it saw.
func (c *collection) openShelf(least content, result *attempt) (*shelf.Shelf, error) {
	f := c.folder
	path := filepath.Join(f.path, c.name)
	found, err := c.look(path)
	// What is in another folder says nothing about this collection.
	if err := f.CheckPlace(); err != nil {
		return nil, err
	}
	before := result.found
	if f.expects(c.name) && isAbsent(found, err) {
		if found == unknown {
			return nil, fmt.Errorf("%w (%w)", ErrMissing, err)
		}
		return nil, errors.Join(ErrMissing, err)
	}
	if c.isRemoved() && least > nothing && found != unknown && found < withoutJournal {
		return nil, shelf.ErrNotFound // Files of others were left, or the file that is locked.
	}
	// Files of an unfinished creation do not count: nobody could write to them, and another attempt removes them.
	hadFiles := before >= foreign && !f.list.Entry(c.name).IsNew
	switch {
	case err != nil && found == unknown:
		if !hadFiles && least > nothing && f.isGone(c.name) {
			return nil, shelf.ErrNotFound
		}
		return nil, err
	case hadFiles && found < foreign:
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
	if found < withoutJournal {
		// The files are about to be created. If the program ends before the collection can be used, the list says whose they are, and that nobody
		// wrote to them.
		begun := f.liveEntry(c.name, record.CollectionID{})
		begun.IsNew = true
		if err := f.setEntry(c.name, begun); err != nil {
			return nil, err
		}
	}
	opened, err := shelf.Open(guardedDisk{Disk: f.disk, path: path, seen: found, checkPlace: f.CheckPlace}, path, c.settings(c.name))
	if errors.Is(err, shelf.ErrOtherName) {
		return nil, c.describeOwner(path, err)
	}
	if err != nil {
		return nil, err
	}
	// If the folder of the database was replaced meanwhile, some files of the collection are in the wrong one.
	if err := f.CheckPlace(); err != nil {
		return nil, errors.Join(err, opened.Close())
	}
	// OpenCollections adds all that it found at once.
	if !f.isOpened() {
		return opened, nil
	}
	listed, current := f.list.Entry(c.name), f.liveEntry(c.name, opened.ID())
	if listed == current {
		return opened, nil
	}
	// With another ID, the owner put other files there. Without a note of that, nobody removes them later, but they can be used.
	if err := f.setEntry(c.name, current); err != nil && !listed.IsExpected() {
		return nil, errors.Join(err, opened.Close())
	}
	return opened, nil
}

// closeIfNew closes the collection again if the list still has it with IsNew. Reason is why the list could not be changed. Otherwise, somebody
// could write to the collection, and nobody would notice later that it is missing. The next attempt to open it changes the list.
func (c *collection) closeIfNew(reason error) {
	c.opening.Lock()
	defer c.opening.Unlock()
	latest := *c.latest.Load()
	if latest.shelf == nil || !c.folder.list.Entry(c.name).IsNew {
		return
	}
	latest.err = unavailableError(c.name, errors.Join(reason, latest.close()))
	latest.shelf, latest.endedAt = nil, time.Now()
	c.latest.Store(&latest)
}

// describeOwner adds to shelf.ErrOtherName which collection in the list has the files of this folder, if there is one.
func (c *collection) describeOwner(path string, err error) error {
	id, idErr := shelf.IDOf(c.folder.disk, path)
	if idErr != nil {
		return err
	}
	for other, entry := range c.folder.list.Entries() {
		// Another folder with this ID can have been renamed too, so only the key shows whose files they are.
		if entry.ID != id || shelf.CheckKey(c.folder.disk, path, id, c.settings(other).Keys) != nil {
			continue
		}
		if names.Key(other) == names.Key(c.name) {
			return fmt.Errorf("%w. They belong to %q, which differs only in letter case or in how the letters are built", err, other)
		}
		return fmt.Errorf("%w. They belong to %q", err, other)
	}
	return err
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
