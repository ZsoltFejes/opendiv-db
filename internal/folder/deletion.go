package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// ErrDeleted reports that somebody deleted the collection. Its files can still be there.
var ErrDeleted = errors.New("the collection was deleted")

// ErrShared reports that a folder cannot be removed because another collection has the same one.
var ErrShared = errors.New("another collection has the same folder")

// errRestorable is the ErrDeleted of a collection that can still be restored.
var errRestorable = fmt.Errorf("%w", ErrDeleted)

// Deletion is a deleted collection.
type Deletion struct {
	Name      string
	DeletedAt time.Time
	// Passed is for how long the database was open since the deletion. In a replica, and while files are being removed, it stays as it is.
	Passed time.Duration
	// IsRemoving is true if the time is over in which the collection can be restored, and some of its files can be there.
	IsRemoving bool
	// Documents is how many documents the collection had when it was deleted, if IsCounted is true. Otherwise, nobody knows it.
	Documents int
	IsCounted bool
	// IsAbsent is true if the files of the collection were not there when it was deleted.
	IsAbsent bool
}

// longestCount is how long a deletion may take to find out how many documents there are.
const longestCount = 5 * time.Second

// deletion is what a collection keeps in memory while it is deleted. It is never changed.
type deletion struct {
	// entry is what the list had at the moment since. Because neither changes, no time counts twice, however often it is noted.
	entry    register.Entry
	since    time.Time
	isPaused bool
}

func (d *deletion) isRemoving() bool { return d.entry.State == register.Removing }

func (d *deletion) passedNow() time.Duration {
	if d.isPaused {
		return d.entry.Passed
	}
	return d.entry.Passed + time.Since(d.since)
}

func (f *Folder) newDeletion(entry register.Entry) *deletion {
	return &deletion{entry: entry, since: time.Now(), isPaused: f.isReplica || entry.State == register.Removing}
}

// deletedErrorOf returns the error for whoever uses a deleted collection.
func deletedErrorOf(name string, deleted *deletion) error {
	if deleted.isRemoving() {
		return deletedError(name, nil)
	}
	return fmt.Errorf("collection %q: %w", name, errRestorable)
}

// deletedError is for a collection that nobody can restore any more. It has the reason why the files are still there, if somebody tried to
// remove them.
func deletedError(name string, reason error) error {
	if reason == nil {
		return fmt.Errorf("collection %q: %w", name, ErrDeleted)
	}
	// Only the text, because nobody must take the error for one of a collection that is unavailable or closed.
	return fmt.Errorf("collection %q: %w, and its files could not be removed yet: %v", name, ErrDeleted, reason)
}

// placeDisk is the disk of the list of the collections. It changes nothing if the folder of the database is no longer in its place.
type placeDisk struct {
	disk.Disk
	checkPlace func() error
}

func (p placeDisk) Create(path string) (disk.File, error) {
	if err := p.checkPlace(); err != nil {
		return nil, err
	}
	return p.Disk.Create(path)
}

func (p placeDisk) Remove(path string) error {
	if err := p.checkPlace(); err != nil {
		return err
	}
	return p.Disk.Remove(path)
}

func (p placeDisk) Rename(from, to string) error {
	if err := p.checkPlace(); err != nil {
		return err
	}
	return p.Disk.Rename(from, to)
}

// Delete deletes a collection. Its files stay, so that Restore can bring it back. From then on, everybody gets ErrDeleted, and Delete waits
// until the calls that are running have ended. It returns shelf.ErrNotFound if there is no such collection, and nil if it is deleted already.
// One that cannot be used or is missing can be deleted too.
//
// If the collection is deleted, but its files could not be closed properly, Delete returns an error with ErrDeleted.
func (f *Folder) Delete(name string) error {
	known, err := f.find(name)
	if err != nil {
		return err
	}
	return known.delete()
}

// Restore brings a deleted collection back. It returns nil if the collection is not deleted, and shelf.ErrNotFound if there is none, or if its
// files are being removed. Whether the restored collection can be used is not part of the result: States and Collection say that.
func (f *Folder) Restore(name string) error {
	known, err := f.find(name)
	if err != nil {
		return err
	}
	return known.restore()
}

// Remove removes the files of a deleted collection for ever, if isOver says that its time is over, and does nothing otherwise. After
// an error, some files can be there, nobody can restore the collection any more, and another call goes on without asking isOver.
//
// It only removes files that this library made for this collection, and the folder only if nothing else is in it. It removes nothing and
// returns an error if there can be files of another collection, if another name leads to the same folder whose collection is in use or can
// be restored, and if the folder is empty, because the volume of the collection can be away. It ends early when shelf.Settings.Stopped is
// closed.
func (f *Folder) Remove(name string, isOver func(deleted Deletion) bool) error {
	known, err := f.find(name)
	if err != nil {
		return err
	}
	return known.remove(isOver)
}

// Deletions returns all deleted collections in the order of their names.
func (f *Folder) Deletions() []Deletion {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	var deletions []Deletion
	for name, one := range f.collections {
		if deleted := one.latest.Load().deletion; deleted != nil {
			deletions = append(deletions, deleted.named(name))
		}
	}
	slices.SortFunc(deletions, func(a, b Deletion) int { return strings.Compare(a.Name, b.Name) })
	return deletions
}

func (d *deletion) named(name string) Deletion {
	return Deletion{
		Name: name, DeletedAt: d.entry.DeletedAt, Passed: d.passedNow(), IsRemoving: d.isRemoving(),
		Documents: d.entry.Documents, IsCounted: d.entry.IsCounted, IsAbsent: d.entry.IsAbsent,
	}
}

// NoteTime writes down for how long each collection has been deleted, because only that counts after the program has ended. Close does it
// too. If nothing is deleted, and in a replica, it does nothing.
func (f *Folder) NoteTime() error {
	if !f.isOpened() || len(f.Deletions()) == 0 {
		return nil
	}
	f.mutex.RLock()
	all := make([]*collection, 0, len(f.collections))
	for _, one := range f.collections {
		all = append(all, one)
	}
	f.mutex.RUnlock()
	err := f.changeList(func(entries map[string]register.Entry) {
		for _, one := range all {
			// This must be looked up while the list cannot change. Otherwise, a collection that is restored and deleted meanwhile would get
			// the time of the earlier deletion.
			deleted, entry := one.latest.Load().deletion, entries[one.name]
			if deleted != nil && entry.State == register.Deleted {
				entry.Passed = max(entry.Passed, deleted.passedNow())
				entries[one.name] = entry
			}
		}
	})
	if err != nil {
		return fmt.Errorf("noting the time of deleted collections: %w", err)
	}
	return nil
}

// setEntry is called with the lock opening of the collection held.
func (f *Folder) setEntry(name string, entry register.Entry) error {
	return f.changeList(func(entries map[string]register.Entry) { entries[name] = entry })
}

func (f *Folder) changeList(change func(entries map[string]register.Entry)) error {
	err := f.list.Change(change)
	if f.unsettled != nil && !f.list.IsSettled() {
		f.unsettled()
	}
	return err
}

// SettleList writes the list of the collections again if it is not known whether both copies are right. See NotifyUnsettled.
func (f *Folder) SettleList() error {
	if !f.isOpened() {
		return nil
	}
	return f.list.Settle()
}

// expects reports whether there must be a collection with this name, because it was in use and nobody deleted it. That is the same
// in a replica: copying the collection again would hide that something is missing, and maybe fill the place of a volume that is away.
func (f *Folder) expects(name string) bool { return f.list.Entry(name).IsExpected() }

func (f *Folder) notifyChange(name string) {
	if f.changed != nil {
		f.changed(name)
	}
}

func (f *Folder) notifyDeletion(name string, state register.State, reason error) {
	if f.deletionChanged != nil {
		f.deletionChanged(name, state, reason)
	}
}

func (c *collection) delete() error {
	if deleted := c.latest.Load().deletion; deleted != nil && deleted.isRemoving() { // The lock would wait until the files are removed.
		return nil
	}
	_, _ = c.get() // The volume of the collection can have arrived.
	c.opening.Lock()
	defer c.opening.Unlock()
	f, before := c.folder, c.latest.Load()
	switch {
	case before.deletion != nil:
		return nil
	case f.isClosed.Load():
		return closedError(c.name)
	case errors.Is(before.err, shelf.ErrNotFound), c.belongsToOthers():
		return missingError(c.name)
	}
	listed := f.list.Entry(c.name)
	entry := register.Entry{
		State: register.Deleted, IsNew: listed.IsNew, DeletedAt: time.Now().Round(0).UTC(), FinalDeletedAt: listed.FinalDeletedAt,
	}
	c.describe(&entry)
	if err := c.beginDeletion(entry); err != nil {
		return fmt.Errorf("deleting collection %q: %w", c.name, err)
	}
	f.notifyDeletion(c.name, register.Deleted, nil)
	if err := before.close(); err != nil {
		return fmt.Errorf("%w, but closing its files failed: %w", deletedError(c.name, nil), err)
	}
	return nil
}

// describe adds to an entry what somebody should know about the files of a collection that is deleted now. It is called with opening held.
func (c *collection) describe(entry *register.Entry) {
	entry.ID = c.id()
	latest := c.latest.Load()
	switch {
	case latest.shelf == nil:
		entry.IsAbsent = errors.Is(latest.err, shelf.ErrNotFound) || errors.Is(latest.err, ErrMissing)
	case errors.Is(latest.shelf.CheckFolder(), shelf.ErrMoved):
		entry.IsAbsent = true
	default:
		started := time.Now()
		count, err := latest.shelf.Count(func() error {
			if time.Since(started) > longestCount {
				return errors.New("counting takes too long")
			}
			return nil
		})
		if err == nil {
			entry.Documents, entry.IsCounted = count, true
		}
	}
}

// beginDeletion lets nobody use the collection any more, as soon as the list says so. The files are still open for whoever has them. It is
// called with opening held.
func (c *collection) beginDeletion(entry register.Entry) error {
	f := c.folder
	if err := f.setEntry(c.name, entry); err != nil {
		return err
	}
	deleted := f.newDeletion(entry)
	c.latest.Store(&attempt{err: deletedErrorOf(c.name, deleted), found: c.latest.Load().found, deletion: deleted})
	f.notifyChange(c.name)
	return nil
}

// close closes the files of a collection that nobody can use any more.
func (a *attempt) close() error {
	if a.shelf == nil {
		return nil
	}
	return withoutPanic(a.shelf.Close)
}

func (c *collection) restore() error {
	if deleted := c.latest.Load().deletion; deleted != nil && deleted.isRemoving() { // The lock would wait until the files are removed.
		return missingError(c.name)
	}
	_, _ = c.get()
	c.opening.Lock()
	defer c.opening.Unlock()
	f, before := c.folder, c.latest.Load()
	switch {
	case f.isClosed.Load():
		return closedError(c.name)
	case before.deletion == nil && (errors.Is(before.err, shelf.ErrNotFound) || c.belongsToOthers()):
		return missingError(c.name)
	case before.deletion == nil:
		return nil
	case before.deletion.isRemoving():
		return missingError(c.name)
	}
	if err := c.endDeletion(before.deletion.entry); err != nil {
		return fmt.Errorf("restoring collection %q: %w", c.name, err)
	}
	f.notifyDeletion(c.name, register.Live, nil)
	return nil
}

// endDeletion brings a collection back that has this entry. It is called with opening held.
func (c *collection) endDeletion(deleted register.Entry) error {
	restored := register.Entry{State: register.Live, IsNew: deleted.IsNew, ID: deleted.ID, FinalDeletedAt: deleted.FinalDeletedAt}
	if err := c.folder.setEntry(c.name, restored); err != nil {
		return err
	}
	if c.open(unfinished).shelf == nil {
		c.folder.notifyChange(c.name) // Its error is another one now.
	}
	return nil
}

func (c *collection) remove(isOver func(deleted Deletion) bool) error {
	c.opening.Lock()
	defer c.opening.Unlock()
	f, deleted := c.folder, c.latest.Load().deletion
	switch {
	case f.isClosed.Load():
		return closedError(c.name)
	case deleted == nil: // Somebody restored it just now.
		return nil
	case !deleted.isRemoving() && !isOver(deleted.named(c.name)):
		return nil
	}
	if err := c.removeFiles(deleted); err != nil {
		if !errors.Is(err, shelf.ErrClosed) { // Otherwise, the database is being closed, and the next one goes on.
			f.notifyDeletion(c.name, register.Removing, err)
		}
		return fmt.Errorf("removing the files of the deleted collection %q: %w", c.name, err)
	}
	f.notifyDeletion(c.name, register.Gone, nil)
	return nil
}

// removeFiles removes the files of a deleted collection, which makes its deletion final. It is called with opening held. Until it is done, the
// collection stays deleted for everybody, so nobody creates another one in the same folder.
func (c *collection) removeFiles(deleted *deletion) error {
	f, entry := c.folder, deleted.entry
	entry.State, entry.Passed, entry.FinalDeletedAt = register.Removing, deleted.passedNow(), entry.DeletedAt
	if err := f.setEntry(c.name, entry); err != nil {
		return err
	}
	setRemoving := func(reason error) {
		c.latest.Store(&attempt{err: deletedError(c.name, reason), deletion: f.newDeletion(entry)})
	}
	setRemoving(nil)
	setGone := func() error {
		return f.setEntry(c.name, register.Entry{State: register.Gone, DeletedAt: entry.DeletedAt, FinalDeletedAt: entry.DeletedAt})
	}
	err := withoutPanic(func() error {
		if f.isGone(c.name) { // Its path can lead to a collection with a similar name.
			return setGone()
		}
		return shelf.Remove(f.disk, filepath.Join(f.path, c.name), shelf.Removal{
			ID:          entry.ID,
			Check:       c.checkRemoval,
			CheckLocked: func(held disk.Lock) error { return f.checkShared(c.name, held) },
			Removed:     setGone,
		})
	})
	if err != nil {
		err = withAdvice(err)
		setRemoving(err)
		return err
	}
	c.latest.Store(&attempt{err: missingError(c.name), endedAt: time.Now()})
	f.notifyChange(c.name)
	return nil
}

// checkRemoval returns an error if the removal must end here.
func (c *collection) checkRemoval() error {
	if c.folder.isStopping(c.name) {
		return closedError(c.name)
	}
	return c.folder.CheckPlace()
}

// isStopping reports whether work with a collection must end soon, because the Folder is closed or somebody waits to close it. It must only
// be called after OpenCollections.
func (f *Folder) isStopping(name string) bool {
	f.mutex.RLock()
	settings := f.settings
	f.mutex.RUnlock()
	select {
	case <-settings(name).Stopped:
		return true
	default:
		return f.isClosed.Load()
	}
}

// checkShared returns ErrShared if another name in the folder of the database leads to the folder with this lock, unless the collection with
// that name cannot be restored any more either. Then the files go with the last of them.
func (f *Folder) checkShared(name string, held disk.Lock) error {
	entries, err := f.disk.Entries(f.path)
	if err != nil {
		return fmt.Errorf("listing collections: %w", err)
	}
	for _, entry := range entries {
		state := f.list.Entry(entry.Name).State
		if entry.Name == name || !entry.IsFolder && entry.Err == nil || state == register.Removing {
			continue
		}
		// The name of a collection that is gone can be in use again, and nobody has noticed yet.
		isCollection := state == register.Live || state == register.Deleted
		inPlace, err := f.disk.InPlace(filepath.Join(f.path, entry.Name, shelf.LockName), held)
		switch {
		case err != nil && isCollection: // Other folders can belong to the operating system, and nobody can read those.
			return fmt.Errorf("checking whether %q has the same folder: %w", entry.Name, err)
		case err == nil && inPlace:
			return fmt.Errorf("%w: %q", ErrShared, entry.Name)
		}
	}
	return nil
}

// withAdvice adds what the owner can do if only the owner can know what is right.
func withAdvice(err error) error {
	switch {
	case errors.Is(err, shelf.ErrUncertain):
		return fmt.Errorf("%w; this attempt removed nothing, but an earlier one can have been interrupted. Look at the folder, and move the files "+
			"away that are still needed. Then remove the folder", err)
	case errors.Is(err, ErrShared), errors.Is(err, disk.ErrInUse):
		return fmt.Errorf("%w; the files are still used, so do not remove them. If another name in the database leads to them, and the deleted "+
			"name is the link, remove only the link. If the other name is the link, replace it with the folder", err)
	case errors.Is(err, shelf.ErrNoFiles), errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("%w; if its volume is not away, remove the folder. If the files of the collection come back, they will be removed", err)
	}
	return err
}
