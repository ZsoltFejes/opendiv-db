package folder

import (
	"errors"
	"fmt"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// Taken is what TakeOver did, with the names of the collections.
type Taken struct {
	// Restored were deleted and are in use again. They have what they had at the deletion, or nothing.
	Restored []string
	// Removed were deleted, and their files are gone.
	Removed []string
	// Missed were removed on the main copy without this replica having heard of the deletion before, or it has carried out that deletion
	// already and has files of a newer collection. Their files stay as they are.
	Missed []string
	// Blocked has files that must be removed and could not be, and the reasons. Until that succeeds, nobody can use the name.
	Blocked map[string]error
}

// reaction is what a replica does because of what the main copy says about a collection.
type reaction int

const (
	doNothing reaction = iota
	// takeDeletion marks the collection as deleted, with the time of the main copy. Its files stay.
	takeDeletion
	// removeFiles removes the files for ever.
	removeFiles
	// restore brings the deleted collection back.
	restore
	// reportMissed leaves everything as it is, because the deletion that became final is not one that the replica took over.
	reportMissed
)

// reactionTo is the only place that decides whether files are removed: if the replica took over a deletion that it has not carried out
// before, and the main copy says that exactly this one is final. Everything else can be a mistake, for example an old list that somebody
// put back, so the files stay. That a collection is not in the list of the main copy never comes here. Times are only equal or not, because
// clocks can be wrong.
func reactionTo(own, main register.Entry) reaction {
	isRemoved := main.State == register.Removing || main.State == register.Gone
	switch own.State {
	case register.Removing: // It was decided before, and did not succeed yet.
		return removeFiles
	case register.Deleted:
		isFinal := !own.DeletedAt.IsZero() && own.DeletedAt.Equal(main.FinalDeletedAt)
		// Then the replica has removed the files of this deletion already, and those that it has now are from a newer collection.
		isCarriedOut := own.DeletedAt.Equal(own.FinalDeletedAt)
		switch {
		case isFinal && !isCarriedOut:
			return removeFiles
		case isRemoved, isFinal && !own.IsAbsent:
			return reportMissed
		case main.State == register.Live:
			return restore
		}
	case register.Live:
		if isRemoved {
			return reportMissed
		}
	}
	if main.State == register.Deleted {
		return takeDeletion
	}
	return doNothing
}

// HasNewMarks reports whether TakeOver would change more than the time that has passed since a deletion. Another attempt to remove files is
// nothing new.
func (f *Folder) HasNewMarks(main map[string]register.Entry) bool {
	if !f.isOpened() {
		return false
	}
	entries := f.list.Entries()
	for name, mark := range main {
		if CheckCollection(name) != nil {
			continue // TakeOver leaves it out too.
		}
		own := entries[name]
		switch reactionTo(own, mark) {
		case restore:
			return true
		case removeFiles:
			if own.State != register.Removing {
				return true
			}
		case takeDeletion:
			if own.State != register.Deleted || !own.DeletedAt.Equal(mark.DeletedAt) {
				return true
			}
		}
	}
	return false
}

// TakeOver brings a replica in line with the marks of its main copy: first its list, and then the files. It must only be used after
// SetReplica, and by one caller at a time. A collection that has no mark stays as it is. See reactionTo for what happens to the others.
//
// If the files of a collection could not be removed before, and it succeeds now, nothing else is done with that collection. Then HasNewMarks
// says whether there is more to do. After an error, the same marks must be taken over again. What was already done stays done. It ends early
// with shelf.ErrClosed when shelf.Settings.Stopped is closed.
func (f *Folder) TakeOver(main map[string]register.Entry) (taken Taken, err error) {
	for name, mark := range main {
		switch mark.State {
		case register.Live, register.Deleted, register.Removing, register.Gone:
		default:
			return taken, fmt.Errorf("the main copy says that collection %q is %q, which this version does not know", name, mark.State)
		}
	}
	f.creating.Lock()
	defer f.creating.Unlock()
	switch {
	case f.isClosed.Load():
		return taken, fmt.Errorf("following the main copy: %w", shelf.ErrClosed)
	case !f.isOpened():
		return taken, errNotOpened
	}
	// From here on, everything that can be used is in the list.
	if err := f.listCollections(); err != nil {
		return taken, err
	}
	// The time of all deleted collections is only one change of the list, which is much faster.
	err = f.changeList(func(entries map[string]register.Entry) {
		for name, mark := range main {
			if own := entries[name]; own.State == register.Deleted && reactionTo(own, mark) == takeDeletion {
				entries[name] = deletedLike(own, mark)
			}
		}
	})
	if err != nil {
		return taken, err
	}
	for name, mark := range main {
		if CheckCollection(name) != nil {
			continue
		}
		if f.isStopping(name) {
			return taken, closedError(name)
		}
		if err := f.takeOverOne(name, mark, &taken); err != nil {
			return taken, fmt.Errorf("following the main copy with collection %q: %w", name, err)
		}
	}
	return taken, nil
}

// deletedLike returns the entry of a collection that was deleted when that of the main copy was. It keeps the rest, except for IsNew: the main
// copy can have had documents that never arrived here, so after a restoration the collection must be missing.
func deletedLike(own, main register.Entry) register.Entry {
	own.State, own.IsNew = register.Deleted, false
	own.DeletedAt, own.Passed = main.DeletedAt.Round(0).UTC(), main.Passed // Entries are compared as a whole.
	return own
}

// takeOverOne is called with creating held.
func (f *Folder) takeOverOne(name string, main register.Entry, taken *Taken) error {
	own := f.list.Entry(name)
	reaction := reactionTo(own, main)
	switch reaction {
	case doNothing:
		return nil
	case reportMissed:
		if f.hasFiles(name, own) {
			taken.Missed = append(taken.Missed, name)
		}
		return nil
	}
	c := f.reserve(name)
	c.opening.Lock()
	defer c.opening.Unlock()
	switch reaction {
	case restore:
		if err := c.endDeletion(own); err != nil {
			return err
		}
		taken.Restored = append(taken.Restored, name)
		return nil
	case removeFiles:
		if err := c.removeFiles(c.latest.Load().deletion); err != nil {
			if f.isStopping(name) || f.list.Entry(name).State != register.Removing { // It was interrupted, or nothing was begun.
				return err
			}
			if taken.Blocked == nil {
				taken.Blocked = make(map[string]error)
			}
			taken.Blocked[name] = err
			return nil
		}
		taken.Removed = append(taken.Removed, name)
		if own.State == register.Removing || main.State != register.Deleted {
			return nil
		}
		own = f.list.Entry(name) // From here on, it is as if the replica never had the files.
	}
	return c.takeDeletion(own, main)
}

// hasFiles reports whether a replica has files of a collection, as far as it knows.
func (f *Folder) hasFiles(name string, own register.Entry) bool {
	if own.State == register.Deleted {
		return !own.IsAbsent
	}
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	known := f.collections[name]
	if known == nil {
		return false
	}
	err := known.latest.Load().err
	return !errors.Is(err, shelf.ErrNotFound) && !errors.Is(err, ErrMissing)
}

// takeDeletion deletes the collection like the main copy did. It is called with opening held.
func (c *collection) takeDeletion(own, main register.Entry) error {
	deleted := deletedLike(own, main)
	switch own.State {
	case register.Deleted: // Only the time can be new, and it is in the list already.
		latest := *c.latest.Load()
		latest.deletion = c.folder.newDeletion(deleted)
		c.latest.Store(&latest)
		return nil
	case register.Live:
		if latest := c.latest.Load(); latest.shelf == nil {
			c.open(unfinished) // Its volume can have arrived, and then somebody can count the documents.
		}
		c.describe(&deleted)
		if c.latest.Load().shelf == nil {
			deleted.ID = own.ID // Nobody knows whether files that cannot be opened are a copy. With the ID that they state, they would be removed.
		}
	default:
		// There may be files that cannot be opened, so the ID is not noted here either.
		deleted.IsAbsent = errors.Is(c.latest.Load().err, shelf.ErrNotFound)
	}
	before := c.latest.Load()
	if err := c.beginDeletion(deleted); err != nil {
		return err
	}
	return before.close()
}
