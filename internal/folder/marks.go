package folder

import (
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

// Marks returns what the list says about all collections, also about those in use. Replicas follow it, see TakeOver. It belongs to the
// revision, see register.Register.
func (f *Folder) Marks() (marks map[string]register.Entry, revision uint64) {
	if !f.isOpened() {
		return nil, 0
	}
	marks, revision = f.list.Marks()
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	for name, entry := range marks {
		if known := f.collections[name]; known != nil {
			marks[name] = known.markOf(entry)
		}
	}
	return marks, revision
}

// Mark returns the mark of one collection, and the revision since which it is the same, except for the time that has passed.
func (f *Folder) Mark(name string) (mark register.Entry, revision uint64) {
	if !f.isOpened() {
		return register.Entry{}, 0
	}
	mark, revision = f.list.Mark(name)
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	if known := f.collections[name]; known != nil {
		mark = known.markOf(mark)
	}
	return mark, revision
}

// markOf adds to an entry of the list what only the collection knows.
func (c *collection) markOf(entry register.Entry) register.Entry {
	latest := c.latest.Load()
	switch {
	case entry.State == register.Gone && latest.shelf != nil: // Somebody put files back, and the list could not be written.
		return register.Entry{State: register.Live, ID: latest.shelf.ID(), FinalDeletedAt: entry.FinalDeletedAt}
	case latest.deletion != nil && latest.deletion.entry.DeletedAt.Equal(entry.DeletedAt): // It can be from a later deletion.
		entry.Passed = latest.deletion.passedNow()
	}
	return entry
}

// MarksRevision returns the revision of the marks, and a channel that is closed when there is another one. It is much faster than Marks.
func (f *Folder) MarksRevision() (revision uint64, changed <-chan struct{}) {
	if !f.isOpened() {
		return 0, nil
	}
	return f.list.Revision()
}

// liveEntry returns the entry of a collection in use.
func (f *Folder) liveEntry(name string, id record.CollectionID) register.Entry {
	return register.Entry{State: register.Live, ID: id, FinalDeletedAt: f.list.Entry(name).FinalDeletedAt}
}

// Listed returns what the list of the collections has. It can be called before OpenCollections, and changes nothing. If there is no list, it
// returns ErrListMissing, also if there is no collection: every folder whose collections were opened has a list. For a list that is damaged, it
// returns register.ErrUnreadable, which is shelf.ErrUnavailable too.
func (f *Folder) Listed() (map[string]register.Entry, error) {
	if f.isOpened() {
		return f.list.Entries(), nil
	}
	entries, isThere, err := register.Read(f.disk, f.path)
	if err == nil && !isThere {
		err = f.listIsMissing()
	}
	return entries, explainList(err)
}
