package opendivdb

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// MarkState says what became of a collection in a main copy.
type MarkState string

const (
	// MarkLive says that nobody deleted the collection. It can be missing nevertheless.
	MarkLive = MarkState(register.Live)
	// MarkDeleted says that the collection was deleted and can be restored.
	MarkDeleted = MarkState(register.Deleted)
	// MarkRemoving says that the time is over in which the collection can be restored, and that its files are being removed.
	MarkRemoving = MarkState(register.Removing)
	// MarkGone says that the collection was removed for ever, and that there is no other one with this name.
	MarkGone = MarkState(register.Gone)
)

// CollectionMark is what a main copy tells its replicas about a collection besides its documents.
type CollectionMark struct {
	Collection string
	State      MarkState
	// DeletedAt is when the collection was deleted. It is zero for MarkLive.
	DeletedAt time.Time
	// Passed is how much of the time has passed in which the collection can be restored.
	Passed time.Duration
	// FinalDeletedAt is the DeletedAt of the last deletion with this name that cannot be taken back, because the removal of the files has
	// begun. It is zero if there was none. If there is another collection with the name since, it still has the FinalDeletedAt.
	FinalDeletedAt time.Time
}

func newMark(collection string, listed register.Entry) CollectionMark {
	return CollectionMark{
		Collection: collection, State: MarkState(listed.State), DeletedAt: listed.DeletedAt, Passed: listed.Passed, FinalDeletedAt: listed.FinalDeletedAt,
	}
}

// Marks returns the marks of all collections that the database has, or had, in alphabetical order. A collection without a mark never
// existed, or its creation has just ended, or the list of the collections was lost.
//
// The marks belong to the revision that is returned with them, see MarksRevision.
func (s *Source) Marks() (marks []CollectionMark, revision uint64, err error) {
	end, err := s.repository.beginInPlace()
	if err != nil {
		return nil, 0, err
	}
	defer end()
	listed, revision := s.repository.folder.Marks()
	marks = make([]CollectionMark, 0, len(listed))
	for name, entry := range listed {
		marks = append(marks, newMark(name, entry))
	}
	slices.SortFunc(marks, func(a, b CollectionMark) int { return strings.Compare(a.Collection, b.Collection) })
	return marks, revision, nil
}

// Mark returns the mark of a single collection, and the revision since which it is the same except for Passed. Without a mark, State is empty.
//
// Whoever sends documents to a replica must make sure that the replica has marks of at least this revision, before and after the documents of
// the collection are read. Otherwise, it could take a document of a new collection for one of an earlier collection with the same name.
func (s *Source) Mark(collection string) (mark CollectionMark, revision uint64, err error) {
	end, err := s.repository.lifetime.begin()
	if err != nil {
		return CollectionMark{}, 0, err
	}
	defer end()
	entry, revision := s.repository.folder.Mark(collection)
	return newMark(collection, entry), revision, nil
}

// MarksRevision returns the revision of the marks. It is never 0, rises whenever a collection is deleted, restored or removed for ever, and
// begins again when the database is opened. changed is closed with the next such change.
func (s *Source) MarksRevision() (revision uint64, changed <-chan struct{}, err error) {
	end, err := s.repository.lifetime.begin()
	if err != nil {
		return 0, nil, err
	}
	defer end()
	revision, changed = s.repository.folder.MarksRevision()
	return revision, changed, nil
}

// Takeover is what Replica.TakeOver did, in alphabetical order.
type Takeover struct {
	// Restored are collections that were deleted and are in use again. They have what the replica had, which can be nothing.
	Restored []string
	// Removed are collections whose files are gone, because the main copy ended the deletion. It can have another one with the name.
	Removed []string
	// Missed are collections that the main copy removed for ever without the replica having heard of that deletion before, or after the replica
	// has carried it out already and got a newer collection with the name. It keeps their files, because nobody knows what happened.
	Missed []string
	// Blocked are collections whose files must be removed and could not be. Err says why, and what the owner can do. Until another call of
	// TakeOver succeeds, nothing can be stored under the name.
	Blocked []CollectionState
}

func entriesOf(marks []CollectionMark) map[string]register.Entry {
	byName := make(map[string]register.Entry, len(marks))
	for _, mark := range marks {
		byName[mark.Collection] = register.Entry{
			State: register.State(mark.State), DeletedAt: mark.DeletedAt, Passed: mark.Passed, FinalDeletedAt: mark.FinalDeletedAt,
		}
	}
	return byName
}

// HasNewMarks reports whether TakeOver would change more than the time that has passed since a deletion. Another attempt to remove files is
// nothing new.
func (r *Replica) HasNewMarks(marks []CollectionMark) bool {
	return r.database.repository.folder.HasNewMarks(entriesOf(marks))
}

// TakeOver does with the collections of the replica what the marks say about those of the main copy. The marks must be from Source.Marks of the
// main copy that was given to Follow, with a position that was reached after they were read.
//
// A collection without a mark stays as it is, because nobody knows what became of it. TakeOver removes files in one case only: the replica has
// taken over a deletion that it has not carried out before, and FinalDeletedAt says that exactly this one cannot be taken back.
//
// If a removal succeeds that was blocked before, HasNewMarks can return true again for the same marks, and TakeOver must be called once more.
// After an error, a part can be done, and TakeOver must be called again with the same marks or later ones.
func (r *Replica) TakeOver(marks []CollectionMark) (Takeover, error) {
	repository := r.database.repository
	end, err := repository.beginInPlace()
	if err != nil {
		return Takeover{}, err
	}
	defer end()
	if err := r.check(); err != nil {
		return Takeover{}, err
	}
	taken, err := repository.folder.TakeOver(entriesOf(marks))
	done := Takeover{
		Restored: slices.Sorted(slices.Values(taken.Restored)), Removed: slices.Sorted(slices.Values(taken.Removed)),
		Missed: slices.Sorted(slices.Values(taken.Missed)),
	}
	for _, name := range slices.Sorted(maps.Keys(taken.Blocked)) {
		done.Blocked = append(done.Blocked, CollectionState{Name: name, Err: explain(name, taken.Blocked[name])})
	}
	if errors.Is(err, shelf.ErrClosed) {
		return done, ErrClosed
	}
	if err != nil {
		return done, err
	}
	return done, r.forgetNotes(marks)
}

// forgetNotes ends what is recorded about collections that somebody deleted on purpose.
func (r *Replica) forgetNotes(marks []CollectionMark) error {
	entries, err := r.database.repository.folder.Listed()
	if err != nil {
		return err
	}
	isDeleted := make(map[string]bool)
	for _, mark := range marks {
		isDeleted[mark.Collection] = mark.State != MarkLive
	}
	// The owner can also have moved the folder out of the replica, which does not change the list.
	isGone := func(name string) bool {
		return entries[name].State == register.Gone ||
			isDeleted[name] && errors.Is(r.database.Collection(name).Check(), ErrNotFound)
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	state := r.identity.State()
	kept := slices.DeleteFunc(r.Kept(), isGone)
	missing := slices.DeleteFunc(r.MissingOnMain(), func(name string) bool { return isDeleted[name] })
	if len(kept) == len(state.Kept) && len(missing) == len(state.Missing) {
		return nil
	}
	return identityError(r.identity.Change(func(state *identity.State) { state.Kept, state.Missing = kept, missing }))
}
