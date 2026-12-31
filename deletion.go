package opendivdb

import (
	"errors"
	"math"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

const (
	// KeepForever as Config.KeepDeleted means that the files of deleted collections are never removed, except if their removal has begun
	// already.
	KeepForever time.Duration = math.MaxInt64

	defaultKeepDeleted  = 90 * 24 * time.Hour
	shortestKeepDeleted = 24 * time.Hour
	// timeNoteInterval is how often the time of deleted collections is written down. A crash can lose as much of it.
	timeNoteInterval = time.Hour
	// deletedCollections stands for all deleted collections, and for the list of the collections, in the requests to the maintainer. No
	// collection can have this name.
	deletedCollections = ""
)

// MarkState says what became of a collection.
type MarkState string

const (
	// MarkLive says that nobody deleted the collection. It can be missing nevertheless, or its creation has not ended yet.
	MarkLive = MarkState(register.Live)
	// MarkDeleted says that the collection was deleted and can be restored.
	MarkDeleted = MarkState(register.Deleted)
	// MarkRemoving says that the time is over in which the collection can be restored, and that its files are being removed.
	MarkRemoving = MarkState(register.Removing)
	// MarkGone says that the collection was removed for ever, and that there is no other one with this name.
	MarkGone = MarkState(register.Gone)
)

// DeletedCollection is a collection that somebody deleted, and that can be restored.
type DeletedCollection struct {
	Name string
	// DeletedAt is when it was deleted, by the clock of the computer.
	DeletedAt time.Time
	// TimeLeft is for how long the collection can still be restored, counted only while the database is open. It is KeepForever if there is no
	// end, and 0 if its files can be removed at any moment.
	TimeLeft time.Duration
	// Documents is how many documents the collection had when it was deleted, or -1 if nobody knows it.
	Documents int
	// IsMissing is true if the files of the collection were not there when it was deleted. RestoreCollection brings nothing back then,
	// unless the files come back, so the collection is missing afterwards.
	IsMissing bool
}

// documentsOf returns -1 if nobody knows the number.
func documentsOf(count int, isCounted bool) int {
	if !isCounted {
		return -1
	}
	return count
}

// DeleteCollection deletes a collection with all its documents. From then on, everybody who uses it gets ErrCollectionDeleted, and also
// Collections does not return it any more. RestoreCollection can bring it back for the time of Config.KeepDeleted. Then its files are removed,
// and there can be a new collection with this name, or with a similar one.
//
// DeleteCollection returns ErrNotFound if there is no such collection, and nil if it is deleted already, which does not start the time again. A
// collection that is unavailable or missing can be deleted too. If the error is ErrCollectionDeleted, the collection was deleted, but its
// latest writes may not be on the drive.
func (d *Database) DeleteCollection(name string) error {
	return d.repository.changeCollection(name, d.repository.folder.Delete)
}

// RestoreCollection brings a deleted collection back, with all documents. It returns nil if the collection is not deleted, and ErrNotFound if
// there is none or if the time of Config.KeepDeleted is over. A collection that could not be used when it was deleted comes back like that:
// Collections says why.
func (d *Database) RestoreCollection(name string) error {
	return d.repository.changeCollection(name, d.repository.folder.Restore)
}

// DeletedCollections returns the collections that RestoreCollection can bring back, in alphabetical order.
func (d *Database) DeletedCollections() ([]DeletedCollection, error) {
	end, err := d.repository.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	deletions := d.repository.folder.Deletions()
	collections := make([]DeletedCollection, 0, len(deletions))
	for _, deleted := range deletions {
		if !deleted.IsRemoving {
			collections = append(collections, DeletedCollection{
				Name: deleted.Name, DeletedAt: deleted.DeletedAt, TimeLeft: max(0, d.repository.timeLeft(deleted)),
				Documents: documentsOf(deleted.Documents, deleted.IsCounted), IsMissing: deleted.IsAbsent,
			})
		}
	}
	return collections, nil
}

// changeCollection calls change, which deletes or restores a collection.
func (r *repository) changeCollection(name string, change func(name string) error) error {
	end, err := r.lifetime.begin()
	if err != nil {
		return err
	}
	defer end()
	err = change(name)
	r.maintainer.request(deletedCollections) // Also after an error, because the collection can be deleted nevertheless.
	return explain(name, err)
}

// timeLeft is not positive if the time is over.
func (r *repository) timeLeft(deleted folder.Deletion) time.Duration {
	if r.keepDeleted == KeepForever {
		return KeepForever
	}
	return r.keepDeleted - deleted.Passed
}

// maintainDeleted removes the files of deleted collections whose time is over, and writes down how much of the time of the others has passed.
// It also writes the list of the collections again if a change of it failed. It is called by the maintainer, and asks it for the next call.
func (r *repository) maintainDeleted() error {
	problems := []error{r.folder.SettleList()}
	deletions := r.folder.Deletions()
	if len(deletions) == 0 {
		return errors.Join(problems...)
	}
	isOver := func(deleted folder.Deletion) bool { return r.timeLeft(deleted) <= 0 }
	next := timeNoteInterval
	for _, deleted := range deletions {
		if err := r.lifetime.check(); err != nil { // Removing can take long, and Close waits for this.
			return err
		}
		if deleted.IsRemoving || isOver(deleted) {
			problems = append(problems, r.folder.Remove(deleted.Name, isOver))
		} else {
			next = min(next, r.timeLeft(deleted))
		}
	}
	if untilNote := timeNoteInterval - time.Since(r.timeNotedAt); untilNote <= 0 {
		r.timeNotedAt = time.Now()
		problems = append(problems, r.folder.NoteTime())
	} else {
		next = min(next, untilNote)
	}
	r.maintainer.requestIn(deletedCollections, next)
	return errors.Join(problems...)
}
