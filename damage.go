package opendivdb

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// DamageError reports documents that cannot be read: the one called ID, or if that is empty, all whose Place has a Hash from First to Last
// and that are not returned in another way. Nobody knows then which documents these are, or whether there are any. It is an ErrUnreadable.
//
// Writing a document again, or deleting it, repairs it.
type DamageError struct {
	Collection, ID string
	First, Last    uint64

	// files are the numbers of the damaged files, if more than one document is affected.
	files []uint64
	// isInUse says that no other file has taken the place of the last of the damaged files yet.
	isInUse bool
	// reason can be nil.
	reason error
}

// newDamageError returns an error of the storage as one of this package.
func newDamageError(collection string, damage *shelf.DamageError) *DamageError {
	return &DamageError{
		Collection: collection, ID: damage.ID, First: damage.First, Last: damage.Last,
		files: damage.Files, isInUse: damage.IsInUse, reason: damage.Reason,
	}
}

// stored returns the error of the storage from which this one was made.
func (e *DamageError) stored() *shelf.DamageError {
	return &shelf.DamageError{ID: e.ID, First: e.First, Last: e.Last, Files: e.files, IsInUse: e.isInUse, Reason: e.reason}
}

func (e *DamageError) Error() string {
	var text strings.Builder
	if e.ID != "" {
		fmt.Fprintf(&text, "%v: %s/%s", ErrUnreadable, e.Collection, e.ID)
	} else {
		fmt.Fprintf(&text, "%v: a part of %s, with hashes from %016x to %016x", ErrUnreadable, e.Collection, e.First, e.Last)
	}
	if len(e.files) > 0 {
		fmt.Fprintf(&text, ", because of the data files %v", e.files)
	}
	if e.reason != nil {
		fmt.Fprintf(&text, ": %v", e.reason)
	}
	return text.String()
}

// Is reports whether target is ErrUnreadable.
func (e *DamageError) Is(target error) bool { return target == ErrUnreadable }

func (e *DamageError) Unwrap() error { return e.reason }

// OccupiedError reports that a collection cannot be created, because something else is in its place. Usually that is a collection whose
// name differs only in letter case or in how Unicode builds the letters. Some disks treat such names as the same one, so no database can
// have both. It is an ErrInvalidName.
type OccupiedError struct {
	// Collection is the name of what is there. It is the name of the collection itself if that is not a folder.
	Collection string
}

func (e *OccupiedError) Error() string {
	return fmt.Sprintf("the place of the collection is taken by %q", e.Collection)
}

// Is reports whether target is ErrInvalidName.
func (e *OccupiedError) Is(target error) bool { return target == ErrInvalidName }

// explain turns an error of the storage into one of this package. It must look for damage first, because a damaged part of a collection
// that also cannot be changed is both.
func explain(collection string, err error) error {
	var damage *shelf.DamageError
	var occupied *folder.OccupiedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &damage):
		return newDamageError(collection, damage)
	case errors.As(err, &occupied):
		return fmt.Errorf("collection %q: %w", collection, &OccupiedError{Collection: occupied.Collection})
	case errors.Is(err, shelf.ErrClosed):
		return ErrClosed
	}
	return fmt.Errorf("collection %q: %w", collection, err)
}
