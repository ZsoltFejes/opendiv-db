package opendivdb

import (
	"errors"
	"iter"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// CollectionState is a collection of a database, or a folder that can be one. Err is nil, or says why it cannot be used at the moment.
type CollectionState struct {
	Name string
	Err  error
}

// Collections returns all collections in alphabetical order, also those that are there but cannot be used, for example links that lead
// nowhere, folders without permission to read them, and collections that are missing although nobody deleted them. Their error is
// ErrUnavailable. Deleted collections are not returned, see DeletedCollections. Collections tries to open those that could not be opened before,
// and looks again for folders that were empty or missing when the database was opened, so a volume that is there again is noticed.
func (d *Database) Collections() ([]CollectionState, error) {
	end, err := d.repository.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	d.repository.folder.LookAgain()
	found := d.repository.folder.States()
	states := make([]CollectionState, 0, len(found))
	for _, state := range found {
		problem := d.repository.check(state.Name)
		switch {
		case errors.Is(problem, ErrInvalidName):
			problem = explain(state.Name, state.Err) // This says that there are files that nobody can use.
		case errors.Is(problem, ErrNotFound), errors.Is(problem, ErrCollectionDeleted):
			continue // It has gone since.
		}
		states = append(states, CollectionState{Name: state.Name, Err: problem})
	}
	return states, nil
}

// Check returns nil if there is a collection with exactly this name and its folder is in its place. Otherwise it returns ErrNotFound or
// ErrUnavailable.
func (c *Collection) Check() error {
	end, err := c.repository.lifetime.begin()
	if err != nil {
		return err
	}
	defer end()
	return c.repository.check(c.name)
}

// check is called while a call of the lifetime is running.
func (r *repository) check(collection string) error {
	return explain(collection, r.use(collection, r.folder.Collection, (*shelf.Shelf).CheckFolder))
}

// Place is where All returns a document: in the order of Hash, and of ID if two documents have the same Hash.
type Place struct {
	Hash uint64
	ID   string
}

// PlaceOf returns the place of a document. It does not have to exist.
func PlaceOf(id string) Place {
	return Place{Hash: part.Hash(id), ID: id}
}

// All goes through the documents in the order of their places. Unlike Documents, it holds only one of them in memory and goes on after
// documents that cannot be read. These come as a DamageError, with a Document that has only Collection. Any other error is the last thing
// that comes, for example ErrCollectionDeleted if the collection is deleted meanwhile. Documents that change meanwhile can come in their earlier
// or later state. A collection that does not exist has none.
func (c *Collection) All() iter.Seq2[Document, error] {
	return c.AllAfter(Place{})
}

// AllAfter does the same as All for the documents behind a place.
func (c *Collection) AllAfter(place Place) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		opened, err := c.repository.find(c.name)
		if errors.Is(err, ErrNotFound) {
			return
		}
		if err != nil {
			yield(Document{Collection: c.name}, err)
			return
		}
		// The caller can take long for each document, so Close does not wait for it. The shelf returns an error after that.
		for stored, err := range opened.After(place.Hash, place.ID) {
			document := Document{Collection: c.name}
			if err == nil {
				document = documentFrom(c.name, stored)
			}
			if errors.Is(err, shelf.ErrClosed) && c.repository.lifetime.check() == nil {
				err = ErrCollectionDeleted // It can be restored by now, but what the shelf had not returned yet is missing.
			}
			if !yield(document, explain(c.name, err)) {
				return
			}
		}
	}
}

func (r *repository) find(collection string) (*shelf.Shelf, error) {
	end, err := r.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	opened, err := r.folder.Collection(collection)
	return opened, explain(collection, err)
}
