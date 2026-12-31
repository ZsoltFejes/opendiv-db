package opendivdb

import (
	"errors"
	"iter"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// CollectionState is a collection of a database. Err is nil, or says why it cannot be used at the moment.
type CollectionState struct {
	Name string
	Err  error
}

// Collections returns all collections in alphabetical order, also those that cannot be used, for example because their files are damaged or
// nobody may read them, or because they are missing although nobody deleted them. Their error is ErrUnavailable. Deleted collections are not
// returned, see DeletedCollections, and neither are folders that the database did not create, see UnlistedFolders. Collections tries to open
// those that could not be opened before, so the volume of a collection that is there again is noticed.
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
		if errors.Is(problem, ErrNotFound) || errors.Is(problem, ErrCollectionDeleted) {
			continue // It has gone since.
		}
		states = append(states, CollectionState{Name: state.Name, Err: problem})
	}
	return states, nil
}

// UnlistedFolders returns the folders that were in the folder of the database when it was opened, but not in its list of the collections, in
// alphabetical order. That includes files of a collection that somebody put in the place of one that was removed for ever. Only the database
// creates collections, so it never uses such a folder. As long as it has files, or cannot be read, creating a collection with its name returns
// ErrUnavailable. If it is empty, there can be a new collection in it. A folder is not returned any more once the list has something new about
// its name.
//
// Folders whose name begins with a dot or ends in .tmp usually belong to other programs. They are only returned if they have files of a
// collection.
func (d *Database) UnlistedFolders() ([]string, error) {
	end, err := d.repository.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	return d.repository.folder.Unlisted(), nil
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
