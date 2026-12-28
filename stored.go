package opendivdb

import (
	"errors"
	"fmt"
	"iter"
	"slices"
)

// CollectionState is a collection of a database. Err is nil, or says why the collection cannot be used at the moment.
type CollectionState struct {
	Name string
	Err  error
}

// Collections returns all collections in alphabetical order, also those that are there but cannot be used: links that lead
// nowhere, and folders without permission to read them. Their error is ErrUnavailable.
func (d *Database) Collections() ([]CollectionState, error) {
	return d.repository.collections()
}

// Check returns nil if the collection has a folder with exactly this name that can be read. Otherwise it returns ErrNotFound or
// ErrUnavailable.
func (c *Collection) Check() error {
	err := c.repository.store.TryCollection(c.name)
	if err == nil || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidName) {
		return err
	}
	return unavailable(c.name, err)
}

func unavailable(collection string, reason error) error {
	return fmt.Errorf("%w: %s: %w", ErrUnavailable, collection, reason)
}

// StoredDocument is a document together with the name of its file. The name can differ from the ID in letter case or in how
// Unicode builds the letters, because some disks keep the old name when a file is replaced.
type StoredDocument struct {
	Document
	FileName string
}

// All goes through the documents in the order of their file names. Unlike Documents, it holds only one of them in memory,
// reads it from the drive in any case, and goes on after one that cannot be read. Such a document comes with an error, usually
// ErrUnreadable, and has only Collection and FileName. An error without FileName means that the collection cannot be listed.
func (c *Collection) All() iter.Seq2[StoredDocument, error] {
	return c.AllAfter("")
}

// AllAfter does the same as All for the files whose names come after fileName, which does not have to exist.
func (c *Collection) AllAfter(fileName string) iter.Seq2[StoredDocument, error] {
	return func(yield func(StoredDocument, error) bool) {
		names, err := c.repository.store.IDs(c.name)
		if err != nil {
			yield(StoredDocument{Document: Document{Collection: c.name}}, err)
			return
		}
		start, found := slices.BinarySearch(names, fileName)
		if found {
			start++
		}
		for _, name := range names[start:] {
			document, err := c.repository.loadUncached(c.name, name)
			if isNoDocument(name, err) {
				continue
			}
			if err != nil {
				document = Document{Collection: c.name}
			}
			if !yield(StoredDocument{Document: document, FileName: name}, err) {
				return
			}
		}
	}
}

// Stored returns the document in the file called fileName. Unlike Document, it reads the file in any case and leaves the
// documents in memory alone.
func (c *Collection) Stored(fileName string) (Document, error) {
	return c.repository.loadUncached(c.name, fileName)
}

func (r *repository) collections() ([]CollectionState, error) {
	folders, err := r.store.Folders()
	if err != nil {
		return nil, err
	}
	states := make([]CollectionState, 0, len(folders))
	for _, folder := range folders {
		state := CollectionState{Name: folder.Name}
		if folder.Err != nil {
			if mayBeOtherFile(folder.Name) {
				continue // Programs use links that lead nowhere as locks, and operating systems have protected folders.
			}
			state.Err = unavailable(folder.Name, folder.Err)
		}
		states = append(states, state)
	}
	return states, nil
}
