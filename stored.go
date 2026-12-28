package opendivdb

import (
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
)

// CollectionState is a collection of a database. Err is nil, or says why the collection cannot be used at the moment.
type CollectionState struct {
	Name string
	Err  error
}

// Collections returns all collections in alphabetical order, also those that are there but cannot be used: links that lead
// nowhere, folders without permission to read them, and those that Source.CheckCollection reports. Their error is
// ErrUnavailable.
func (d *Database) Collections() ([]CollectionState, error) {
	return d.repository.collections()
}

// StoredDocument is a document together with the name of its file. The name can differ from the ID in letter case or in how
// Unicode builds the letters, because some disks keep the old name when a file is replaced.
type StoredDocument struct {
	Document
	FileName string
}

// All goes through the documents in the order of their file names. Unlike Documents, it holds only one of them in memory,
// reads it from the drive in any case, and goes on after an unreadable one. An unreadable document comes with ErrUnreadable
// and has only Collection and FileName. An error without FileName means that the collection cannot be listed.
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
			document, err := c.repository.load(c.name, name)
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

// Stored returns the document in the file called fileName. It reads the file in any case and leaves the documents in memory
// alone. It returns ErrNotFound only if the document was certainly deleted, and ErrUnavailable if the folder of the
// collection is not the one that has its mark. Without a mark, it cannot tell the two apart and returns ErrNotFound.
func (c *Collection) Stored(fileName string) (Document, error) {
	return c.repository.stored(c.name, fileName)
}

func (r *repository) stored(collection, fileName string) (Document, error) {
	document, err := r.load(collection, fileName)
	if !errors.Is(err, ErrNotFound) {
		return document, err
	}
	// The volume with the folder can disappear or come back at any time. So the document is missing only if it is missing
	// between two moments at which the folder is the right one.
	if err := r.marks.check(collection); err != nil {
		return Document{}, err
	}
	document, err = r.load(collection, fileName)
	if errors.Is(err, ErrNotFound) {
		if err := r.marks.check(collection); err != nil {
			return Document{}, err
		}
	}
	return document, err
}

func (r *repository) collections() ([]CollectionState, error) {
	folders, err := r.store.Folders()
	if err != nil {
		return nil, err
	}
	states := make([]CollectionState, 0, len(folders))
	listed := make(map[string]struct{}, len(folders))
	for _, folder := range folders {
		if folder.Err != nil && mayBeOtherFile(folder.Name) {
			continue // Programs use links that lead nowhere as locks, and operating systems have protected folders.
		}
		state := CollectionState{Name: folder.Name}
		if folder.Err != nil {
			state.Err = fmt.Errorf("%w: %s: %w", ErrUnavailable, folder.Name, folder.Err)
		} else {
			state.Err = r.marks.check(folder.Name)
		}
		states = append(states, state)
		listed[folder.Name] = struct{}{}
	}
	for _, collection := range r.marks.collections() {
		if _, found := listed[collection]; found {
			continue
		}
		// A folder that is spelled differently now is already in the list.
		if name, err := r.store.FolderName(collection); err == nil && name != collection {
			continue
		}
		states = append(states, CollectionState{Name: collection, Err: r.marks.check(collection)})
	}
	slices.SortFunc(states, func(first, second CollectionState) int { return strings.Compare(first.Name, second.Name) })
	return states, nil
}
