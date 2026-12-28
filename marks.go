package opendivdb

import (
	"crypto/rand"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

// collectionMarks recognises the folders of collections. A collection can be a link to another volume or a place where one is
// connected, and without the volume its documents look as if they were deleted. So each folder has a random mark in it, which
// is also recorded in the identity file of the database.
type collectionMarks struct {
	store *storage.Store

	mutex sync.Mutex
	// recorded has the marks by the names of the folders. It is empty as long as the database has no identity file.
	recorded map[string]string
}

func newCollectionMarks(store *storage.Store) *collectionMarks {
	return &collectionMarks{store: store, recorded: make(map[string]string)}
}

// load takes over the marks from the identity file.
func (m *collectionMarks) load(file *identity.File) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	maps.Copy(m.recorded, file.State().Marks)
}

func (m *collectionMarks) of(collection string) (mark string, recorded bool) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	mark, recorded = m.recorded[collection]
	return mark, recorded
}

func (m *collectionMarks) collections() []string {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return slices.Sorted(maps.Keys(m.recorded))
}

// check returns ErrUnavailable if the folder does not have the recorded mark. It returns nil if none is recorded.
func (m *collectionMarks) check(collection string) error {
	want, recorded := m.of(collection)
	if !recorded {
		return nil
	}
	mark, err := m.store.Mark(collection)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrUnavailable, collection, err)
	}
	if mark != want {
		return fmt.Errorf("%w: %s", ErrUnavailable, collection)
	}
	return nil
}

// put marks the folder and records the mark. It must only be called if none is recorded and the folder has documents, so that
// it is certainly the right folder.
func (m *collectionMarks) put(collection string, file *identity.File) error {
	// The folder can already have a mark, because a disk that ignores case leads to it under another name too, or because
	// recording it failed.
	mark, err := m.store.Mark(collection)
	if err != nil {
		return err
	}
	if mark == "" {
		mark = rand.Text()
	}
	if err := m.store.SetMark(collection, mark); err != nil {
		return err
	}
	err = file.Change(func(state *identity.State) {
		if state.Marks == nil {
			state.Marks = make(map[string]string)
		}
		state.Marks[collection] = mark
	})
	if err != nil {
		return identityError(err)
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.recorded[collection] = mark
	return nil
}
