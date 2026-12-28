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

// check returns ErrUnavailable if the folder does not have the recorded mark. If none is recorded, it only returns an error
// for a link that leads nowhere and a folder that cannot be read.
func (m *collectionMarks) check(collection string) error {
	want, recorded := m.of(collection)
	if !recorded {
		if err := m.store.CheckFolder(collection); err != nil {
			return fmt.Errorf("%w: %s: %w", ErrUnavailable, collection, err)
		}
		return nil
	}
	return m.compare(collection, want)
}

func (m *collectionMarks) compare(collection, want string) error {
	mark, err := m.store.Mark(collection)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrUnavailable, collection, err)
	}
	if mark != want {
		return fmt.Errorf("%w: its folder is missing or not the one with its documents: %s", ErrUnavailable, collection)
	}
	return nil
}

// put marks the folder if it has documents, and records the mark. It must only be called if none is recorded.
func (m *collectionMarks) put(collection string, file *identity.File, hasDocuments func() (bool, error)) (marked bool, err error) {
	if found, err := hasDocuments(); err != nil || !found {
		return false, err
	}
	mark, err := m.store.Mark(collection)
	if err != nil {
		return false, err
	}
	// A disk that ignores case leads to the same folder under several names. They all get its mark. A mark that is not
	// recorded can be anywhere, also in an empty folder that remains without the volume, so it is replaced.
	if mark == "" || !m.isRecorded(mark) {
		mark = rand.Text()
		if err := m.store.SetMark(collection, mark); err != nil {
			return false, err
		}
	}
	// The volume can have disappeared since the documents were seen. Then an empty folder has the mark now, and recording it
	// would make all documents look deleted.
	found, err := hasDocuments()
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("%w: its documents disappeared: %s", ErrUnavailable, collection)
	}
	if err := m.compare(collection, mark); err != nil {
		return false, err
	}
	err = file.Change(func(state *identity.State) {
		if state.Marks == nil {
			state.Marks = make(map[string]string)
		}
		state.Marks[collection] = mark
	})
	if err != nil {
		return false, identityError(err)
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.recorded[collection] = mark
	return true, nil
}

func (m *collectionMarks) isRecorded(mark string) bool {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, recorded := range m.recorded {
		if recorded == mark {
			return true
		}
	}
	return false
}
