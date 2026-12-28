package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
)

// Source is what a program needs to know about a database to copy it to a replica. It is safe for concurrent use.
type Source struct {
	repository *repository
	identity   *identity.File

	// mutex is held while a collection is marked.
	mutex sync.Mutex
}

// Source returns the Source of the database. The first call for a folder creates its identity file. Source returns ErrReplica
// for the database of a replica, and ErrIdentity if the file is damaged.
func (d *Database) Source() (*Source, error) {
	if d.repository.readOnly {
		return nil, fmt.Errorf("copying database: %w", ErrReplica)
	}
	d.sourceMutex.Lock()
	defer d.sourceMutex.Unlock()
	if d.source != nil {
		return d.source, nil
	}
	file, err := identity.Load(d.folder)
	if errors.Is(err, identity.ErrMissing) {
		file, err = identity.Create(d.folder, identity.State{ID: rand.Text(), Role: identity.Main})
	}
	if err != nil {
		return nil, fmt.Errorf("copying database: %w", identityError(err))
	}
	d.repository.marks.load(file)
	d.source = &Source{repository: d.repository, identity: file}
	return d.source, nil
}

// ID returns the random name of the database, which stays the same as long as its folder exists.
func (s *Source) ID() string {
	return s.identity.State().ID
}

// Check returns ErrIdentity if the folder is no longer the one that was opened, for example because its volume was
// disconnected. It does not look at the collections, see CheckCollection.
func (s *Source) Check() error {
	return identityError(s.identity.Check())
}

// MarkCollection puts a mark into the folder of a collection that has documents, unless one is already recorded for it. It
// reports whether the collection has a recorded mark now. From then on, a missing document of the collection counts as
// deleted only if the folder still has the mark.
func (s *Source) MarkCollection(name string) (marked bool, err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, recorded := s.repository.marks.of(name); recorded {
		return true, nil
	}
	hasDocuments, err := s.repository.hasDocuments(name)
	if err != nil || !hasDocuments {
		return false, err
	}
	if err := s.repository.marks.put(name, s.identity); err != nil {
		return false, err
	}
	return true, nil
}

// CheckCollection returns ErrUnavailable if the collection has a recorded mark and its folder does not have it, for example
// because the volume of a linked collection is not connected.
func (s *Source) CheckCollection(name string) error {
	return s.repository.marks.check(name)
}
