package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
)

// runLimit is the number of runs that a database remembers.
const runLimit = 10_000

// Position is a point in the history of a database that is copied to replicas. A run is a time during which it was open, and
// Count rises each time it sends something to a replica.
type Position struct {
	Run   string
	Count uint64
}

func lastPosition(file *identity.File) Position {
	last := file.LastRun()
	return Position{Run: last.ID, Count: last.Count}
}

// Source is what a program needs to know about a database to copy it to a replica. It is safe for concurrent use.
type Source struct {
	repository *repository
	identity   *identity.File

	// mutex is held while a collection is marked or the position changes.
	mutex sync.Mutex
	// started is true after the run of this Source was added to the identity file.
	started bool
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

// Advance returns a new position, which is on the drive before Advance returns. Whoever sends documents to a replica must read
// them first, then call Advance, and send the position with them. Then a folder that was restored to an earlier state has
// never reached the position of a document that it does not have.
func (s *Source) Advance() (Position, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.started {
		if err := s.identity.SetCount(s.identity.LastRun().Count + 1); err != nil {
			return Position{}, identityError(err)
		}
		return lastPosition(s.identity), nil
	}
	err := s.identity.Change(func(state *identity.State) {
		state.Runs = append(state.Runs, identity.Run{ID: rand.Text(), Count: 1})
		if surplus := len(state.Runs) - runLimit; surplus > 0 {
			state.Runs = state.Runs[surplus:]
		}
	})
	if err != nil {
		return Position{}, identityError(err)
	}
	s.started = true
	return lastPosition(s.identity), nil
}

// Reached reports whether the database was at position before. If not, it was restored to an earlier state, or it is another
// database, or it was opened 10,000 times since.
func (s *Source) Reached(position Position) bool {
	return slices.ContainsFunc(s.identity.State().Runs, func(run identity.Run) bool {
		return run.ID == position.Run && run.Count >= position.Count
	})
}
