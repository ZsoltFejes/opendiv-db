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

// Source is what a program needs to know about a database to copy it to a replica. It is safe for concurrent use.
type Source struct {
	repository *repository
	identity   *identity.File

	// mutex is held while a collection is marked or the position changes.
	mutex sync.Mutex
	// run is the ID of the run of this Source. It is empty before the first call of Advance.
	run string
}

// Source returns the Source of the database. The first call for a folder creates its identity file. Source returns ErrReplica
// for the database of a replica, and ErrIdentity if the file is damaged.
func (d *Database) Source() (*Source, error) {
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
	if file.State().Role != identity.Main {
		return nil, fmt.Errorf("copying database: %w: %s", ErrReplica, d.folder)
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
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.check()
}

// check is called with the mutex held. Two programs should not use a folder at once, but they can overlap for a moment while
// the next version of a program starts. So it takes over what another program added to the identity file.
func (s *Source) check() error {
	err := s.identity.Check()
	if errors.Is(err, identity.ErrReplaced) {
		if err = s.identity.Reload(); err == nil {
			s.repository.marks.load(s.identity)
		}
	}
	return identityError(err)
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
	if err := s.check(); err != nil {
		return false, err
	}
	return s.repository.marks.put(name, s.identity, func() (bool, error) { return s.repository.hasDocuments(name) })
}

// CheckCollection returns ErrUnavailable if the folder of the collection does not have the recorded mark, for example because
// the volume of a linked collection is not connected, or if the folder is there but cannot be read.
func (s *Source) CheckCollection(name string) error {
	return s.repository.marks.check(name)
}

// Advance returns a new position, which is on the drive before Advance returns. Whoever sends documents to a replica must read
// them first, then call Advance, and send the position with them. Then a folder that was restored to an earlier state has
// never reached the position of a document that it does not have.
func (s *Source) Advance() (Position, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if err := s.check(); err != nil {
		return Position{}, err
	}
	if last := s.identity.LastRun(); s.run != "" && last.ID == s.run {
		if err := s.identity.SetCount(last.Count + 1); err != nil {
			return Position{}, identityError(err)
		}
		return Position{Run: s.run, Count: last.Count + 1}, nil
	}
	// Only the counter of the last run can be raised, so this Source needs a new run if another one added its own.
	s.run = rand.Text()
	err := s.identity.Change(func(state *identity.State) {
		state.Runs = append(state.Runs, identity.Run{ID: s.run, Count: 1})
		if surplus := len(state.Runs) - runLimit; surplus > 0 {
			state.Runs = state.Runs[surplus:]
		}
	})
	if err != nil {
		return Position{}, identityError(err)
	}
	return Position{Run: s.run, Count: 1}, nil
}

// Reached reports whether the database was at position before. If not, it was restored to an earlier state, or it is another
// database, or it was opened 10,000 times since.
func (s *Source) Reached(position Position) bool {
	return slices.ContainsFunc(s.identity.State().Runs, func(run identity.Run) bool {
		return run.ID == position.Run && run.Count >= position.Count
	})
}
