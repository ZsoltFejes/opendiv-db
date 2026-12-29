package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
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
	identity *identity.File
	// repository is that of the database. After its end, another program can change the identity file.
	repository *repository

	// mutex is held while the position changes.
	mutex sync.Mutex
	// run is the ID of the run of this Source. It is empty before the first call of Advance.
	run string
}

// Source returns the Source of the database. The first call for a folder creates its identity file. Source returns ErrReplica
// for the database of a replica, and ErrIdentity if the file is damaged or the folder is no longer the one that was opened.
func (d *Database) Source() (*Source, error) {
	end, err := d.repository.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	d.sourceMutex.Lock()
	defer d.sourceMutex.Unlock()
	if d.source != nil {
		return d.source, nil
	}
	file, err := d.repository.identityInPlace(func() (*identity.File, error) {
		file, err := identity.Load(d.path)
		if errors.Is(err, identity.ErrMissing) {
			return identity.Create(d.path, identity.State{ID: rand.Text(), Role: identity.Main})
		}
		return file, err
	})
	if err != nil {
		return nil, fmt.Errorf("copying database: %w", identityError(err))
	}
	if file.State().Role != identity.Main {
		return nil, fmt.Errorf("copying database: %w: %s", ErrReplica, d.path)
	}
	d.source = &Source{identity: file, repository: d.repository}
	return d.source, nil
}

// ID returns the random name of the database, which stays the same as long as its folder exists.
func (s *Source) ID() string {
	return s.identity.State().ID
}

// Check returns ErrIdentity if the folder is no longer the one that was opened, for example because its volume was
// disconnected.
func (s *Source) Check() error {
	end, err := s.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	return identityError(s.identity.Check())
}

// LookForCollections tries to open all collections that cannot be used, for example because a volume was not there. Changes.Next returns those
// that can be used now. When LookForCollections returns, it has all that could be used when it was called. Otherwise, a collection is only
// tried again when somebody asks for it, and at most once a second. It returns ErrClosed after the end of the database.
func (s *Source) LookForCollections() error {
	end, err := s.repository.lifetime.begin()
	if err != nil {
		return err
	}
	defer end()
	s.repository.folder.LookNow()
	return nil
}

// Advance returns a new position, which is on the drive before Advance returns. Whoever sends documents to a replica must read
// them first, then call Advance, and send the position with them. Then a folder that was restored to an earlier state has
// never reached the position of a document that it does not have.
func (s *Source) Advance() (Position, error) {
	end, err := s.repository.beginInPlace()
	if err != nil {
		return Position{}, err
	}
	defer end()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if last := s.identity.LastRun(); s.run != "" && last.ID == s.run {
		if err := s.identity.SetCount(last.Count + 1); err != nil {
			return Position{}, identityError(err)
		}
		return Position{Run: s.run, Count: last.Count + 1}, nil
	}
	// This is known even if Change returns an error, because the run can be in the file then and must not be added again.
	s.run = rand.Text()
	err = s.identity.Change(func(state *identity.State) {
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
