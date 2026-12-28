package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
)

// Position is a point in the history of a main copy. A run is a time during which the main copy was open, and Count rises
// each time it tells a backup about its documents.
type Position struct {
	Run   string
	Count uint64
}

// Replica is a database that only follows another one. Its documents change through its own methods and in no other way. It
// is safe for concurrent use.
type Replica struct {
	database *Database
	identity *identity.File

	// mutex is held while a document is stored or removed.
	mutex sync.Mutex
	// exactCollections has the collections that have a folder with exactly the same name.
	exactCollections map[string]struct{}
}

// OccupiedError reports that a replica cannot store a document, because its disk treats two names as the same one, and the
// other one is taken. Such names differ only in letter case or in how Unicode builds the letters.
type OccupiedError struct {
	// Collection and ID are the names of the document that is there. ID is empty if the collection itself has the name of
	// another one.
	Collection, ID string
}

func (e *OccupiedError) Error() string {
	if e.ID == "" {
		return fmt.Sprintf("the disk cannot tell the collection apart from %q", e.Collection)
	}
	return fmt.Sprintf("the disk cannot tell the document apart from %s/%s", e.Collection, e.ID)
}

// OpenReplica returns the replica described by config. The folder must be one that OpenReplica created before, or have
// nothing in it except files whose names start with a dot; otherwise OpenReplica returns ErrNotReplica.
func OpenReplica(config Config) (*Replica, error) {
	if err := config.validate(); err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	// A relative path would lead to another folder after the program changes its working directory.
	folder, err := filepath.Abs(config.Path)
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	config.Path = folder
	file, err := loadReplicaIdentity(folder)
	if errors.Is(err, identity.ErrMissing) {
		err = checkUnused(folder)
	}
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	database, err := newDatabase(config)
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	database.repository.readOnly = true
	if file == nil {
		file, err = identity.Create(folder, identity.State{ID: rand.Text(), Role: identity.Backup})
		if err != nil {
			return nil, fmt.Errorf("opening replica: %w", err)
		}
	}
	return &Replica{database: database, identity: file, exactCollections: make(map[string]struct{})}, nil
}

// checkUnused returns ErrNotReplica if the folder has anything in it that may belong to somebody.
func checkUnused(folder string) error {
	entries, err := os.ReadDir(folder)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		// Operating systems leave hidden files such as .DS_Store behind.
		if !entry.Type().IsRegular() || !strings.HasPrefix(entry.Name(), ".") {
			return fmt.Errorf("%w: %s has %q in it", ErrNotReplica, folder, entry.Name())
		}
	}
	return nil
}

// Database returns the documents for reading. Its methods that change documents return ErrReadOnly.
func (r *Replica) Database() *Database {
	return r.database
}

// Position returns the ID of the main copy and the position that were last given to Follow. They are empty for a new replica.
func (r *Replica) Position() (source string, position Position) {
	state := r.identity.State()
	return state.Source, lastPosition(state)
}

func lastPosition(state identity.State) Position {
	if len(state.Runs) == 0 {
		return Position{}
	}
	last := state.Runs[len(state.Runs)-1]
	return Position{Run: last.ID, Count: last.Count}
}

// Follow records that the replica is about to get documents that the main copy source sent at position. The record is on the
// drive when Follow returns. So the replica never has a document from a later position than the recorded one.
func (r *Replica) Follow(source string, position Position) error {
	state := r.identity.State()
	if state.Source == source && lastPosition(state).Run == position.Run {
		return identityError(r.identity.SetCount(position.Count))
	}
	return identityError(r.identity.Change(func(state *identity.State) {
		state.Source = source
		state.Runs = []identity.Run{{ID: position.Run, Count: position.Count}}
	}))
}

// Check returns ErrIdentity if the folder is no longer the one that was opened, for example because its volume was
// disconnected or because of Promote.
func (r *Replica) Check() error {
	return identityError(r.identity.Check())
}

// Store takes over a document of the main copy with its time, whatever the replica has instead. It returns an OccupiedError if
// the disk has another document in this place, and ErrIdentity under the same conditions as Check.
func (r *Replica) Store(document Document) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if err := r.Check(); err != nil {
		return err
	}
	folder, err := r.folderName(document.Collection)
	if err != nil {
		return err
	}
	if folder != document.Collection {
		return &OccupiedError{Collection: folder}
	}
	if err := r.database.repository.storeCopy(document); err != nil {
		return err
	}
	r.exactCollections[document.Collection] = struct{}{}
	return nil
}

// Remove removes the document with exactly this ID. If the replica does not have it, that is not an error. An unreadable file
// is removed if it has exactly the name of the document.
func (r *Replica) Remove(collection, id string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if err := r.Check(); err != nil {
		return err
	}
	folder, err := r.folderName(collection)
	if err != nil {
		return err
	}
	if folder != collection {
		return nil
	}
	return r.database.repository.removeCopy(collection, id)
}

// folderName is called with the mutex held.
func (r *Replica) folderName(collection string) (string, error) {
	if _, exact := r.exactCollections[collection]; exact {
		return collection, nil
	}
	return r.database.repository.store.FolderName(collection)
}

// Promote turns the folder of a replica into an ordinary database, which programs can open with Open and write to. The
// replica must not be open. Promote returns ErrNotReplica for every other folder.
func Promote(path string) error {
	file, err := loadReplicaIdentity(path)
	if errors.Is(err, identity.ErrMissing) {
		err = fmt.Errorf("%w: %w", ErrNotReplica, err)
	}
	if err != nil {
		return fmt.Errorf("promoting replica: %w", err)
	}
	// The new ID keeps other replicas of the old main copy from following this one by mistake.
	err = file.Change(func(state *identity.State) { *state = identity.State{ID: rand.Text(), Role: identity.Main} })
	if err != nil {
		return fmt.Errorf("promoting replica: %w", identityError(err))
	}
	return nil
}

// loadReplicaIdentity returns identity.ErrMissing for a folder without the file, and ErrNotReplica for that of a main copy.
func loadReplicaIdentity(folder string) (*identity.File, error) {
	file, err := identity.Load(folder)
	if errors.Is(err, identity.ErrMissing) {
		return nil, err
	}
	if err != nil {
		return nil, identityError(err)
	}
	if file.State().Role != identity.Backup {
		return nil, fmt.Errorf("%w: %s is a main copy", ErrNotReplica, folder)
	}
	return file, nil
}

// identityError adds ErrIdentity to errors that say that the identity file is not the right one.
func identityError(err error) error {
	if errors.Is(err, identity.ErrMissing) || errors.Is(err, identity.ErrDamaged) || errors.Is(err, identity.ErrReplaced) {
		return fmt.Errorf("%w: %w", ErrIdentity, err)
	}
	return err
}
