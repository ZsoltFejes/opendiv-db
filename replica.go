package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/storage"
)

// Replica is a database that only follows another one. Its documents change through its own methods and in no other way. It
// is safe for concurrent use.
type Replica struct {
	database *Database
	identity *identity.File

	// mutex is held while something in the folder changes.
	mutex sync.Mutex
	// exactCollections has the collections that have a folder with exactly the same name.
	exactCollections map[string]struct{}
}

// OccupiedError reports that a replica cannot store a document, because something else is in its place. Usually the disk
// treats two names as the same one, because they differ only in letter case or in how Unicode builds the letters.
type OccupiedError struct {
	// Collection and ID are the names of what is there. ID is empty if it is in the place of the whole collection. Both are
	// the names of the document itself if there is a folder instead of its file.
	Collection, ID string
}

func (e *OccupiedError) Error() string {
	if e.ID == "" {
		return fmt.Sprintf("its place on the disk is taken by %q", e.Collection)
	}
	return fmt.Sprintf("its place on the disk is taken by %q", e.Collection+"/"+e.ID)
}

// OpenReplica returns the replica described by config. The folder must be one that OpenReplica created before, or have
// nothing in it except files whose names start with a dot and the folder lost+found of a new Linux volume; otherwise
// OpenReplica returns ErrNotReplica.
func OpenReplica(config Config) (*Replica, error) {
	if err := config.validate(); err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	config, err := withAbsolutePath(config)
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	file, err := loadReplicaIdentity(config.Path)
	if errors.Is(err, identity.ErrMissing) {
		err = checkUnused(config.Path)
	}
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	database, err := newDatabase(config, readOnly)
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	if file == nil {
		file, err = identity.Create(config.Path, identity.State{ID: rand.Text(), Role: identity.Backup})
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
		isHiddenFile := entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), ".")
		if !isHiddenFile && entry.Name() != storage.LostAndFound {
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
	if len(state.Runs) == 0 {
		return state.Source, Position{}
	}
	last := state.Runs[len(state.Runs)-1]
	return state.Source, Position{Run: last.ID, Count: last.Count}
}

// Follow records that the replica is about to get documents that the main copy source sent at position. The record is on the
// drive when Follow returns. So the replica never has a document from a later position than the recorded one.
func (r *Replica) Follow(source string, position Position) error {
	if current, last := r.Position(); current == source && last.Run == position.Run {
		return identityError(r.identity.SetCount(position.Count))
	}
	return identityError(r.identity.Change(func(state *identity.State) {
		state.Source = source
		state.Runs = []identity.Run{{ID: position.Run, Count: position.Count}}
	}))
}

// Keep records that the replica has documents of a collection that the main copy lost, so that this is still known after the
// program was started again. It changes nothing else: Remove still removes documents of the collection.
func (r *Replica) Keep(collection string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	kept := r.Kept()
	place, found := slices.BinarySearch(kept, collection)
	if found {
		return nil
	}
	return r.setKept(slices.Insert(kept, place, collection))
}

// Release takes back Keep. It is no error if the collection is not recorded.
func (r *Replica) Release(collection string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	kept := r.Kept()
	place, found := slices.BinarySearch(kept, collection)
	if !found {
		return nil
	}
	return r.setKept(slices.Delete(kept, place, place+1))
}

// Kept returns the collections that Keep recorded, in alphabetical order.
func (r *Replica) Kept() []string {
	return r.identity.State().Kept
}

func (r *Replica) setKept(collections []string) error {
	return identityError(r.identity.Change(func(state *identity.State) { state.Kept = collections }))
}

// Check returns ErrIdentity if the folder is no longer the one that was opened, for example because its volume was
// disconnected or because of Promote.
func (r *Replica) Check() error {
	return identityError(r.identity.Check())
}

// Store takes over a document of the main copy with its time, whatever the replica has instead. It returns an OccupiedError if
// the disk has something else in this place, and ErrIdentity under the same conditions as Check.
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
