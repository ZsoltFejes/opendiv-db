package opendivdb

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// Replica is a database that only follows another one. Its documents change through its own methods and in no other way. It
// is safe for concurrent use.
type Replica struct {
	database *Database
	identity *identity.File

	// mutex is held while the list of kept collections changes.
	mutex sync.Mutex
}

// OpenReplica returns the replica described by config. The folder must be one that OpenReplica created before, or have
// nothing in it except files whose names start with a dot and the folder lost+found of a new Linux volume; otherwise
// OpenReplica returns ErrNotReplica and leaves the folder as it is. It returns ErrInUse if somebody else uses the folder.
func OpenReplica(config Config) (*Replica, error) {
	return openReplica(disk.System{}, config)
}

var asReplica = access{isReadOnly: true, check: mayBeReplica, prepare: forgetEarlierList}

func openReplica(d disk.Disk, config Config) (*Replica, error) {
	database, err := openDatabase(d, config, asReplica)
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", err)
	}
	file, err := database.repository.identityInPlace(func() (*identity.File, error) {
		file, err := loadReplicaIdentity(database.path)
		if errors.Is(err, identity.ErrMissing) {
			return identity.Create(database.path, identity.State{ID: rand.Text(), Role: identity.Backup})
		}
		return file, err
	})
	if err != nil {
		return nil, fmt.Errorf("opening replica: %w", errors.Join(err, database.close()))
	}
	return &Replica{database: database, identity: file}, nil
}

// mayBeReplica returns an error if a folder is not a replica and must not become one.
func mayBeReplica(path string) error {
	_, err := loadReplicaIdentity(path)
	if errors.Is(err, identity.ErrMissing) {
		return checkUnused(path)
	}
	return err
}

// forgetEarlierList removes the list of the collections from a folder that is to become a replica. It is from a database that was there before,
// and what that deleted says nothing about the main copy.
func forgetEarlierList(locked *folder.Folder, path string) error {
	if _, err := loadReplicaIdentity(path); !errors.Is(err, identity.ErrMissing) {
		return err
	}
	return identityError(locked.ForgetCollections())
}

// checkUnused returns ErrNotReplica if the folder has anything in it that may belong to somebody.
func checkUnused(path string) error {
	entries, err := os.ReadDir(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		// Operating systems leave hidden files such as .DS_Store behind.
		isHiddenFile := entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), ".")
		if !isHiddenFile && entry.Name() != folder.LostAndFound {
			return fmt.Errorf("%w: %s has %q in it", ErrNotReplica, path, entry.Name())
		}
	}
	return nil
}

// Database returns the documents for reading. Its methods that change documents return ErrReadOnly, and Close returns ErrReplica.
func (r *Replica) Database() *Database {
	return r.database
}

// Close does the same as Database.Close. Position and Kept still return what they did before.
func (r *Replica) Close() error {
	return r.database.close()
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
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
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
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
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
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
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

// Check returns ErrIdentity if the folder is no longer the one that was opened, for example because its volume was disconnected.
func (r *Replica) Check() error {
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	return r.check()
}

func (r *Replica) check() error {
	return identityError(r.identity.Check())
}

// Refusals returns the collections that refuse all changes until the replica is opened again, with the reason as Err. That happens when their
// last changes could not be flushed, so that nobody knows whether these are on the drive. Reading goes on, so Database().Collections() does
// not tell.
func (r *Replica) Refusals() ([]CollectionState, error) {
	repository := r.database.repository
	end, err := repository.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	var refusals []CollectionState
	for _, state := range repository.folder.States() {
		if state.Err != nil {
			continue // It cannot even be read, which others tell.
		}
		err := repository.use(state.Name, repository.folder.Collection, (*shelf.Shelf).Refusal)
		if err != nil && !errors.Is(err, ErrCollectionDeleted) {
			refusals = append(refusals, CollectionState{Name: state.Name, Err: explain(state.Name, err)})
		}
	}
	return refusals, nil
}

// Store takes over a document of the main copy with its time, whatever the replica has instead. It returns an OccupiedError if something
// else is in the place of the collection, and ErrIdentity under the same conditions as Check.
func (r *Replica) Store(document Document) error {
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	if err := r.check(); err != nil {
		return err
	}
	return r.database.repository.storeCopy(document)
}

// Remove removes the document with exactly this ID, also if it is damaged. If the replica does not have it, that is not an error.
func (r *Replica) Remove(collection, id string) error {
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	if err := r.check(); err != nil {
		return err
	}
	return r.database.repository.removeCopy(collection, id)
}

// Settle says that the replica has every document again that belongs to a damaged part of a collection: each one that the main copy has there
// was stored after All or AllAfter had returned the damage, or was returned behind it. From then on, whatever the replica does not have there
// counts as deleted. The damaged files stay in the folder with another name, and nothing reads them any more.
//
// Settle returns a DamageError and changes nothing if there is another damage in this part by now, or if the damaged file was still in use
// when the damage was returned, for example because the drive was full. What was stored meanwhile can be lost again then. After any other
// error, the damage can be settled in a part of the range. The damage of a single document needs no Settle, because storing or removing the
// document ends it.
//
// It must not be called while the damaged part can have the only copy of something, see Keep.
func (r *Replica) Settle(damage *DamageError) error {
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	if err := r.check(); err != nil {
		return err
	}
	return r.database.repository.settle(damage)
}

// Promote turns the folder of a replica into an ordinary database, which programs can open with Open and write to. It returns ErrInUse if the
// replica is open, and ErrNotReplica for every other folder.
func Promote(path string) error {
	if err := promote(path); err != nil {
		return fmt.Errorf("promoting replica: %w", err)
	}
	return nil
}

func promote(path string) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("finding database folder: %w", err)
	}
	var file *identity.File
	locked, err := lockFolder(disk.System{}, path, func(path string) (err error) {
		if file, err = loadReplicaIdentity(path); errors.Is(err, identity.ErrMissing) {
			return fmt.Errorf("%w: %w", ErrNotReplica, err)
		}
		return err
	})
	if err != nil {
		return err
	}
	// The new ID keeps other replicas of the old main copy from following this one by mistake.
	err = file.Change(func(state *identity.State) { *state = identity.State{ID: rand.Text(), Role: identity.Main} })
	return errors.Join(identityError(err), locked.Close())
}

// loadReplicaIdentity returns identity.ErrMissing for a folder without the file, and ErrNotReplica for that of a main copy.
func loadReplicaIdentity(path string) (*identity.File, error) {
	file, err := identity.Load(path)
	if errors.Is(err, identity.ErrMissing) {
		return nil, err
	}
	if err != nil {
		return nil, identityError(err)
	}
	if file.State().Role != identity.Backup {
		return nil, fmt.Errorf("%w: %s is a main copy", ErrNotReplica, path)
	}
	return file, nil
}

// identityError adds ErrIdentity to errors that say that the folder or its identity file is not the right one.
func identityError(err error) error {
	isWrongFile := errors.Is(err, identity.ErrMissing) || errors.Is(err, identity.ErrDamaged) || errors.Is(err, identity.ErrReplaced)
	if isWrongFile || errors.Is(err, folder.ErrReplaced) {
		return fmt.Errorf("%w: %w", ErrIdentity, err)
	}
	return err
}
