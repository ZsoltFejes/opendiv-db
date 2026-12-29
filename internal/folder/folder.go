// Package folder has the folder of a database: its lock, and the collections in it.
package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/names"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// LockName is the name of the file that is locked while somebody uses the database. In a collection, it has another name, so that nobody
// takes the folder of a database for a collection without documents.
const LockName = reservedPrefix + "database"

// openedAtOnce is how many collections are opened or closed at the same time.
const openedAtOnce = 8

// ErrReplaced reports that the locked folder of a database was moved, removed or replaced.
var ErrReplaced = errors.New("the folder of the database is no longer in its place")

var errNotOpened = errors.New("the collections of the database were not opened")

// Folder is the locked folder of a database. It is safe for concurrent use. It has no goroutines except while OpenCollections and Close run.
//
// Its locks are always taken in this order: creating, collection.opening, mutex.
type Folder struct {
	disk     disk.Disk
	path     string
	lock     disk.Lock
	isClosed atomic.Bool
	// arrived can be nil, see NotifyArrivals.
	arrived func(collection string)

	// creating is held while collections are created, so that only one of two similar names can win, and by OpenCollections and Close.
	creating sync.Mutex
	// isReleased is true if Close has closed everything. It is guarded by creating.
	isReleased bool

	// mutex guards the fields below, and nobody waits for a disk while holding it.
	mutex sync.RWMutex
	// settings is nil until the collections were opened.
	settings func(collection string) shelf.Settings
	// collections has all folders that are or can become a collection, by their exact names. None is ever removed. It also has folders with
	// files whose names are not UTF-8, which only States returns.
	collections map[string]*collection
}

// State is a collection in the folder. Err says why it could not be opened, or is nil. What went wrong later is only returned by the
// methods of the shelf.
type State struct {
	Name string
	Err  error
}

// Lock locks the folder of a database, and creates it if necessary. It returns disk.ErrInUse if another program or another Folder has the
// lock, and an error if there is no permission to change the folder. A relative path would lead to another folder after the program
// changes its working directory.
func Lock(d disk.Disk, path string) (*Folder, error) {
	lockPath := filepath.Join(path, LockName)
	held, err := d.Lock(lockPath)
	if errors.Is(err, fs.ErrNotExist) {
		if err := createFolders(d, path); err != nil {
			return nil, fmt.Errorf("creating database folder: %w", err)
		}
		held, err = d.Lock(lockPath)
	}
	if err != nil {
		if missing := permissionError(err); missing != nil {
			err = missing
		}
		return nil, fmt.Errorf("locking database folder %s: %w", path, err)
	}
	if err := checkPermissions(d, path); err != nil {
		return nil, errors.Join(err, held.Close())
	}
	// Somebody can have created the folder just before. If its name is on the drive already, an error means nothing, and a database that
	// was used before must not become unusable because of the folder above.
	_ = d.FlushFolder(filepath.Dir(path))
	return &Folder{disk: d, path: path, lock: held}, nil
}

// createFolders creates a folder and those above it. Their names are on the drive when it returns, because a confirmed write in the
// folder would be lost with it. A program without permission to read the folder above cannot flush that. If a program is killed in between,
// the next one flushes only the name of the folder itself, so the names of new folders above can still be lost for some seconds.
func createFolders(d disk.Disk, path string) error {
	above := filepath.Dir(path)
	err := d.CreateFolder(path)
	if errors.Is(err, fs.ErrNotExist) && above != path {
		if err := createFolders(d, above); err != nil {
			return err
		}
		err = d.CreateFolder(path)
	}
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	if err := d.FlushFolder(above); err != nil && !errors.Is(err, fs.ErrPermission) {
		return fmt.Errorf("flushing the folder above: %w", err)
	}
	return nil
}

// OpenCollections opens all collections, several at the same time, and must be called once, before the other methods except Close. It calls
// settings for each collection when that is opened, also later and from several goroutines at once. A collection that cannot be opened is no
// error, because the others can be used: States and Collection say why. But if the key fits none of them, OpenCollections returns
// record.ErrWrongKey, and the Folder can only be closed.
//
// A collection whose creation was interrupted gets the key of settings, whatever that is. So it is only opened when another one could be
// opened, or if there are no others that could show that the key is wrong.
//
// If two names lead to the same folder, only one of them can be opened, and it is not certain which.
func (f *Folder) OpenCollections(settings func(collection string) shelf.Settings) error {
	f.creating.Lock()
	defer f.creating.Unlock()
	if f.isClosed.Load() {
		return shelf.ErrClosed
	}
	entries, err := f.disk.Entries(f.path)
	if err != nil {
		return fmt.Errorf("listing collections: %w", err)
	}
	collections := make(map[string]*collection)
	var all []*collection
	for _, entry := range entries {
		// It is not known what a link leads to that cannot be followed.
		if isFile := !entry.IsFolder && entry.Err == nil; isFile {
			continue
		}
		one := newCollection(f, entry.Name, settings)
		if !utf8.ValidString(entry.Name) {
			one.refuseName()
			collections[one.name] = one
		} else if CheckCollection(entry.Name) == nil {
			collections[one.name] = one
			all = append(all, one)
		}
	}
	f.mutex.Lock()
	f.collections = collections
	f.mutex.Unlock()
	// Those without a journal are last, because the others show whether the key is right.
	for _, least := range []content{established, withoutJournal, unfinished} {
		inParallel(all, func(one *collection) {
			if errors.Is(one.latest.Load().err, shelf.ErrNotFound) {
				one.try(least)
			}
		})
		if err := checkKey(all); err != nil {
			return err
		}
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.settings = settings
	return nil
}

// NotifyArrivals lets the Folder call arrived with the name of each collection that is opened after OpenCollections and had files already, for
// example because a volume came back. Nobody has announced the documents in it. The call comes before anybody can use the collection, and
// must not use the Folder. NotifyArrivals must be called before OpenCollections.
func (f *Folder) NotifyArrivals(arrived func(collection string)) { f.arrived = arrived }

// isOpened reports whether OpenCollections is done.
func (f *Folder) isOpened() bool {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	return f.settings != nil
}

// checkKey returns an error if some collections have another key and none could be opened.
func checkKey(collections []*collection) error {
	var wrong []string
	for _, one := range collections {
		latest := one.latest.Load()
		if latest.shelf != nil {
			return nil
		}
		if errors.Is(latest.err, record.ErrWrongKey) {
			wrong = append(wrong, one.name)
		}
	}
	if len(wrong) == 0 {
		return nil
	}
	return fmt.Errorf("%w: collection %q, and no other one could be opened", record.ErrWrongKey, wrong[0])
}

// checkKeyFor returns an error if the key can be wrong for a collection that has no journal, because no collection could be opened, but
// there is another one that can show more about the key.
func (f *Folder) checkKeyFor(wanted string, found content) error {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	unopened := ""
	for name, one := range f.collections {
		latest := one.latest.Load()
		if latest.shelf != nil {
			return nil
		}
		isMissing := errors.Is(latest.err, shelf.ErrNotFound)
		// This version can never open these, so waiting for them would never end.
		isUnusable := latest.found == foreign || CheckCollection(name) != nil
		showsNoMore := latest.found == unfinished || latest.found == found
		if name != wanted && !isMissing && !isUnusable && !showsNoMore && !one.belongsToOthers() {
			unopened = name
		}
	}
	if unopened == "" {
		return nil
	}
	return fmt.Errorf("it has no journal, and nobody knows whether the encryption key is right until another collection, such as %q, is open", unopened)
}

// inParallel returns when do has returned for all collections.
func inParallel(collections []*collection, do func(one *collection)) {
	var group sync.WaitGroup
	places := make(chan struct{}, openedAtOnce)
	for _, one := range collections {
		places <- struct{}{}
		group.Go(func() {
			defer func() { <-places }()
			do(one)
		})
	}
	group.Wait()
}

// Collection returns the collection with exactly this name. It returns shelf.ErrNotFound if there is none, and shelf.ErrUnavailable with the
// reason if it could not be opened. Then it is tried again, but at most once per second.
func (f *Folder) Collection(name string) (*shelf.Shelf, error) {
	if err := CheckCollection(name); err != nil {
		return nil, err
	}
	if f.isClosed.Load() {
		return nil, closedError(name)
	}
	f.mutex.RLock()
	known, isOpened := f.collections[name], f.settings != nil
	f.mutex.RUnlock()
	switch {
	case !isOpened:
		return nil, errNotOpened
	case known == nil:
		return nil, missingError(name)
	}
	return known.get()
}

// CreateCollection returns the collection with this name, and creates it if there is none. It returns an OccupiedError if there is one with
// a similar name, and ErrInvalidName if the disk refuses the name.
//
// An empty folder is no collection, so the new one is created in it. If the folder belongs to a volume that is not mounted, nothing tells
// the two cases apart. Then the collection is created below the place of the volume, and cannot be seen while the volume is there.
func (f *Folder) CreateCollection(name string) (*shelf.Shelf, error) {
	if found, err := f.Collection(name); !errors.Is(err, shelf.ErrNotFound) {
		return found, err
	}
	f.creating.Lock()
	defer f.creating.Unlock()
	if f.isClosed.Load() {
		return nil, closedError(name)
	}
	if err := f.CheckPlace(); err != nil {
		return nil, fmt.Errorf("creating collection %q: %w", name, err)
	}
	if err := f.makeFolder(name); err != nil {
		return nil, fmt.Errorf("creating collection %q: %w", name, err)
	}
	return f.reserve(name).create()
}

// makeFolder makes sure that there is a folder with exactly this name, and nothing with a similar one.
func (f *Folder) makeFolder(name string) error {
	isThere, err := f.findFolder(name)
	if err != nil || isThere {
		return err
	}
	path := filepath.Join(f.path, name)
	err = f.disk.CreateFolder(path)
	if refusesName(err) {
		return fmt.Errorf("%w: %w", ErrInvalidName, err)
	}
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("%w: %w", shelf.ErrUnavailable, err)
	}
	isCreated := err == nil
	isThere, err = f.findFolder(name)
	var occupied *OccupiedError
	if isThere || err != nil && !errors.As(err, &occupied) {
		return err
	}
	// The disk can have another opinion about names than this package. Nobody would find the collection again under its name.
	refused := fmt.Errorf("%w: the disk stores it as another name", ErrInvalidName)
	if isCreated {
		return errors.Join(refused, f.disk.Remove(path))
	}
	return refused
}

// findFolder reports whether there is a folder with exactly this name, and returns an OccupiedError if something else is in its place.
func (f *Folder) findFolder(name string) (isThere bool, err error) {
	entries, err := f.disk.Entries(f.path)
	if err != nil {
		return false, fmt.Errorf("%w: listing collections: %w", shelf.ErrUnavailable, err)
	}
	key := names.Key(name)
	for _, entry := range entries {
		switch {
		case entry.Name == name && (entry.IsFolder || entry.Err != nil):
			isThere = true
		case names.Key(entry.Name) == key:
			return false, &OccupiedError{Collection: entry.Name}
		}
	}
	return isThere, nil
}

// isGone reports whether it is certain that the folder of the database has nothing with exactly this name.
func (f *Folder) isGone(name string) bool {
	entries, err := f.disk.Entries(f.path)
	return err == nil && !slices.ContainsFunc(entries, func(entry disk.Entry) bool { return entry.Name == name }) && f.CheckPlace() == nil
}

// reserve returns the only collection for a name. It is called with creating held.
func (f *Folder) reserve(name string) *collection {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	known := f.collections[name]
	if known == nil {
		known = newCollection(f, name, f.settings)
		f.collections[name] = known
	}
	return known
}

// LookAgain tries to open the folders in which there was no collection, because a volume can have arrived in the place of an empty one. Each
// is tried at most once per second. It does not notice folders that were created since OpenCollections.
func (f *Folder) LookAgain() {
	var missing []string
	f.mutex.RLock()
	for name, one := range f.collections {
		if errors.Is(one.latest.Load().err, shelf.ErrNotFound) {
			missing = append(missing, name)
		}
	}
	f.mutex.RUnlock()
	for _, name := range missing {
		_, _ = f.Collection(name) // States says what became of it.
	}
}

// LookNow tries to open all collections that are not open, whatever the reason is and however short ago the last attempt was. When it
// returns, everything that could be used when it was called is open. Like LookAgain, it does not notice folders that were created since
// OpenCollections.
func (f *Folder) LookNow() {
	var unopened []*collection
	f.mutex.RLock()
	for name, one := range f.collections {
		if one.latest.Load().shelf == nil && CheckCollection(name) == nil {
			unopened = append(unopened, one)
		}
	}
	f.mutex.RUnlock()
	for _, one := range unopened {
		one.tryNow()
	}
}

// CheckPlace returns an error if the locked folder is no longer in its place, which is ErrReplaced if that is certain. What is there now can
// be used by somebody else, or be the folder below a volume that was unmounted.
func (f *Folder) CheckPlace() error {
	inPlace, err := f.disk.InPlace(filepath.Join(f.path, LockName), f.lock)
	if err != nil {
		return fmt.Errorf("%w: checking the folder of the database: %w", shelf.ErrUnavailable, err)
	}
	if !inPlace {
		return fmt.Errorf("%w: %w", shelf.ErrUnavailable, ErrReplaced)
	}
	return nil
}

// States returns all collections by name, with those that could not be opened. It does not try them again and does not look for new ones, see
// LookAgain.
// If a name begins with a dot or ends in .tmp, the folder can belong to another program. Then it is only included if a file of a collection
// was seen in it, and not if it is a link that leads nowhere, although that can be a hidden collection whose volume is away. A folder with
// files whose name is not UTF-8 is included, and its error is ErrInvalidName too. After Close, all have shelf.ErrClosed.
func (f *Folder) States() []State {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	if f.settings == nil {
		return nil
	}
	states := make([]State, 0, len(f.collections))
	for name, one := range f.collections {
		latest := one.latest.Load()
		if errors.Is(latest.err, shelf.ErrNotFound) || one.belongsToOthers() {
			continue
		}
		state := State{Name: name, Err: latest.err}
		if f.isClosed.Load() {
			state.Err = closedError(name)
		}
		states = append(states, state)
	}
	slices.SortFunc(states, func(a, b State) int { return strings.Compare(a.Name, b.Name) })
	return states
}

// Close closes all collections, so that opening them again needs no recovery, and then lets go of the lock, also if it returns an error. It
// waits for calls that are running, and all later ones return shelf.ErrClosed. A second Close returns nil.
func (f *Folder) Close() (err error) {
	f.isClosed.Store(true)
	f.creating.Lock()
	defer f.creating.Unlock()
	if f.isReleased {
		return nil
	}
	f.isReleased = true
	f.mutex.RLock()
	all := make([]*collection, 0, len(f.collections))
	for _, one := range f.collections {
		all = append(all, one)
	}
	f.mutex.RUnlock()
	problems := make(chan error, len(all)+1)
	inParallel(all, func(one *collection) { problems <- one.close() })
	// The next program can use everything as soon as the lock is gone.
	problems <- f.lock.Close()
	close(problems)
	for problem := range problems {
		err = errors.Join(err, problem)
	}
	return err
}
