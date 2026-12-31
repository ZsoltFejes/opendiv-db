// Package folder has the folder of a database: its lock, and the collections in it.
package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/names"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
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
// Its locks are always taken in this order: creating, collection.opening, mutex. The list of the collections has a lock of its own, which
// comes after opening, and nobody takes another one while holding it.
type Folder struct {
	disk     disk.Disk
	path     string
	lock     disk.Lock
	isClosed atomic.Bool
	// arrived and changed can be nil, see NotifyArrivals and NotifyChanges.
	arrived, changed func(collection string)
	// unsettled can be nil, see NotifyUnsettled.
	unsettled func()
	// deletionChanged can be nil, see NotifyDeletions.
	deletionChanged func(collection string, state register.State, reason error)
	// isReplica is explained at SetReplica.
	isReplica bool
	// list is set by OpenCollections before there is any collection.
	list *register.Register

	// creating is held while collections are created, so that only one of two similar names can win, and by OpenCollections and Close.
	creating sync.Mutex
	// isReleased is true if Close has closed everything. It is guarded by creating.
	isReleased bool

	// mutex guards the fields below, and nobody waits for a disk while holding it.
	mutex sync.RWMutex
	// settings is nil until the collections were opened.
	settings func(collection string) shelf.Settings
	// collections has all folders that are or can become a collection, by their exact names. None is ever removed.
	collections map[string]*collection
	// unlisted has what Unlisted returns, with what the list had about each name when the database was opened. It is never changed.
	unlisted map[string]register.Entry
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

// ForgetCollections removes the list of the collections, so that the folder is like one that never had any. It must be called before
// OpenCollections.
func (f *Folder) ForgetCollections() error {
	return register.Remove(placeDisk{Disk: f.disk, checkPlace: f.CheckPlace}, f.path)
}

// Absent returns the collections in use that are ErrMissing if OpenCollections is called now, in alphabetical order. It can be called before
// OpenCollections, and changes nothing. A folder that cannot be read is not absent, because nobody knows what is in it. Its errors are also those
// of Listed.
func (f *Folder) Absent() ([]string, error) {
	listed, err := f.Listed()
	if err != nil {
		return nil, err
	}
	entries, err := f.disk.Entries(f.path)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	var absent []string
	for _, name := range slices.Sorted(maps.Keys(listed)) {
		if !listed[name].IsExpected() || CheckCollection(name) != nil {
			continue
		}
		// On some disks, the path of a folder that is gone leads to one with a similar name.
		if !hasName(entries, name) || isAbsent(inspect(f.disk, filepath.Join(f.path, name))) {
			absent = append(absent, name)
		}
	}
	// What is in another folder says nothing about these collections.
	if err := f.CheckPlace(); err != nil {
		return nil, err
	}
	return absent, nil
}

// OpenCollections opens all collections, several at the same time, and must be called once, before the other methods except Close. It calls
// settings for each collection when that is opened, also later and from several goroutines at once. A collection that cannot be opened is no
// error, because the others can be used: States and Collection say why. But if the key fits none of them, OpenCollections returns
// record.ErrWrongKey, and the Folder can only be closed. The same is true if it fits none of the deleted ones, unless there is another one
// whose key nobody can find out.
//
// Only collections in the list are opened. Other folders stay as they are, whatever is in them: see Unlisted.
//
// If there is no list of the collections, OpenCollections writes an empty one before anything else. But in these cases, it changes nothing
// and returns an error that is shelf.ErrUnavailable: ErrListMissing if there are collections, another one if there can be some, because a
// folder cannot be read and its name does not look like that of another program, and register.ErrUnreadable if the list is damaged.
//
// A collection whose creation was interrupted gets the key of settings, whatever that is. So it is only opened when another one could be
// opened, or if there are no others that could show that the key is wrong. And it can only be used when the list says that it must be there.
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
	if f.list, err = f.loadList(entries); err != nil {
		return err
	}
	collections := make(map[string]*collection)
	unlisted := make(map[string]register.Entry)
	var all []*collection
	for _, entry := range entries {
		// It is not known what a link leads to that cannot be followed.
		if isFile := !entry.IsFolder && entry.Err == nil; isFile {
			continue
		}
		one := newCollection(f, entry.Name, settings)
		if !utf8.ValidString(entry.Name) { // No collection can have this name, so the list never has it.
			if found, _ := inspect(f.disk, filepath.Join(f.path, entry.Name)); !seemsToBelongToOthers(entry.Name, found) {
				unlisted[entry.Name] = register.Entry{}
			}
		} else if CheckCollection(entry.Name) == nil {
			collections[one.name] = one
			if !one.setDeleted() {
				all = append(all, one)
			}
		}
	}
	for name := range f.list.Entries() {
		if collections[name] != nil || CheckCollection(name) != nil {
			continue
		}
		one := newCollection(f, name, settings)
		if f.expects(name) {
			one.latest.Store(&attempt{err: unavailableError(name, ErrMissing)})
		} else if !one.setDeleted() {
			continue
		}
		collections[name] = one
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
		if least == established { // Opening the others can create files, so it must be certain before.
			if err := f.checkKeyOfDeleted(collections); err != nil {
				return err
			}
		}
	}
	f.removeLeftovers(all)
	for _, one := range all {
		if one.isUnlisted() {
			unlisted[one.name] = f.list.Entry(one.name)
		}
	}
	// If this fails, for example on a full drive, the collections can be used nevertheless, except for new ones.
	if err := f.listCollections(); err != nil {
		for _, one := range all {
			one.closeIfNew(err)
		}
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.settings, f.unlisted = settings, unlisted
	return nil
}

// removeLeftovers removes what an interrupted removal left of collections that are gone: the file that is locked, and the folder. Somebody can
// have put the files of such a collection back. They stay, because nothing says to which collection they belong.
func (f *Folder) removeLeftovers(collections []*collection) {
	for _, one := range collections {
		if one.isRemoved() {
			_ = shelf.Remove(f.disk, filepath.Join(f.path, one.name), shelf.Removal{Check: f.CheckPlace, Removed: func() error { return nil }})
		}
	}
}

// listCollections notes the IDs of the collections in the list, and that those must be there from now on whose creation was interrupted. In a
// replica, those that cannot be opened are left out, because nobody knows whether they are copies, and with their IDs in the list, their files
// could be removed later. The same is true everywhere for those whose creation was interrupted, because nothing is lost if they go missing. It
// never adds a collection. It is called with creating held.
func (f *Folder) listCollections() error {
	var found []*collection
	f.mutex.RLock()
	for name, one := range f.collections {
		latest, entry := one.latest.Load(), f.list.Entry(name)
		isThere := latest.shelf != nil || !f.isReplica && latest.found >= withoutJournal && !entry.IsNew
		if entry.State == register.Live && isThere {
			found = append(found, one)
		}
	}
	f.mutex.RUnlock()
	listed := make(map[string]register.Entry, len(found))
	for _, one := range found {
		listed[one.name] = f.liveEntry(one.name, one.id())
	}
	return f.changeList(func(entries map[string]register.Entry) { maps.Copy(entries, listed) })
}

// NotifyArrivals lets the Folder call arrived with the name of each collection that is opened after OpenCollections and had files already, for
// example because a volume came back. Nobody has announced the documents in it. The call comes before anybody can use the collection, and
// must not use the Folder. NotifyArrivals must be called before OpenCollections.
func (f *Folder) NotifyArrivals(arrived func(collection string)) { f.arrived = arrived }

// NotifyChanges lets the Folder call changed with the name of each collection that became usable, was deleted, or can be created again
// after its files were removed. The call comes when Collection returns the new state already. It must not wait for anybody who uses the
// Folder. NotifyChanges must be called before OpenCollections.
func (f *Folder) NotifyChanges(changed func(collection string)) { f.changed = changed }

// NotifyUnsettled lets the Folder call unsettled when a change of the list of the collections did not reach both copies. Until SettleList
// returns nil, a crash can bring back what the list said before, or a change that failed. The caller of unsettled can hold locks of the Folder,
// so it must not use that. NotifyUnsettled must be called before OpenCollections.
func (f *Folder) NotifyUnsettled(unsettled func()) { f.unsettled = unsettled }

// NotifyDeletions lets the Folder call changed after Delete, Restore or Remove has changed the state of a collection, and after each Remove
// that failed, with the state Removing and the reason. It does not tell what TakeOver does. The caller of changed holds locks of the Folder, so
// it must not use that. NotifyDeletions must be called before OpenCollections.
func (f *Folder) NotifyDeletions(changed func(collection string, state register.State, reason error)) {
	f.deletionChanged = changed
}

// SetReplica says that the folder has a copy of another database. Then no time passes for collections that are deleted, and only those
// that can be opened are added to the list. SetReplica must be called before OpenCollections.
func (f *Folder) SetReplica() { f.isReplica = true }

// isOpened reports whether OpenCollections is done.
func (f *Folder) isOpened() bool {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	return f.settings != nil
}

// checkKey returns an error if some collections have another key and no other one shows that the key is right.
func checkKey(collections []*collection) error {
	var wrong []string
	for _, one := range collections {
		latest := one.latest.Load()
		if latest.provesKey() {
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

// checkKeyOfDeleted returns an error if deleted collections have another key, and no other collection speaks against that. Without it, a new
// collection could get a wrong key, and nobody could open both. But a deleted collection can also be from another database, so it decides
// nothing if there is a collection that is away or damaged and does not show its key.
func (f *Folder) checkKeyOfDeleted(collections map[string]*collection) error {
	if len(f.Deletions()) == 0 {
		return nil
	}
	var wrong error
	isUncertain := false
	for name, one := range collections {
		latest := one.latest.Load()
		if latest.provesKey() {
			return nil
		}
		if !one.canHaveFiles() {
			continue
		}
		id := one.id()
		if latest.deletion != nil {
			id = latest.deletion.entry.ID
		}
		err := withoutPanic(func() error { return shelf.CheckKey(f.disk, filepath.Join(f.path, name), id, one.settings(name).Keys) })
		switch {
		case err == nil || errors.Is(err, shelf.ErrOtherName):
			return nil
		case latest.deletion == nil:
			isWrong := errors.Is(err, record.ErrWrongKey)
			isUncertain = isUncertain || !isWrong && (one.isUnopened(latest) || f.expects(name))
		case errors.Is(err, record.ErrWrongKey):
			wrong = fmt.Errorf("deleted collection %q: %w", name, err)
		}
	}
	if isUncertain {
		return nil
	}
	return wrong
}

// checkKeyFor returns an error if the key can be wrong for a collection that has no journal, because no collection could be opened, but
// there is another one that can show more about the key.
func (f *Folder) checkKeyFor(wanted string, found content) error {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	unopened := ""
	for name, one := range f.collections {
		latest := one.latest.Load()
		if latest.provesKey() {
			return nil
		}
		showsNoMore := latest.found == unfinished || latest.found == found
		if name != wanted && !showsNoMore && one.isUnopened(latest) {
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
// reason if it could not be opened. Then it is tried again, but at most once per second. For a deleted collection, it returns ErrDeleted.
func (f *Folder) Collection(name string) (*shelf.Shelf, error) {
	known, err := f.find(name)
	if err != nil {
		return nil, err
	}
	return known.get()
}

// find returns shelf.ErrNotFound if there certainly is no collection with this name.
func (f *Folder) find(name string) (*collection, error) {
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
	return known, nil
}

// CreateCollection returns the collection with this name, and creates it if there is none. It returns an OccupiedError if there is one with
// a similar name, and ErrInvalidName if the disk refuses the name.
//
// An empty folder is no collection, so the new one is created in it, unless the list says that there was one. That one is missing, for
// example because its volume is not mounted. For a volume with a collection that this database never had, nothing tells the two cases apart.
// Then the collection is created below the place of the volume, and cannot be seen while the volume is there.
//
// The collection is in the list, and that is on the drive, before it has any file. Before anybody can use it, the list says that it must be there.
func (f *Folder) CreateCollection(name string) (*shelf.Shelf, error) {
	created, err := f.createCollection(name)
	if errors.Is(err, errRestorable) {
		return nil, fmt.Errorf("%w. It can be used again if somebody restores it, and there can be a new one with this name when it cannot be "+
			"restored any more", err)
	}
	return created, err
}

func (f *Folder) createCollection(name string) (*shelf.Shelf, error) {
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
	makeFolder := func() error {
		if err := f.makeFolder(name); err != nil {
			return fmt.Errorf("creating collection %q: %w", name, err)
		}
		return nil
	}
	f.mutex.RLock()
	known := f.collections[name]
	f.mutex.RUnlock()
	if known != nil {
		return known.create(makeFolder)
	}
	// It is only reserved if the disk accepts its name.
	if err := makeFolder(); err != nil {
		return nil, err
	}
	return f.reserve(name).create(func() error { return nil })
}

// checkSimilar returns an OccupiedError if the list has a collection with a similar name that can come back. Its folder can be away.
func (f *Folder) checkSimilar(name string) error {
	key := names.Key(name)
	for other, entry := range f.list.Entries() {
		canComeBack := f.expects(other) || entry.State == register.Deleted || entry.State == register.Removing
		if canComeBack && other != name && names.Key(other) == key {
			return &OccupiedError{Collection: other}
		}
	}
	return nil
}

// makeFolder makes sure that there is a folder with exactly this name, and nothing with a similar one.
func (f *Folder) makeFolder(name string) error {
	if err := f.checkSimilar(name); err != nil {
		return err
	}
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
	return err == nil && !hasName(entries, name) && f.CheckPlace() == nil
}

func hasName(entries []disk.Entry, name string) bool {
	return slices.ContainsFunc(entries, func(entry disk.Entry) bool { return entry.Name == name })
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

// LookAgain tries to open the folders in which there was no collection, and the collections that are missing, because a volume can have
// arrived in their place. What arrived is only used if the list has the collection. Each is tried at most once per second. It does not notice
// folders that were created since OpenCollections.
func (f *Folder) LookAgain() {
	var missing []string
	f.mutex.RLock()
	for name, one := range f.collections {
		if err := one.latest.Load().err; errors.Is(err, shelf.ErrNotFound) || errors.Is(err, ErrMissing) {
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
	for _, one := range f.collections {
		if latest := one.latest.Load(); latest.shelf == nil && latest.deletion == nil {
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

// States returns all collections in the list by name, with those that could not be opened. It does not try them again, see LookAgain. Deleted
// collections are not included, see Deletions, and neither are folders that are not in the list, see Unlisted. After Close, all have
// shelf.ErrClosed.
func (f *Folder) States() []State {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	if f.settings == nil {
		return nil
	}
	states := make([]State, 0, len(f.collections))
	for name, one := range f.collections {
		latest := one.latest.Load()
		if latest.deletion != nil || !one.exists(latest) {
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

// Unlisted returns the folders that were there when the database was opened and that are not in the list, in alphabetical order. Only the
// database creates collections, so it does not use them. A folder is left out once the list has something new about its name, for example
// because the database created a collection in it.
//
// If a name begins with a dot or ends in .tmp, the folder can belong to another program. Then it is only included if a file of a collection
// was seen in it. What a removal left of a deleted collection is not included either, unless there can be documents. A name can be one that no
// collection can have, because it is not UTF-8.
func (f *Folder) Unlisted() []string {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	var folders []string
	for name, before := range f.unlisted {
		if f.list.Entry(name) == before {
			folders = append(folders, name)
		}
	}
	slices.Sort(folders)
	return folders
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
	problems := make(chan error, len(all)+2)
	inParallel(all, func(one *collection) { problems <- one.close() })
	problems <- f.closeList()
	// The next program can use everything as soon as the lock is gone.
	problems <- f.lock.Close()
	close(problems)
	for problem := range problems {
		err = errors.Join(err, problem)
	}
	return err
}

// closeList writes down what is only in memory. It is called with creating held, after all collections were closed.
func (f *Folder) closeList() error {
	if !f.isOpened() {
		return nil
	}
	_ = f.NoteTime() // If this fails, files stay longer, which loses nothing.
	return f.list.Close()
}
