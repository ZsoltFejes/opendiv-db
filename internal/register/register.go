// Package register keeps the list of the collections of a database: which there are, and which were deleted.
//
// The list is in two files that are copies of each other. Whoever changes it writes both anew, one after the other, so that at least one is
// complete at each moment, also after a crash or a power failure. If they differ, the one with the later change counts.
package register

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// newSuffix is added to the name of a file until it is complete.
const newSuffix = ".new"

// FileNames are the names of the two copies in the folder of a database.
var FileNames = [2]string{".opendivdb-collections-1", ".opendivdb-collections-2"}

var (
	// ErrUnreadable reports that there is a list, but no copy of it can be read.
	ErrUnreadable = errors.New("the list of the collections is damaged")
	// ErrNewerVersion reports a list that a newer version of this library wrote. It is not damaged.
	ErrNewerVersion = errors.New("the list of the collections has a format that this version does not know")
	// ErrClosed reports a change after Close.
	ErrClosed = errors.New("the list of the collections is closed")
)

// State says what happened to a collection. It is empty for a collection that is not in the list.
type State string

const (
	// Live is a collection in use.
	Live State = "live"
	// Deleted is a collection that somebody deleted, and that can be restored.
	Deleted State = "deleted"
	// Removing is a deleted collection that cannot be restored any more. Some of its files can be there.
	Removing State = "removing"
	// Gone is a deleted collection without files.
	Gone State = "gone"
)

// Entry is what the list has about a collection.
type Entry struct {
	State State
	// DeletedAt is when somebody deleted the collection, by the clock of that computer. It is only for people. It has no monotonic time.
	DeletedAt time.Time
	// Passed is how much of the time has passed in which the collection can be restored.
	Passed time.Duration
	// ID is that of the collection which had this name when the entry was written, so that nobody takes another one for it. It is zero if it
	// is not known.
	ID [16]byte
}

// Register is the list of one database. It is safe for concurrent use. Reading never waits for the drive.
type Register struct {
	disk   disk.Disk
	folder string
	// entries is never changed, only replaced as a whole with mutex held.
	entries atomic.Pointer[map[string]Entry]

	// mutex is held while the list changes.
	mutex sync.Mutex
	// revision is the highest number of a change that can be on the drive.
	revision uint64
	// unsettled is why one of the copies can have something else than entries, or nil.
	unsettled error
	isClosed  bool
}

// Load reads the list in a folder. It is empty if there is none. If one copy is missing, damaged or older, Load writes it again, but it is no
// error if that fails. It returns ErrUnreadable or ErrNewerVersion if it cannot use the list, and changes nothing then.
func Load(d disk.Disk, folder string) (*Register, error) {
	r := &Register{disk: d, folder: folder}
	var contents [2]content
	latest, isThere := -1, false
	for number := range contents {
		var err error
		contents[number], err = readCopy(d, r.path(number))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case errors.Is(err, errDamaged):
			isThere = true
			continue
		case err != nil:
			// It can be the later one, so the other must not count.
			return nil, fmt.Errorf("reading the list of the collections: %w", err)
		}
		isThere = true
		if latest < 0 || contents[number].revision > contents[latest].revision {
			latest = number
		}
	}
	switch {
	case latest >= 0:
		r.revision = contents[latest].revision
	case isThere:
		return nil, fmt.Errorf("%w: neither %s nor %s in %s can be read. This loses no document: remove both files. "+
			"Then every collection whose folder is there is in use again, also those that were deleted, and nobody notices those that are missing. "+
			"An earlier copy of the files can call a collection deleted that is in use now, and its files would be removed when the time is over. "+
			"So if you put one back, check DeletedCollections at once",
			ErrUnreadable, FileNames[0], FileNames[1], folder)
	default:
		contents[0].entries, latest = map[string]Entry{}, 0
	}
	r.entries.Store(&contents[latest].entries)
	if isThere && contents[0].revision != contents[1].revision {
		r.repair(1 - latest)
	}
	return r, nil
}

// Remove removes the list in a folder that nobody has loaded. It is no error if there is none.
func Remove(d disk.Disk, folder string) error {
	for _, name := range FileNames {
		if err := d.Remove(filepath.Join(folder, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("removing the list of the collections: %w", err)
		}
	}
	if err := d.FlushFolder(folder); err != nil {
		return fmt.Errorf("removing the list of the collections: %w", err)
	}
	return nil
}

func (r *Register) path(number int) string { return filepath.Join(r.folder, FileNames[number]) }

// repair writes one copy again. The other one has everything, so it is no problem if that fails.
func (r *Register) repair(number int) {
	encoded, err := encodeEntries(r.revision, *r.entries.Load())
	if err == nil {
		err = r.writeNew(number, encoded)
	}
	if err == nil {
		err = r.putInPlace(number)
	}
	if err != nil {
		r.removeNew()
	}
	r.unsettled = err
}

// Entry returns what the list has about a collection. It is empty if there is nothing.
func (r *Register) Entry(name string) Entry { return (*r.entries.Load())[name] }

// Entries returns a copy of the whole list.
func (r *Register) Entries() map[string]Entry { return maps.Clone(*r.entries.Load()) }

// Change replaces the list by what change makes of its entries. It is on the drive when Change returns nil, and only then others see it.
//
// After an error, the list goes on as before. Because nobody knows what the drive did, Change writes the earlier entries again at once. If that
// fails too, the list is not settled: if the program ends before Settle, Close or another change succeeds, the next one can find either state.
func (r *Register) Change(change func(entries map[string]Entry)) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.isClosed {
		return ErrClosed
	}
	changed := r.Entries()
	change(changed)
	before := *r.entries.Load()
	if r.unsettled == nil && maps.Equal(changed, before) {
		return nil
	}
	err := r.write(maps.Clone(changed)) // The caller can have kept the other one.
	if err != nil && r.unsettled != nil {
		_ = r.write(before) // If this fails too, IsSettled says so.
	}
	return err
}

// IsSettled reports whether both copies are on the drive with what the list has now.
func (r *Register) IsSettled() bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.unsettled == nil
}

// Settle writes the list again if it is not settled. It returns nil when it is.
func (r *Register) Settle() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	switch {
	case r.unsettled == nil:
		return nil
	case r.isClosed:
		return ErrClosed
	}
	err := r.write(*r.entries.Load())
	if err == nil {
		err = r.unsettled // The second copy can still be missing.
	}
	return err
}

// write returns nil if at least the first copy is on the drive. It is called with mutex held.
func (r *Register) write(entries map[string]Entry) error {
	r.revision++ // The earlier number can be on the drive with the entries of a change that failed.
	encoded, err := encodeEntries(r.revision, entries)
	if err != nil {
		return err
	}
	// Both are written before the first one gets its place, because a full drive must not leave copies that differ.
	for number := range FileNames {
		if err == nil {
			err = r.writeNew(number, encoded)
		}
	}
	if err == nil {
		err = r.putInPlace(0)
		r.unsettled = err
	}
	if err != nil {
		r.removeNew()
		return fmt.Errorf("writing the list of the collections: %w", err)
	}
	// From here on, the change counts. The second copy is only needed if the first one gets damaged.
	r.entries.Store(&entries)
	if r.unsettled = r.putInPlace(1); r.unsettled != nil {
		r.removeNew()
	}
	return nil
}

// writeNew writes the file that is to become a copy. Its content is on the drive then.
func (r *Register) writeNew(number int, encoded []byte) error {
	path := r.path(number) + newSuffix
	if err := r.disk.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) { // A program was interrupted.
		return err
	}
	file, err := r.disk.Create(path)
	if err != nil {
		return err
	}
	_, err = file.WriteAt(encoded, 0)
	if err == nil {
		err = file.Flush()
	}
	return errors.Join(err, file.Close())
}

// putInPlace makes the file of writeNew the copy, and waits until that is on the drive.
func (r *Register) putInPlace(number int) error {
	if err := r.disk.Rename(r.path(number)+newSuffix, r.path(number)); err != nil {
		return err
	}
	return r.disk.FlushFolder(r.folder)
}

// removeNew removes what an attempt left behind. It does no harm if that fails.
func (r *Register) removeNew() {
	for number := range FileNames {
		_ = r.disk.Remove(r.path(number) + newSuffix)
	}
}

// Close ends all changes. If the last one did not reach both copies, it tries once more to write the list. An error means that one of the
// copies can have something else.
func (r *Register) Close() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.isClosed {
		return nil
	}
	r.isClosed = true
	if r.unsettled == nil {
		return nil
	}
	return r.write(*r.entries.Load())
}
