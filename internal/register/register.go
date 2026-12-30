// Package register keeps the list of the collections of a database: which there are, and which were deleted.
//
// The list is in two files that are copies of each other. Whoever changes it writes both anew, one after the other, so that at least one is
// complete at each moment, also after a crash or a power failure. If they differ, the one with the later change counts.
package register

import (
	"cmp"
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
	// ErrReadable reports that a new list cannot take the place of the one that is there, because that can be read.
	ErrReadable = errors.New("the list of the collections can be read, so there is nothing to rebuild")
	// ErrClosed reports a change after Close.
	ErrClosed = errors.New("the list of the collections is closed")
)

// State says what happened to a collection. It is empty for a collection that is not in the list.
type State string

const (
	// Live is a collection in use, or one that is being created, see Entry.IsNew.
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
	// IsNew is true if the creation of the collection has begun, and nobody could write to it yet. So nothing is lost if it has no files. It
	// stays true if somebody deletes the collection then, for the case that it is restored, but not if a replica takes over a deletion.
	IsNew bool
	// DeletedAt is when somebody deleted the collection, by the clock of that computer. It also tells deletions apart: a replica removes files
	// only if the time is the same as that of a final deletion. Whether it is earlier or later decides nothing, because clocks can be wrong. It
	// has no monotonic time.
	DeletedAt time.Time
	// Passed is how much of the time has passed in which the collection can be restored.
	Passed time.Duration
	// ID is that of the collection which had this name when the entry was written, so that nobody takes another one for it. It is zero if it
	// is not known.
	ID [16]byte

	// FinalDeletedAt is the DeletedAt of the last deletion with this name that became final, because the time for restoring was over and the
	// removal of the files began. It is zero if there was none. A new collection with the name keeps it, so whoever took over that deletion can
	// tell that its files are from the earlier collection.
	FinalDeletedAt time.Time

	// Documents is how many documents a deleted collection had, if IsCounted is true. Otherwise, nobody knows it.
	Documents int
	IsCounted bool
	// IsAbsent is true if the files of the collection were not there when it was deleted.
	IsAbsent bool
}

// IsExpected reports whether there must be files of the collection, because it was in use and nobody deleted it.
func (e Entry) IsExpected() bool { return e.State == Live && !e.IsNew }

// isSameMark reports whether both say the same about what happened to a collection. A name that is not in the list is like that of a collection
// in use that nobody ever deleted, and so is one whose creation has begun.
func (e Entry) isSameMark(other Entry) bool {
	e.State, other.State = cmp.Or(e.State, Live), cmp.Or(other.State, Live)
	return e.State == other.State && e.DeletedAt.Equal(other.DeletedAt) && e.FinalDeletedAt.Equal(other.FinalDeletedAt)
}

// version is the list at one moment. It is never changed.
type version struct {
	entries map[string]Entry
	// marks is the number of the latest change of what happened to a collection, and changed is closed with the next one.
	marks   uint64
	changed chan struct{}
	// revisions has the number of the latest such change of each name. Those without any since the list was loaded are left out.
	revisions map[string]uint64
}

// firstRevision is the revision of everything that was in the list when it was loaded, and of names that are not in it. It is not 0, so that 0
// can stand for having seen nothing.
const firstRevision = 1

// firstVersion returns the version that a list begins with.
func firstVersion(entries map[string]Entry) *version {
	return &version{entries: entries, marks: firstRevision, changed: make(chan struct{}), revisions: make(map[string]uint64)}
}

// next returns the version with other entries.
func (v *version) next(entries map[string]Entry) *version {
	revisions := maps.Clone(v.revisions)
	for _, names := range []map[string]Entry{v.entries, entries} {
		for name := range names {
			if !v.entries[name].isSameMark(entries[name]) {
				revisions[name] = v.marks + 1
			}
		}
	}
	if maps.Equal(revisions, v.revisions) {
		return &version{entries: entries, marks: v.marks, changed: v.changed, revisions: v.revisions}
	}
	return &version{entries: entries, marks: v.marks + 1, changed: make(chan struct{}), revisions: revisions}
}

// Register is the list of one database. It is safe for concurrent use. Reading never waits for the drive.
type Register struct {
	disk    disk.Disk
	folder  string
	isThere bool
	// current is replaced only with mutex held.
	current atomic.Pointer[version]

	// mutex is held while the list changes.
	mutex sync.Mutex
	// revision is the highest number of a change that can be on the drive.
	revision uint64
	// unsettled is why one of the copies can have something else than entries, or nil.
	unsettled error
	isClosed  bool
}

// Load reads the list in a folder. It is empty if there is none, see IsThere. If one copy is missing, damaged or older, Load writes it again,
// but it is no error if that fails. It returns ErrUnreadable or ErrNewerVersion if it cannot use the list, and changes nothing then.
func Load(d disk.Disk, folder string) (*Register, error) {
	r := &Register{disk: d, folder: folder}
	contents, latest, isThere, err := r.read()
	if err != nil {
		return nil, err
	}
	r.isThere = isThere
	r.revision = contents[latest].revision
	r.current.Store(firstVersion(contents[latest].entries))
	if isThere && contents[0].revision != contents[1].revision {
		r.repair(1 - latest)
	}
	return r, nil
}

// CheckLost returns nil if a folder has no list, or none that can be read, so that a new one can take its place. It returns ErrReadable if a
// copy can be read, ErrNewerVersion if a newer version wrote one, and another error if nobody can say that. It changes nothing.
func CheckLost(d disk.Disk, folder string) error {
	_, _, isThere, err := (&Register{disk: d, folder: folder}).read()
	switch {
	case err == nil && isThere:
		return ErrReadable
	case errors.Is(err, ErrUnreadable):
		return nil
	}
	return err
}

// Create writes a new list into a folder that has none, or whose list is lost. It is on the drive when Create returns nil. With an error of
// CheckLost, nothing was changed. After another one, the new list can be in its place already, and is complete then.
func Create(d disk.Disk, folder string, entries map[string]Entry) error {
	if err := CheckLost(d, folder); err != nil {
		return err
	}
	r := &Register{disk: d, folder: folder}
	r.current.Store(firstVersion(nil))
	return r.write(maps.Clone(entries))
}

// Read returns the list in a folder and whether there is one. It never changes anything. Its errors are those of Load.
func Read(d disk.Disk, folder string) (entries map[string]Entry, isThere bool, err error) {
	contents, latest, isThere, err := (&Register{disk: d, folder: folder}).read()
	if err != nil {
		return nil, false, err
	}
	return contents[latest].entries, isThere, nil
}

// read returns both copies and which of them counts. If there is none, isThere is false, and an empty one counts.
func (r *Register) read() (contents [2]content, latest int, isThere bool, err error) {
	latest = -1
	for number := range contents {
		var err error
		contents[number], err = readCopy(r.disk, r.path(number))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case errors.Is(err, errDamaged):
			isThere = true
			continue
		case err != nil:
			// It can be the later one, so the other must not count.
			return contents, 0, false, fmt.Errorf("reading the list of the collections: %w", err)
		}
		isThere = true
		if latest < 0 || contents[number].revision > contents[latest].revision {
			latest = number
		}
	}
	switch {
	case latest >= 0:
	case isThere:
		// Programs print this error, so it does not say where the database is.
		return contents, 0, false, fmt.Errorf(`%w: neither %s nor %s can be read. "opendivdb rebuild-list" or RebuildList writes it again`,
			ErrUnreadable, FileNames[0], FileNames[1])
	default:
		contents[0].entries, latest = map[string]Entry{}, 0
	}
	return contents, latest, isThere, nil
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
	encoded, err := encodeEntries(r.revision, r.current.Load().entries)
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

// IsThere reports whether Load found a list.
func (r *Register) IsThere() bool { return r.isThere }

// Entry returns what the list has about a collection. It is empty if there is nothing.
func (r *Register) Entry(name string) Entry { return r.current.Load().entries[name] }

// Entries returns a copy of the whole list.
func (r *Register) Entries() map[string]Entry { return maps.Clone(r.current.Load().entries) }

// Marks returns a copy of the whole list with the revision that it had at that moment, see Revision.
func (r *Register) Marks() (entries map[string]Entry, revision uint64) {
	current := r.current.Load()
	return maps.Clone(current.entries), current.marks
}

// Mark returns what the list has about a collection, and the revision of the latest change of what happened to it. For a name that is not
// in the list, that is the first revision, unless it was there before.
func (r *Register) Mark(name string) (entry Entry, revision uint64) {
	current := r.current.Load()
	return current.entries[name], cmp.Or(current.revisions[name], firstRevision)
}

// Revision returns the number of the latest change of what happened to a collection: that it was deleted, restored or removed. Changes of
// anything else do not count, and neither do new names. The number begins with 1 each time the list is loaded. changed is closed with the next
// change that counts.
func (r *Register) Revision() (revision uint64, changed <-chan struct{}) {
	current := r.current.Load()
	return current.marks, current.changed
}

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
	before := r.current.Load().entries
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
	err := r.write(r.current.Load().entries)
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
	before := r.current.Load()
	after := before.next(entries)
	r.current.Store(after)
	if after.marks != before.marks {
		close(before.changed)
	}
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
	return r.write(r.current.Load().entries)
}
