package shelf

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// ErrNoFiles reports that a folder has nothing of a collection, not even the file that is locked.
var ErrNoFiles = errors.New("the folder has no files of a collection")

// Removal says what Remove needs to know from its caller.
type Removal struct {
	// ID is that of the collection. If it is zero because nobody knows it, only a folder without documents can be removed.
	ID record.CollectionID
	// Check is called before each file is read or removed. If it returns an error, Remove ends with that.
	Check func() error
	// CheckLocked is called once with the lock of the folder, before anything is removed. If it returns an error, Remove ends with that. It
	// can be nil.
	CheckLocked func(held disk.Lock) error
	// Removed is called when no file of the collection can come back, not even after a power failure.
	Removed func() error
}

// Remove removes all files of a collection that nobody uses, and then its folder. Files that a collection cannot have stay, and so does the
// folder then. A folder that is a link stays too.
//
// Somebody can have put another collection in the place of this one. So Remove first looks at the headers of all files, and returns
// ErrUncertain and removes nothing if one belongs to another collection, or if none says that it belongs to this one.
//
// Until Removed returned nil, the folder has at least the file that is locked, so another call can go on after any interruption, and an empty
// folder means something else: ErrNoFiles, for example because the volume of the collection is away.
func Remove(d disk.Disk, folder string, removal Removal) (err error) {
	entries, err := d.Entries(folder)
	if err != nil {
		return fmt.Errorf("reading folder: %w", err)
	}
	hasLock, files := ownFiles(entries)
	if !hasLock && len(files) == 0 {
		return ErrNoFiles
	}
	if err := removal.Check(); err != nil {
		return err
	}
	// Lock can create a file, which must not happen in a folder of somebody else.
	if _, _, err := sortByOwner(d, folder, files, removal.ID, removal.Check); err != nil {
		return err
	}
	lockPath := filepath.Join(folder, LockName)
	held, err := d.Lock(lockPath)
	if err != nil {
		return fmt.Errorf("locking folder: %w", err)
	}
	defer func() { err = errors.Join(err, held.Close()) }()
	if removal.CheckLocked != nil {
		if err := removal.CheckLocked(held); err != nil {
			return err
		}
	}
	if err := d.FlushFolder(folder); err != nil { // The lock can be new, and must not get lost before the other files.
		return fmt.Errorf("flushing folder: %w", err)
	}
	stillThere := func() error {
		if err := removal.Check(); err != nil {
			return err
		}
		inPlace, err := d.InPlace(lockPath, held)
		if err == nil && !inPlace {
			err = ErrMoved
		}
		return err
	}
	if err := removeFiles(d, folder, removal, stillThere); err != nil {
		return err
	}
	if err := stillThere(); err != nil {
		return err
	}
	if err := removal.Removed(); err != nil {
		return err
	}
	// What is left is empty, so it does no harm if it stays.
	if stillThere() == nil && d.Remove(lockPath) == nil {
		_ = d.RemoveFolder(folder)
	}
	return nil
}

// removeFiles removes all files but the one that is locked. It is called with the lock, because others could use the folder until then.
func removeFiles(d disk.Disk, folder string, removal Removal, stillThere func() error) error {
	entries, err := d.Entries(folder)
	if err != nil {
		return fmt.Errorf("reading folder: %w", err)
	}
	_, files := ownFiles(entries)
	certain, others, err := sortByOwner(d, folder, files, removal.ID, removal.Check)
	if err != nil {
		return err
	}
	// After an interruption, a file must be left that says to which collection the others belong. The journals are the last ones: they say which
	// data files are missing, so nobody can take the rest for a whole collection.
	for _, group := range [][]ownFile{others, certain} {
		if len(group) == 0 {
			continue
		}
		for _, file := range group {
			if err := stillThere(); err != nil {
				return err
			}
			// A file that is not found can be there again in a moment, so that is an error too. The next call sees whether it is gone.
			if err := d.Remove(filepath.Join(folder, file.name)); err != nil {
				return fmt.Errorf("removing file: %w", err)
			}
		}
		if err := d.FlushFolder(folder); err != nil {
			return fmt.Errorf("flushing folder: %w", err)
		}
	}
	return nil
}
