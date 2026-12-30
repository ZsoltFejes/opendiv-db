package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// ErrUncertain reports that nobody can say whether all files in a folder belong to the same collection.
var ErrUncertain = errors.New("it is not certain that the files belong to the collection")

// ErrOtherName reports that the files belong to a collection with another name. The key of the database is right then.
var ErrOtherName = errors.New("the files belong to a collection with another name, so somebody exchanged or renamed the folders")

// ownFile is a file whose name can be that of a file of a collection.
type ownFile struct {
	name      string
	isJournal bool
	// isAside says that the file was damaged and nothing reads it any more.
	isAside bool
}

// ownFiles returns whether a folder has the file that is locked, and all other files of the collection. The journals are last.
func ownFiles(entries []disk.Entry) (hasLock bool, files []ownFile) {
	var journals []ownFile
	for _, entry := range entries {
		if entry.IsFolder {
			continue
		}
		if entry.Name == LockName {
			hasLock = true
			continue
		}
		number, isNumbered := numberOf(entry.Name)
		switch {
		case !isNumbered:
		case entry.Name == journal.Name(number):
			journals = append(journals, ownFile{name: entry.Name, isJournal: true})
		case entry.Name == datafile.Name(number):
			files = append(files, ownFile{name: entry.Name})
		case isAside(entry.Name, number):
			files = append(files, ownFile{name: entry.Name, isAside: true})
		}
	}
	return hasLock, append(files, journals...)
}

// readHeader calls decode with the header of a file, and with the second copy if there is one and the first cannot be used. It returns
// record.ErrDamaged if the file has no header.
func (o ownFile) readHeader(d disk.Disk, folder string, decode func(header []byte) error) error {
	path := filepath.Join(folder, o.name)
	file, err := d.Open(path)
	if errors.Is(err, syscall.EIO) {
		err = fmt.Errorf("%w: %w", record.ErrDamaged, err)
	}
	if err != nil {
		return fmt.Errorf("reading header of %s: %w", o.name, err)
	}
	places := []int64{0}
	if o.isJournal {
		places = journal.HeaderPlaces()
	}
	for _, place := range places {
		var content []byte
		if content, _, err = disk.ReadAround(file, place, record.HeaderSize); err == nil {
			err = decode(content)
		}
		if !errors.Is(err, record.ErrDamaged) {
			break
		}
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return fmt.Errorf("reading header of %s: %w", o.name, err)
	}
	return nil
}

func (o ownFile) collection(d disk.Disk, folder string) (id record.CollectionID, err error) {
	err = o.readHeader(d, folder, func(header []byte) (err error) {
		id, err = record.CollectionOf(header)
		return err
	})
	return id, err
}

// readable returns the files that are in use according to their names.
func readable(d disk.Disk, folder string) ([]ownFile, error) {
	entries, err := d.Entries(folder)
	if err != nil {
		return nil, fmt.Errorf("reading folder: %w", err)
	}
	_, files := ownFiles(entries)
	used := files[:0]
	for _, file := range files {
		if !file.isAside {
			used = append(used, file)
		}
	}
	return used, nil
}

// IDOf returns the ID of the collection in a folder, also if the files have another key or cannot be used. It returns ErrUncertain if no
// header can be read, or if there are several collections. It changes nothing and needs no lock.
func IDOf(d disk.Disk, folder string) (record.CollectionID, error) {
	files, err := readable(d, folder)
	if err != nil {
		return record.CollectionID{}, err
	}
	var found record.CollectionID
	for _, file := range files {
		id, err := file.collection(d, folder)
		switch {
		case errors.Is(err, record.ErrDamaged):
		case err != nil:
			return record.CollectionID{}, err
		case found != (record.CollectionID{}) && found != id:
			return record.CollectionID{}, fmt.Errorf("%w: there are files of several ones", ErrUncertain)
		default:
			found = id
		}
	}
	if found == (record.CollectionID{}) {
		return found, fmt.Errorf("%w: no header can be read", ErrUncertain)
	}
	return found, nil
}

// CheckKey returns nil if a file of a collection has the key, record.ErrWrongKey or ErrOtherName if there are only others, and another error if
// nobody can say that. Files of other collections in the folder do not count. It changes nothing and needs no lock.
func CheckKey(d disk.Disk, folder string, id record.CollectionID, keys record.Keys) error {
	files, err := readable(d, folder)
	if err != nil {
		return err
	}
	result := fmt.Errorf("%w: no header of it can be read", ErrUncertain)
	for _, file := range files {
		err := file.readHeader(d, folder, func(header []byte) error {
			found, err := record.CollectionOf(header)
			if err == nil && found != id {
				err = fmt.Errorf("%w: the file has the ID %x", ErrUncertain, found)
			}
			if err != nil {
				return err
			}
			decoded, err := record.DecodeHeader(header, keys)
			if err == nil && decoded.HasOtherName {
				err = ErrOtherName
			}
			return err
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, record.ErrWrongKey) || errors.Is(err, ErrOtherName) {
			result = err
		}
	}
	return result
}

// sortByOwner checks whether files belong to a collection. It returns those that say so in the order in which they were given, and the others,
// whose header cannot be read. It returns ErrUncertain if a file belongs to another collection, or if none says that it belongs to this one.
func sortByOwner(d disk.Disk, folder string, files []ownFile, wanted record.CollectionID, check func() error) (certain, others []ownFile, err error) {
	for _, file := range files {
		if err := check(); err != nil {
			return nil, nil, err
		}
		id, err := file.collection(d, folder)
		switch {
		case err == nil && wanted != (record.CollectionID{}) && id == wanted:
			certain = append(certain, file)
		case err == nil:
			return nil, nil, fmt.Errorf("%w: %s has the ID %x, and that of the collection is %s", ErrUncertain, file.name, id, describeID(wanted))
		case errors.Is(err, record.ErrDamaged):
			others = append(others, file)
		case errors.Is(err, record.ErrNewerVersion), errors.Is(err, fs.ErrNotExist): // It is there, but can be a link that leads nowhere.
			return nil, nil, fmt.Errorf("%w: %w", ErrUncertain, err)
		default:
			return nil, nil, err
		}
	}
	if len(certain) == 0 && len(others) > 0 {
		return nil, nil, fmt.Errorf("%w: no header can be read", ErrUncertain)
	}
	return certain, others, nil
}

func describeID(id record.CollectionID) string {
	if id == (record.CollectionID{}) {
		return "not known"
	}
	return fmt.Sprintf("%x", id)
}
