package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// finderFile is what macOS leaves in folders that somebody looked at.
const finderFile = ".DS_Store"

// content says what is in the folder of a collection. Later values are more reason to believe that there are documents.
type content int

const (
	// unknown says that nobody could look into the folder yet.
	unknown content = iota
	// nothing is also a folder that has only other folders. A collection can be a link to a volume, and operating systems have some there.
	nothing
	// unfinished is a collection whose creation was interrupted before it had any file but the lock.
	unfinished
	// foreign are files, but none of this version, for example the documents of version 3.
	foreign
	// withoutJournal is a collection of this version that has data files, but no journal. Its creation was interrupted, or it is damaged.
	withoutJournal
	// established is a collection of this version. Its journal is created last, when it is already certain which key the collection has.
	established
)

var (
	errForeign   = errors.New("its folder has files, but none of version 4")
	errFilesGone = errors.New("the files of the collection are no longer there")
	// errUnlisted is always together with shelf.ErrUnavailable.
	errUnlisted = errors.New("its folder was not created by this database, so it is not used. Move the folder away, or use another name")
)

// inspect finds out what is in the folder of a collection. It changes nothing and needs no lock. If the content is foreign, it also returns
// errForeign with the name of a file.
func inspect(d disk.Disk, path string) (content, error) {
	entries, err := d.Entries(path)
	if err != nil {
		return unknown, fmt.Errorf("reading folder: %w", err)
	}
	return classify(entries)
}

// mayBeCollection reports whether something in the folder of the database can be a collection, by its name and kind. It is not known what a
// link leads to that cannot be followed.
func mayBeCollection(entry disk.Entry) bool {
	return (entry.IsFolder || entry.Err != nil) && CheckCollection(entry.Name) == nil
}

// isAbsent reports whether a collection that must be there is missing, by what inspect returned for its folder: there is no folder, or it has
// no files of a collection. If the folder cannot be read for another reason, nobody knows that.
func isAbsent(found content, err error) bool {
	isGone := errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
	return isGone || found != unknown && found < withoutJournal
}

func classify(entries []disk.Entry) (content, error) {
	found, example := nothing, ""
	for _, entry := range entries {
		switch {
		case entry.IsFolder || entry.Name == finderFile:
		case hasNumber(entry.Name, journal.Name):
			found = max(found, established)
		case hasNumber(entry.Name, datafile.Name):
			found = max(found, withoutJournal)
		case entry.Name == shelf.LockName:
			found = max(found, unfinished)
		case found < foreign:
			found, example = foreign, entry.Name
		}
	}
	if found == foreign {
		return found, fmt.Errorf("%w, for example %q", errForeign, example)
	}
	return found, nil
}

// hasNumber reports whether nameOf returns this name for any number.
func hasNumber(name string, nameOf func(number uint64) string) bool {
	text, _, _ := strings.Cut(name, ".")
	number, err := strconv.ParseUint(text, 10, 64)
	return err == nil && name == nameOf(number)
}

// guardedDisk is the disk of one collection. Between the look into its folder and the lock, a volume can be mounted or unmounted there, so
// it looks once more when the shelf does, which is behind the lock and before anything else is written.
type guardedDisk struct {
	disk.Disk
	path string
	// seen is what was in the folder at the first look.
	seen content
	// checkPlace returns an error if the folder of the database is no longer in its place.
	checkPlace func() error
}

// CreateFolder is only called if the folder is no longer there. In the place of a volume, a new one would be wrong.
func (g guardedDisk) CreateFolder(path string) error {
	return &fs.PathError{Op: "mkdir", Path: path, Err: errFilesGone}
}

// Entries returns an error if the shelf must not use the folder of the collection.
func (g guardedDisk) Entries(path string) ([]disk.Entry, error) {
	entries, err := g.Disk.Entries(path)
	if err != nil || path != g.path {
		return entries, err
	}
	found, err := classify(entries)
	if err == nil && g.seen >= withoutJournal && found < withoutJournal {
		err = errFilesGone
	}
	return entries, errors.Join(err, g.checkPlace())
}
