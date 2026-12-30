package folder

import (
	"cmp"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// ErrListMissing reports a database that has lost its list of the collections. It is also shelf.ErrUnavailable.
var ErrListMissing error = listError{errors.New(
	`the list of the collections is missing. "opendivdb rebuild-list" or RebuildList writes it again`)}

// listError says why a database cannot be used without its list. It is shelf.ErrUnavailable, but does not have the text of that, which is about
// a single collection.
type listError struct{ reason error }

func (e listError) Error() string { return e.reason.Error() }

func (e listError) Unwrap() error { return e.reason }

// Is reports whether target is shelf.ErrUnavailable.
func (listError) Is(target error) bool { return target == shelf.ErrUnavailable }

// explainList makes a listError of an error of the register if the list is damaged. A list from a newer version is not lost.
func explainList(err error) error {
	if errors.Is(err, register.ErrUnreadable) {
		return listError{err}
	}
	return err
}

// loadList returns the list of the collections, and writes an empty one first if there is none. entries is what the folder has. If there is a
// collection, loadList returns ErrListMissing and changes nothing: only the lost list knows which ones were deleted and which are missing. A
// folder that cannot be read can be such a collection, for example on a volume that is away, so it is an error too, which is
// shelf.ErrUnavailable. As in RebuildList, that is not true for names like those of other programs, or a new database could not be opened on a
// volume with hidden folders of the operating system.
func (f *Folder) loadList(entries []disk.Entry) (*register.Register, error) {
	inThisFolder := placeDisk{Disk: f.disk, checkPlace: f.CheckPlace}
	list, err := register.Load(inThisFolder, f.path)
	if err != nil {
		return nil, explainList(err)
	}
	if list.IsThere() {
		return list, nil
	}
	var uncertain error
	for _, entry := range entries {
		if !mayBeCollection(entry) {
			continue
		}
		found, err := inspect(f.disk, filepath.Join(f.path, entry.Name))
		switch {
		case found >= withoutJournal:
			return nil, f.listIsMissing()
		case found == unknown && !mayBelongToOthers(entry.Name) && uncertain == nil:
			uncertain = listError{fmt.Errorf("the list of the collections is missing, and nobody can say whether %q is a collection. "+
				"Bring its folder back, for example by mounting its volume, or move it away if it is none: %w", entry.Name, err)}
		}
	}
	if uncertain != nil {
		return nil, cmp.Or(f.CheckPlace(), uncertain)
	}
	if err := register.Create(inThisFolder, f.path, nil); err != nil {
		return nil, err
	}
	return register.Load(inThisFolder, f.path)
}

// listIsMissing returns ErrListMissing, or the error of CheckPlace, because another folder says nothing about the list of this database.
func (f *Folder) listIsMissing() error {
	return cmp.Or(f.CheckPlace(), ErrListMissing)
}
