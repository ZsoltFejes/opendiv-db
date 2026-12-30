package folder

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// RebuildList writes the list of the collections if it is lost, and returns their names. It must be called before OpenCollections. The list gets
// every folder with files of a collection, as a collection in use, except for those with a name that no collection can have, for example
// because it is not valid UTF-8, and for those in leftOut:
//
//   - those whose files belong to another name or key, judged by the headers that can be read, and
//   - those that cannot be read and whose name begins with a dot or ends in .tmp, because operating systems and other programs have such folders.
//
// Their errors are shelf.ErrUnavailable with the reason. The names and leftOut are in alphabetical order.
//
// A collection that is not in the list is not missed when its folder is gone. So the caller has to look at leftOut before the database is used.
// If any other folder or a file of a collection cannot be opened, or a newer version wrote it, RebuildList returns an error and writes nothing.
// It does the same with record.ErrWrongKey if there are folders with another key and none shows that the key is right. If no header can be read,
// nobody knows that, and it is no error.
//
// If the list is not lost, RebuildList returns the error of register.CheckLost, whatever else is wrong. After an error while writing, the new
// list can be in its place already. Then the next attempt returns register.ErrReadable.
func (f *Folder) RebuildList(settings func(collection string) shelf.Settings) (collections []string, leftOut []State, err error) {
	if err := register.CheckLost(f.disk, f.path); err != nil {
		return nil, nil, err
	}
	entries, err := f.disk.Entries(f.path)
	if err != nil {
		return nil, nil, fmt.Errorf("listing collections: %w", err)
	}
	found := make(map[string]register.Entry)
	provesKey, withOtherKey := false, ""
	for _, entry := range entries {
		// It is not known what a link leads to that cannot be followed.
		if isFile := !entry.IsFolder && entry.Err == nil; isFile || CheckCollection(entry.Name) != nil {
			continue
		}
		path := filepath.Join(f.path, entry.Name)
		seen, err := inspect(f.disk, path)
		switch {
		case seen == unknown && !mayBelongToOthers(entry.Name):
			return nil, nil, fmt.Errorf("nobody can say whether %q is a collection: %w", entry.Name, err)
		case seen == unknown:
			leftOut = append(leftOut, State{Name: entry.Name, Err: unavailableError(entry.Name, err)})
			continue
		case seen < withoutJournal:
			continue
		}
		id, err := shelf.IDOf(f.disk, path)
		if err == nil {
			err = shelf.CheckKey(f.disk, path, id, settings(entry.Name).Keys)
			provesKey = provesKey || err == nil || errors.Is(err, shelf.ErrOtherName)
		}
		switch {
		case err == nil, errors.Is(err, shelf.ErrUncertain): // Damaged files are no reason to forget the collection.
			found[entry.Name] = register.Entry{State: register.Live, ID: id}
		case errors.Is(err, record.ErrWrongKey), errors.Is(err, shelf.ErrOtherName):
			leftOut = append(leftOut, State{Name: entry.Name, Err: unavailableError(entry.Name, err)})
			if errors.Is(err, record.ErrWrongKey) {
				withOtherKey = entry.Name
			}
		default:
			return nil, nil, fmt.Errorf("collection %q: %w", entry.Name, err)
		}
	}
	if withOtherKey != "" && !provesKey {
		return nil, nil, fmt.Errorf("%w: collection %q, and no other one shows that the key is right", record.ErrWrongKey, withOtherKey)
	}
	// What is in another folder says nothing about this database.
	if err := f.CheckPlace(); err != nil {
		return nil, nil, err
	}
	if err := register.Create(placeDisk{Disk: f.disk, checkPlace: f.CheckPlace}, f.path, found); err != nil {
		return nil, nil, err
	}
	return slices.Sorted(maps.Keys(found)), leftOut, nil
}
