package opendivdb

import (
	"errors"
	"fmt"
	"os"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// RebuildList writes the list of the collections again after both of its files were lost or damaged, and returns what it found. It works for a
// main copy and for a replica, and changes nothing else. Before that, put everything in its place, for example mount all volumes, because the
// list gets what is there:
//
//   - Collections that were deleted are in use again if their files are still there.
//   - Collections whose folder is missing or empty are not in the list, and nobody reports them any more. So compare the names with what you
//     expect. If a folder is lost, the collection has to come from a backup.
//   - Folders whose files belong to a collection with another name or key are left out, judged by the headers that can be read. Without
//     encryption, nobody can tell a copied or renamed folder from the original, so it is in the list.
//   - Folders that cannot be read, and links that lead nowhere, are left out if their name begins with a dot or ends in .tmp, because operating
//     systems and other programs have such folders.
//
// Look at RebuiltList.LeftOut before you use the database. If your own collections are in it with ErrWrongKey, the key or the salt of
// config is that of another database, from which a folder was copied into this one. Then move both files of the list away before you try again.
// Do the same if you put a folder back, or give it its old name back, after the list was written: nothing else adds a folder to it.
//
// Folders without files of version 4, and those with a name that no collection can have, are neither in the list nor in LeftOut.
//
// Before you rebuild the list of a main copy, stop its live backup, and start it again only when no collection is missing. Otherwise, it can
// remove documents that only it still has.
//
// RebuildList returns ErrInUse if somebody uses the database, and ErrListReadable if the list can be read. If one of its files cannot be
// opened or is from a newer version, that is another error, because this file can be the later one. It returns ErrWrongKey if there are
// collections with another key and none shows that the key of config is right. If they are all too damaged to tell, that is no error. It also
// returns an error if it cannot open any other folder or a file of a collection, or if a newer version wrote one. After an error while
// writing, the whole list can be in its place already. Then the next attempt returns ErrListReadable. With every error, the RebuiltList is
// empty.
func RebuildList(config Config) (RebuiltList, error) {
	rebuilt, err := rebuildList(disk.System{}, config)
	if err != nil {
		return RebuiltList{}, fmt.Errorf("rebuilding the list of the collections: %w", err)
	}
	return rebuilt, nil
}

// RebuiltList is what RebuildList found in the folder of a database. Both lists are in alphabetical order.
type RebuiltList struct {
	// Collections are the names in the new list.
	Collections []string
	// LeftOut are folders that have files of a collection or cannot be read, and are not in the new list. Err is ErrUnavailable together with the reason.
	LeftOut []CollectionState
}

func rebuildList(d disk.Disk, config Config) (rebuilt RebuiltList, err error) {
	locked, _, keysFor, err := lockDatabase(d, config, mayBeRebuilt)
	if err != nil {
		return RebuiltList{}, err
	}
	collections, leftOut, err := locked.RebuildList(func(collection string) shelf.Settings {
		return shelf.Settings{Keys: keysFor(collection)}
	})
	rebuilt.Collections = collections
	for _, state := range leftOut {
		rebuilt.LeftOut = append(rebuilt.LeftOut, CollectionState(state))
	}
	return rebuilt, errors.Join(identityError(err), locked.Close())
}

// mayBeRebuilt returns an error if there is no folder, because locking it would create one, or if only a newer version can use it.
func mayBeRebuilt(path string) error {
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("finding database folder: %w", err)
	}
	if err := isUsable(path); !errors.Is(err, ErrReplica) {
		return err
	}
	return nil
}
