package opendivdb

import (
	"fmt"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
)

// folderGuard keeps a program from changing documents after its folder became a replica. That can only happen while the folder
// has no collection, because OpenReplica refuses it otherwise. So it is enough to look before the first change of each
// collection.
type folderGuard struct {
	folder string
	// checked has the collections that this program may change.
	checked sync.Map
}

func (g *folderGuard) mayChange(collection string) error {
	if _, found := g.checked.Load(collection); found {
		return nil
	}
	if belongsToReplica(g.folder) {
		return fmt.Errorf("%w: %s", ErrReplica, g.folder)
	}
	g.checked.Store(collection, struct{}{})
	return nil
}

// belongsToReplica returns false for a folder without an identity file or with a damaged one. The documents do not depend on
// the file, so it must not keep a program from using them.
func belongsToReplica(folder string) bool {
	file, err := identity.Load(folder)
	return err == nil && file.State().Role == identity.Backup
}

func readOnly(string) error { return ErrReadOnly }
