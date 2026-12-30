package folder

import (
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// CollectionDuringClose does what Collection does if Close is called directly after it looked whether the Folder is closed.
func (f *Folder) CollectionDuringClose(name string) (*shelf.Shelf, error) {
	return f.collections[name].get()
}

// TakeOverModel does with an entry what TakeOver does with a collection, without any files, and reports whether it would remove them.
func TakeOverModel(own, main register.Entry) (next register.Entry, removesFiles bool) {
	switch reactionTo(own, main) {
	case removeFiles:
		gone := register.Entry{State: register.Gone, DeletedAt: own.DeletedAt, FinalDeletedAt: own.DeletedAt}
		next, _ = TakeOverModel(gone, main)
		return next, true
	case takeDeletion:
		return deletedLike(own, main), false
	case restore:
		return register.Entry{State: register.Live, FinalDeletedAt: own.FinalDeletedAt}, false
	}
	return own, false
}
