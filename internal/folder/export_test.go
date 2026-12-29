package folder

import "github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"

// CollectionDuringClose does what Collection does if Close is called directly after it looked whether the Folder is closed.
func (f *Folder) CollectionDuringClose(name string) (*shelf.Shelf, error) {
	return f.collections[name].get()
}
