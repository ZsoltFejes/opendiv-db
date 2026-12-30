package folder

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// checkPermissions tries whether files can be created in the folder of the database and removed again. Without this, a program with the
// wrong permissions would start and only fail when it creates a collection. Reading the folder is not tried, because OpenCollections
// lists it anyway.
func checkPermissions(d disk.Disk, folder string) error {
	path := filepath.Join(folder, reservedPrefix+"check-"+rand.Text())
	file, err := d.Create(path)
	if err != nil {
		return permissionError(err)
	}
	return permissionError(errors.Join(file.Close(), d.Remove(path)))
}

// permissionError returns nil for every other error. For example, a program can still read documents on a full disk.
func permissionError(err error) error {
	switch {
	case errors.Is(err, fs.ErrPermission):
		return fmt.Errorf("no permission to change files in the database folder: %w", err)
	case errors.Is(err, syscall.EROFS):
		return fmt.Errorf("the database folder is read-only: %w", err)
	}
	return nil
}
