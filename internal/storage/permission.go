package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"syscall"
)

// checkPermissions tries whether files can be created in the folder of the database and removed again. Without this, a
// program with the wrong permissions would start and only fail when it writes. Reading the folder is not tried, because New
// lists it anyway.
func checkPermissions(folder string) error {
	file, err := os.CreateTemp(folder, reservedPrefix+"check-*")
	if err != nil {
		return permissionError(err)
	}
	return permissionError(errors.Join(file.Close(), os.Remove(file.Name())))
}

// permissionError returns nil for every other error. For example, a program can still read and delete documents on a full
// disk.
func permissionError(err error) error {
	switch {
	case errors.Is(err, fs.ErrPermission):
		return fmt.Errorf("no permission to change files in the database folder: %w", err)
	case errors.Is(err, syscall.EROFS):
		return fmt.Errorf("the database folder is read-only: %w", err)
	}
	return nil
}
