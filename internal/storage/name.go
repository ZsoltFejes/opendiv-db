package storage

import (
	"errors"
	"fmt"
	"strings"
)

// temporaryFolderName is the folder for files that are still being written. It is not a collection.
const temporaryFolderName = ".opendivdb"

// ErrInvalidName reports a collection name or document ID that cannot be used as a file name.
var ErrInvalidName = errors.New("invalid name")

// checkName rejects names that would lead outside the folder they belong to.
func checkName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	return nil
}

// CheckCollectionName returns ErrInvalidName if no collection can have this name.
func CheckCollectionName(name string) error {
	// Some disks ignore case, so every spelling could be the same folder.
	if strings.EqualFold(name, temporaryFolderName) {
		return fmt.Errorf("%w: %q is reserved", ErrInvalidName, name)
	}
	return checkName(name)
}
