package storage

import (
	"errors"
	"fmt"
	"strings"
)

// temporaryFolderName is the folder in each collection for files that are still being written.
const temporaryFolderName = ".opendivdb"

// reservedPrefix starts the names of files in the folder of the database that are not collections.
const reservedPrefix = ".opendivdb-"

// LostAndFound is a folder that Linux creates at the top of a volume for files that it repaired. It is not a collection.
const LostAndFound = "lost+found"

// ErrInvalidName reports a collection name or document ID that cannot be used as a file name.
var ErrInvalidName = errors.New("invalid name")

// CheckCollection returns ErrInvalidName if no collection can have this name.
func CheckCollection(name string) error {
	// Some disks ignore case, so every spelling could be the same file.
	if len(name) >= len(reservedPrefix) && strings.EqualFold(name[:len(reservedPrefix)], reservedPrefix) {
		return fmt.Errorf("%w: collection %q is reserved", ErrInvalidName, name)
	}
	if name == LostAndFound {
		return fmt.Errorf("%w: collection %q belongs to the operating system", ErrInvalidName, name)
	}
	return checkName("collection", name)
}

func checkID(id string) error {
	// Some disks ignore case, so every spelling could be the same folder.
	if strings.EqualFold(id, temporaryFolderName) {
		return fmt.Errorf("%w: document ID %q is reserved", ErrInvalidName, id)
	}
	return checkName("document ID", id)
}

// checkName rejects names that would lead outside the folder they belong to, and names no disk accepts.
func checkName(kind, name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return fmt.Errorf("%w: %s %q", ErrInvalidName, kind, name)
	}
	return nil
}
