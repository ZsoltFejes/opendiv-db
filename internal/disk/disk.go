// Package disk has the file operations that the storage needs. Nothing else in the storage touches the file system, so that tests
// can run it on a simulated disk.
package disk

import (
	"errors"
	"io"
)

// ErrInUse reports that somebody else holds a lock.
var ErrInUse = errors.New("folder is used by another program")

// File is an open file. After Close, every method returns fs.ErrClosed.
type File interface {
	io.ReaderAt
	io.WriterAt
	// Truncate cuts the file to length bytes.
	Truncate(length int64) error
	Size() (int64, error)
	// Flush waits until the content is on the drive. After an error, nobody knows what is there, and another call that
	// succeeds proves nothing.
	Flush() error
	Close() error
}

// Entry is something in a folder.
type Entry struct {
	Name string
	// IsFolder is also true for a link to a folder.
	IsFolder bool
	// Err says why nobody can find out what this is, for example because it is a link that leads nowhere.
	Err error
}

// Lock keeps others from locking the same file. The operating system releases it when the program ends in any way.
type Lock interface {
	Close() error
}

// Disk creates and finds files. A new, renamed or removed name can get lost in a power failure until its folder was flushed.
type Disk interface {
	// Create returns fs.ErrExist if the file exists.
	Create(path string) (File, error)
	// Open opens an existing file for reading and writing.
	Open(path string) (File, error)
	Remove(path string) error
	Rename(from, to string) error
	// CreateFolder returns fs.ErrExist if there is something with this name.
	CreateFolder(path string) error
	// RemoveFolder removes an empty folder. For a file and for a link to a folder, it returns an error.
	RemoveFolder(path string) error
	// Entries returns the content of a folder in the order of the names.
	Entries(path string) ([]Entry, error)
	// FlushFolder waits until the names in a folder are on the drive. Unlike with files, a call that succeeds after a failed one
	// covers everything, because a file system that cannot write its own journal accepts no more changes.
	FlushFolder(path string) error
	// Free returns how many bytes can still be written to files in a folder. That can be too much, for example if there is another limit.
	Free(folder string) (int64, error)
	// Lock locks a file and creates it if necessary. It returns ErrInUse if somebody holds the lock. The file stays when the
	// lock is closed, because removing it could take it away from the next one.
	Lock(path string) (Lock, error)
	// InPlace reports whether path still leads to the locked file, and not to nothing or another one.
	InPlace(path string, lock Lock) (bool, error)
}
