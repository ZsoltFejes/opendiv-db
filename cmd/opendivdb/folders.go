package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"golang.org/x/text/unicode/norm"
)

// liesInside returns whether inner is the folder outer or somewhere in it, also if links lead there or the folders do not exist
// yet. Both paths must be absolute.
func liesInside(inner, outer string) bool {
	// Going up from the path itself finds a link in outer that leads somewhere else, and going up from where it leads finds a
	// link from somewhere else into outer.
	for _, start := range []string{inner, withoutLinks(inner)} {
		for folder := start; ; folder = filepath.Dir(folder) {
			if sameFolder(folder, outer) {
				return true
			}
			if folder == filepath.Dir(folder) {
				break
			}
		}
	}
	return false
}

// withoutLinks returns the path to which path leads. The part of it that does not exist stays as it is.
func withoutLinks(path string) string {
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		return resolved
	}
	parent := filepath.Dir(path)
	if parent == path {
		return path
	}
	return filepath.Join(withoutLinks(parent), filepath.Base(path))
}

// hasBrokenLink returns whether path leads through a link that cannot be followed.
func hasBrokenLink(path string) bool {
	for folder := path; folder != filepath.Dir(folder); folder = filepath.Dir(folder) {
		if _, err := os.Stat(folder); err == nil {
			return false
		}
		if information, err := os.Lstat(folder); err == nil && information.Mode()&fs.ModeSymlink != 0 {
			return true
		}
	}
	return false
}

// sameFolder asks the disk, which knows about links and whether letter case matters. Folders that do not exist are the same if
// they have the same name in the same folder. Letter case and how Unicode builds the letters do not count then, because the disk
// cannot be asked.
func sameFolder(a, b string) bool {
	informationA, errA := os.Stat(a)
	informationB, errB := os.Stat(b)
	if errA == nil && errB == nil {
		return os.SameFile(informationA, informationB)
	}
	if errA == nil || errB == nil || a == filepath.Dir(a) || b == filepath.Dir(b) {
		return false
	}
	return strings.EqualFold(norm.NFD.String(filepath.Base(a)), norm.NFD.String(filepath.Base(b))) && sameFolder(filepath.Dir(a), filepath.Dir(b))
}

// folderProblem explains why the folder of a database cannot be opened. It shows neither a path that does not exist, because
// that is a value from the settings, nor the error of a document, because that can have a part of its content in it.
func folderProblem(err error) error {
	const folder = "the folder in database.path "
	switch {
	case errors.Is(err, opendivdb.ErrInUse):
		return fmt.Errorf(folder+`is used by another program, for example "opendivdb serve" or "opendivdb backup". Stop that first: %w`, opendivdb.ErrInUse)
	case errors.Is(err, opendivdb.ErrWrongKey):
		return wrongKeyProblem(opendivdb.ErrWrongKey)
	case errors.Is(err, opendivdb.ErrReplica):
		return fmt.Errorf(folder+`belongs to a backup. If this system should take over, stop the backup and use "opendivdb promote" first: %w`, opendivdb.ErrReplica)
	case errors.Is(err, opendivdb.ErrNotReplica):
		return fmt.Errorf(folder+"cannot be used for a backup. It must be empty, or have been used for a backup before: %w", opendivdb.ErrNotReplica)
	// Before ErrIdentity, because both are true if another folder is in the place of the database, and then no file is damaged. Only the text
	// around the reason names the collection that is in the way.
	case errors.Is(err, opendivdb.ErrUnavailable):
		return unusableFolder(errors.New(textWithoutPaths(err)))
	case errors.Is(err, opendivdb.ErrIdentity):
		return fmt.Errorf(folder+"cannot be used, because its file .opendivdb-identity is damaged or from another version of the program: %w", opendivdb.ErrIdentity)
	}
	return unusableFolder(withoutPath(err))
}

func wrongKeyProblem(reason error) error {
	return fmt.Errorf("the encryption key from %s, or the salt from %s, is not the one of the database in database.path: %w",
		encryptionKeySource.origin(), saltSource.origin(), reason)
}

func unusableFolder(reason error) error {
	return fmt.Errorf("the folder in database.path cannot be used: %w", reason)
}
