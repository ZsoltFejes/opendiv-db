package folder

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"syscall"
	"unicode/utf8"
)

// reservedPrefix starts the names of files in the folder of the database that are not collections.
const reservedPrefix = ".opendivdb-"

// LostAndFound is a folder that Linux creates at the top of a volume for files that it repaired. It is not a collection.
const LostAndFound = "lost+found"

// ErrInvalidName reports a name that a collection cannot have.
var ErrInvalidName = errors.New("invalid name")

// OccupiedError reports that a collection cannot be created, because something else is in its place. Usually, that is a collection whose
// name differs only in letter case or in how Unicode builds the letters. Some disks treat such names as the same one, so no disk may have
// both. It is an ErrInvalidName.
type OccupiedError struct {
	// Collection is the name of what is there. If that is not a folder, it can be the name of the collection itself.
	Collection string
}

func (e *OccupiedError) Error() string {
	return fmt.Sprintf("its place in the folder of the database is taken by %q", e.Collection)
}

// Is reports whether target is ErrInvalidName.
func (e *OccupiedError) Is(target error) bool { return target == ErrInvalidName }

// CheckCollection returns ErrInvalidName if no collection can have this name. A disk can refuse other names too.
func CheckCollection(name string) error {
	switch {
	case name == "", name == ".", name == "..", strings.ContainsAny(name, "/\\\x00"):
		return fmt.Errorf("%w: collection %q", ErrInvalidName, name)
	case !utf8.ValidString(name):
		return fmt.Errorf("%w: collection %q is not valid UTF-8", ErrInvalidName, name)
	// Some disks ignore case, so every spelling could be the same file.
	case len(name) >= len(reservedPrefix) && strings.EqualFold(name[:len(reservedPrefix)], reservedPrefix):
		return fmt.Errorf("%w: collection %q is reserved", ErrInvalidName, name)
	case name == LostAndFound:
		return fmt.Errorf("%w: collection %q belongs to the operating system", ErrInvalidName, name)
	}
	return nil
}

// mayBelongToOthers reports whether a name looks like that of a folder of the operating system or of another program.
func mayBelongToOthers(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp")
}

// seemsToBelongToOthers reports whether a folder has such a name, and nothing in it speaks against that. Nobody knows what is in a hidden folder
// that cannot be read, but usually it is one of the operating system, or a link that a program uses as a lock.
func seemsToBelongToOthers(name string, found content) bool {
	return (found <= nothing || found == foreign) && mayBelongToOthers(name)
}

// refusesName reports whether an error from creating a folder says that the disk cannot have one with this name, because it is too long or
// has a character that is not allowed.
func refusesName(err error) bool {
	var creating *fs.PathError
	return errors.Is(err, syscall.ENAMETOOLONG) || errors.Is(err, syscall.EILSEQ) ||
		errors.Is(err, syscall.EINVAL) && errors.As(err, &creating) && creating.Op == "mkdir"
}
