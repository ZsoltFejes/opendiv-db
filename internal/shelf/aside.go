package shelf

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// damagedSuffix is added to the names of data files that are in no list and may have something that no other file has.
const damagedSuffix = ".damaged"

// setAside gives a data file another name, under which nobody reads it, and waits until that is on the drive. That it is gone already is no
// error.
func (s *Shelf) setAside(number uint64) error {
	// Others can have put another collection in the place of this one, with files of the same names.
	if err := s.checkFolder(); err != nil {
		return err
	}
	name, err := s.nameAside(number)
	if err != nil {
		return err
	}
	err = s.disk.Rename(filepath.Join(s.folder, datafile.Name(number)), filepath.Join(s.folder, name))
	if err := s.unlessGone(datafile.Name(number), err); err != nil {
		return fmt.Errorf("setting a file aside: %w", err)
	}
	return s.flushFolder()
}

// nameAside returns a name for a damaged file that no other one has. There can be an earlier one with the same number if somebody put a file
// back in its place, and either can have the last copy of something.
func (s *Shelf) nameAside(number uint64) (string, error) {
	entries, err := s.disk.Entries(s.folder)
	if err != nil {
		return "", fmt.Errorf("listing files: %w", err)
	}
	name := datafile.Name(number) + damagedSuffix
	for count := 2; slices.ContainsFunc(entries, func(entry disk.Entry) bool { return entry.Name == name }); count++ {
		name = fmt.Sprintf("%s.%d%s", datafile.Name(number), count, damagedSuffix)
	}
	return name, nil
}

// isAside reports whether a name is one that nameAside gives to a data file.
func isAside(name string, number uint64) bool {
	return strings.HasPrefix(name, datafile.Name(number)+".") && strings.HasSuffix(name, damagedSuffix)
}
