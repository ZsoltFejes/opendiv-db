package shelf

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// damagedSuffix is added to the names of data files that are in no list and may have something that no other file has.
const damagedSuffix = ".damaged"

// Settle ends a damage that After returned. The caller vouches that the collection has every document again that belongs to the damaged part:
// all of them were stored since then, or After returned them behind the damage. Whatever is not there counts as deleted from now on. The
// damaged files get another name when no other part needs them.
//
// Settle returns a DamageError and changes nothing if there is another damage in this part by now, because documents that were stored
// before that can be lost again. It does the same if no other file had taken the place of the damaged one when After returned the damage.
// After any other error, a part of the damage can be settled already. The damage of a single document ends when that is written, so there is
// nothing to do for it.
func (s *Shelf) Settle(damage *DamageError) error {
	if damage.ID != "" {
		return nil
	}
	s.structure.Lock()
	defer s.structure.Unlock()
	if _, err := s.lastWrite(); err != nil {
		return err
	}
	followers, err := s.followersOf(damage)
	if err != nil || len(followers) == 0 {
		return err
	}
	// The damaged file must be there until everything is on the drive that takes its place.
	if err := s.Flush(); err != nil {
		return err
	}
	return s.guarded(func() error {
		for _, one := range followers {
			if err := s.endDamage(one); err != nil {
				return fmt.Errorf("data file %d: %w", one.file.Header().Number, err)
			}
		}
		return nil
	})
}

// followersOf returns the data files that follow those of the damage. It returns a DamageError if there is more damage in this part. It is
// called with structure held.
func (s *Shelf) followersOf(damage *DamageError) (followers []*member, err error) {
	for _, one := range s.members.Load().sorted {
		if first, last := one.part.Range(); last < damage.First || first > damage.Last {
			continue
		}
		isLater := func(number uint64) bool { return !slices.Contains(damage.Files, number) }
		switch {
		case damage.IsInUse && slices.Contains(damage.Files, one.file.Header().Number):
			return nil, damage
		case damage.IsInUse && len(one.damaged) > 0:
			return nil, one.rangeDamage(errors.New("another file took the place of the damaged one only later"))
		case slices.ContainsFunc(one.damaged, isLater):
			return nil, one.rangeDamage(errors.New("another file was damaged meanwhile"))
		case len(one.damaged) > 0:
			followers = append(followers, one)
		}
	}
	return followers, nil
}

// endDamage puts a copy in the place of a data file that follows damaged ones, and the copy follows none. If this is interrupted, the file
// still follows them. It is called with structure held.
func (s *Shelf) endDamage(follower *member) error {
	follower.gate.Lock()
	defer follower.gate.Unlock()
	// Recovery reads every data file that has its usual name and is in no list, and would take what it finds for lost writes. So a damaged
	// file gets its other name before it leaves the last list.
	if err := s.setAside(s.neededOnlyBy(follower)...); err != nil {
		return err
	}
	inJournals := sync.OnceValues(func() (*savedWrites, error) { return s.savedWrites(follower) })
	created, err := s.takeOver(follower, []successor{{part: follower.part, fill: copyOf(follower.file, follower.part, inJournals)}})
	if err != nil {
		return err
	}
	for _, one := range created {
		if len(one.damaged) > 0 { // The follower was damaged too.
			return one.rangeDamage(nil)
		}
	}
	return nil
}

// neededOnlyBy returns the damaged files that a data file follows and no other one does. It is called with structure held.
func (s *Shelf) neededOnlyBy(follower *member) []uint64 {
	return slices.DeleteFunc(slices.Clone(follower.damaged), func(number uint64) bool {
		return slices.ContainsFunc(s.members.Load().sorted, func(other *member) bool {
			return other != follower && slices.Contains(other.damaged, number)
		})
	})
}

// setAside gives data files another name, under which nobody reads them, and waits until that is on the drive. Those that are gone already
// are no error.
func (s *Shelf) setAside(numbers ...uint64) error {
	for _, number := range numbers {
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
