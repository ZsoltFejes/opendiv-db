package shelf

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// successor describes a data file that takes the place of another one, or of a part of it.
type successor struct {
	part part.Part
	// damaged are the files that it follows, because they were damaged.
	damaged []uint64
	// fill writes the records of the file.
	fill func(file *datafile.File) error
}

// createMember creates a data file and flushes it, but not its name. It is called with structure held.
func (s *Shelf) createMember(wanted successor) (*member, error) {
	number := s.newNumber()
	file, err := datafile.Create(s.disk, s.folder, number, len(wanted.damaged) > 0, s.settings.Keys)
	if err != nil {
		return nil, err
	}
	created := &member{part: wanted.part, file: file, damaged: wanted.damaged}
	if err = wanted.fill(file); err == nil {
		err = file.Flush()
	}
	if err != nil {
		return nil, errors.Join(err, s.removeMembers([]*member{created}))
	}
	created.flushed = file.Extent()
	return created, nil
}

// removeMembers removes data files that were never used.
func (s *Shelf) removeMembers(unused []*member) error {
	var problems []error
	for _, one := range unused {
		problems = append(problems, one.file.Close(), s.removeFiles(datafile.Name, []uint64{one.file.Header().Number}))
	}
	return errors.Join(problems...)
}

// createJournal creates a journal with these records and flushes it, but not its name. It is called with structure held.
func (s *Shelf) createJournal(start journal.Start, records []record.Record) (*journal.Journal, error) {
	number := s.newNumber()
	created, err := journal.Create(s.disk, s.folder, number, s.settings.Keys, start)
	if err != nil {
		return nil, err
	}
	for _, r := range records {
		if err = created.Write(r); err != nil {
			break
		}
		created.Commit()
	}
	if err == nil {
		err = created.Flush()
	}
	if err != nil {
		return nil, errors.Join(err, created.Close(), s.removeFiles(journal.Name, []uint64{number}))
	}
	return created, nil
}

// removeFiles removes files of a kind, whose names are not flushed.
func (s *Shelf) removeFiles(name func(number uint64) string, numbers []uint64) error {
	for _, number := range numbers {
		if err := s.disk.Remove(filepath.Join(s.folder, name(number))); err != nil {
			return fmt.Errorf("removing file: %w", err)
		}
	}
	return nil
}

// replace writes new data files that take the place of one. It is called with structure and the gate of the file held. After an error,
// the file is still in use.
func (s *Shelf) replace(old *member, wanted []successor) error {
	// If the new files are left over after a power failure, their writes must not look as if they had been lost.
	if err := s.Flush(); err != nil {
		return err
	}
	created := make([]*member, 0, len(wanted))
	for _, one := range wanted {
		added, err := s.createMember(one)
		if err != nil {
			return errors.Join(err, s.removeMembers(created))
		}
		created = append(created, added)
	}
	// The journal must never name a file that can still get lost.
	if err := s.flushFolder(); err != nil {
		return errors.Join(err, s.removeMembers(created))
	}
	number, isRemovable, err := s.logReplacement(old, created)
	if isRemovable {
		return errors.Join(err, s.removeMembers(created))
	}
	if err == nil {
		err = s.waitFor(number)
	}
	if err != nil {
		// The replacement can be on the drive, and then the next program needs the files.
		return errors.Join(err, closeMembers(created))
	}
	s.writing.Lock()
	s.exchange(old, created)
	s.writing.Unlock()
	// Nothing depends on this file any more. The journal has what was not flushed.
	_ = old.file.Close()
	return nil
}

// logReplacement writes the replacement into the journal. If it returns an error and the journal is as before, the new files can be
// removed.
func (s *Shelf) logReplacement(old *member, created []*member) (number uint64, isRemovable bool, err error) {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.refusal(); err != nil {
		return 0, true, err
	}
	replacement := journal.Replacement{Old: old.file.Header().Number}
	for _, one := range created {
		// Nobody writes to this part meanwhile, so the files have all of its writes.
		one.last = s.next - 1
		replacement.New = append(replacement.New, one.info())
	}
	err = s.log(journal.ReplacementRecord(s.next, replacement))
	return s.next - 1, err != nil && s.failure == nil, err
}

func closeMembers(files []*member) error {
	var problems []error
	for _, one := range files {
		problems = append(problems, one.file.Close())
	}
	return errors.Join(problems...)
}

// exchange lets other data files take the place of one. It is called with writing held.
func (s *Shelf) exchange(old *member, successors []*member) {
	files := make([]*member, 0, len(s.members.Load().sorted)+len(successors)-1)
	for _, one := range s.members.Load().sorted {
		if one != old {
			files = append(files, one)
		}
	}
	s.members.Store(newMembers(append(files, successors...)))
}
