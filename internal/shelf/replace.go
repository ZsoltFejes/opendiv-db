package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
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

// createMember creates a data file, flushes it, but not its name, and reads it. It is called with structure held.
func (s *Shelf) createMember(wanted successor) (*member, error) {
	number, err := s.newNumber()
	if err != nil {
		return nil, err
	}
	header := record.NewHeader(record.DataFile, number, s.id)
	file, err := datafile.Create(s.dataDisk(), s.folder, header, len(wanted.damaged) > 0, s.settings.Keys)
	if err != nil {
		return nil, err
	}
	created := &member{part: wanted.part, file: file, damaged: wanted.damaged}
	if err = wanted.fill(file); err == nil {
		err = file.Flush()
	}
	if err == nil {
		var unreadable []record.Record
		if unreadable, err = file.Verify(0); isFileDamage(err) || len(unreadable) > 0 {
			// The type of this error would say that the file is damaged whose place the new one takes.
			err = fmt.Errorf("reading a new data file: %d documents are damaged, %v", len(unreadable), err)
		}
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

// journalNumber returns the number for a new journal of a collection that exists already. The number before it stays unused, because only
// the journal that is created together with the collection follows its data file. So an empty collection cannot be mixed up with one that
// lost its documents.
func (s *Shelf) journalNumber() (uint64, error) {
	if _, err := s.newNumber(); err != nil {
		return 0, err
	}
	return s.newNumber()
}

// createJournal creates a journal with these records and flushes it, but not its name. It is called with structure held.
func (s *Shelf) createJournal(number uint64, start journal.Start, records []record.Record) (*journal.Journal, error) {
	created, err := journal.Create(s.disk, s.folder, record.NewHeader(record.Journal, number, s.id), s.settings.Keys, start)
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

// dataDisk is the disk for the data files.
func (s *Shelf) dataDisk() disk.Disk { return guardedDisk{Disk: s.disk, check: s.checkFolder} }

// guardedDisk opens files only while the folder of the collection is in its place. A data file can be closed and opened many times while the
// collection is in use, and another program can have put a copy of the folder there meanwhile, with files of the same names.
type guardedDisk struct {
	disk.Disk
	check func() error
}

func (g guardedDisk) Open(path string) (disk.File, error) {
	file, err := g.Disk.Open(path)
	if checkErr := g.check(); checkErr != nil {
		if err == nil {
			_ = file.Close() // Nothing was written.
		}
		return nil, checkErr // A file that is missing in another folder says nothing about this collection.
	}
	return file, err
}

// removeFiles removes files of a kind, and does not flush that. Those that are gone already are no error.
func (s *Shelf) removeFiles(name func(number uint64) string, numbers []uint64) error {
	for _, number := range numbers {
		// Others can have put another collection in the place of this one, with files of the same names.
		if err := s.checkFolder(); err != nil {
			return err
		}
		if err := s.unlessGone(name(number), s.disk.Remove(filepath.Join(s.folder, name(number)))); err != nil {
			return fmt.Errorf("removing file: %w", err)
		}
	}
	return nil
}

// unlessGone returns the error of an attempt to remove or rename a file, or nil if there is no such file in the folder any more.
func (s *Shelf) unlessGone(name string, err error) error {
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if isThere, listErr := s.isInFolder(name); listErr != nil || isThere {
		return errors.Join(err, listErr)
	}
	return nil
}

// replace writes new data files that take the place of one, and returns them. It is called with structure and the gate of the file held.
// After an error, the file is still in use.
func (s *Shelf) replace(old *member, wanted []successor) (created []*member, err error) {
	// Others can have put another collection in the place of this one.
	if err := s.checkFolder(); err != nil {
		return nil, err
	}
	// If the new files are left over after a power failure, their writes must not look as if they had been lost.
	if err := s.Flush(); err != nil {
		return nil, err
	}
	for _, one := range wanted {
		added, err := s.createMember(one)
		if err != nil {
			return nil, errors.Join(err, s.removeMembers(created))
		}
		created = append(created, added)
	}
	// The journal must never name a file that can still get lost.
	if err := s.flushFolder(); err != nil {
		return nil, errors.Join(err, s.removeMembers(created))
	}
	replaced := old.file.Header().Number
	isRemovable, err := s.exchange(old, created)
	if isRemovable {
		return nil, errors.Join(err, s.removeMembers(created))
	}
	if err != nil {
		// The replacement can be on the drive, and then the next program needs the files.
		return nil, errors.Join(err, closeMembers(created))
	}
	if !slices.Contains(created[0].damaged, replaced) {
		s.replaced = append(s.replaced, replaced)
	}
	// Nobody waits for those who still read the file, because that can take as long as they want. The last one closes it.
	_ = old.file.Retire() // Everything that is needed was flushed, so an error means nothing.
	s.retired = append(s.retired, old.file)
	s.forgetClosed()
	s.settings.Budget.update(s, old.file)
	for _, one := range created {
		s.settings.Budget.update(s, one.file)
	}
	return created, nil
}

// forgetClosed forgets the replaced files that nobody reads any more. It is called with structure held.
func (s *Shelf) forgetClosed() { s.retired = slices.DeleteFunc(s.retired, (*datafile.File).IsClosed) }

// sortOut finds out what the data files are for that are in the folder but not in use. The records of the journal say which of them were
// replaced since it started, and nobody needs those that are left over.
func sortOut(found []uint64, inUse []journal.FileInfo, records []record.Record) (replaced, leftover []uint64, err error) {
	isNeeded, isReplaced := make(map[uint64]bool), make(map[uint64]bool)
	for _, info := range inUse {
		isNeeded[info.Number] = true
		for _, number := range info.Damaged {
			isNeeded[number] = true
		}
	}
	for _, r := range records {
		if r.Kind != record.Replaced {
			continue
		}
		replacement, err := journal.ReplacementOf(r)
		if err != nil {
			return nil, nil, err
		}
		isReplaced[replacement.Old] = true
	}
	for _, number := range found {
		switch {
		case isNeeded[number]:
		case isReplaced[number]:
			replaced = append(replaced, number)
		default:
			leftover = append(leftover, number)
		}
	}
	return replaced, leftover, nil
}

// exchange writes the replacement into the journal and lets the new files take the place of the old one. If it returns an error and the
// journal is as before, the new files can be removed.
//
// Nobody writes until the replacement is on the drive. Only the journal has it, so if it got lost, a later write in another data file must
// show that it was there.
func (s *Shelf) exchange(old *member, created []*member) (isRemovable bool, err error) {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	isRemovable = true
	err = s.exclusively(func() error {
		replacement := journal.Replacement{Old: old.file.Header().Number}
		for _, one := range created {
			// Nobody writes to this part meanwhile, so the files have all of its writes.
			one.last, one.read = s.next-1, s.next-1
			replacement.New = append(replacement.New, one.info())
		}
		if err := s.log(journal.ReplacementRecord(s.next, replacement)); err != nil {
			isRemovable = s.failure == nil
			return err
		}
		isRemovable = false
		if err := s.flushAll(); err != nil {
			return err
		}
		s.use(old, created)
		return nil
	})
	return isRemovable, err
}

func closeMembers(files []*member) error {
	var problems []error
	for _, one := range files {
		problems = append(problems, one.file.Close())
	}
	return errors.Join(problems...)
}

// use lets other data files take the place of one in memory. It is called with writing held.
func (s *Shelf) use(old *member, successors []*member) {
	files := make([]*member, 0, len(s.members.Load().sorted)+len(successors)-1)
	for _, one := range s.members.Load().sorted {
		if one != old {
			files = append(files, one)
		}
	}
	s.members.Store(newMembers(append(files, successors...)))
}
