package shelf

import (
	"errors"
	"fmt"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
)

// smallestJournal is the size of the changes up to which a journal is kept in a small collection.
const smallestJournal = 4 << 20

// journalLimit returns the size of the changes from which on a new journal starts, for a collection of a size. A longer journal makes the
// opening after a crash slower, and a shorter one makes the data files wait for the drive more often.
func (l Limits) journalLimit(collection int64) int64 {
	return min(l.Journal, max(smallestJournal, collection/4))
}

// countJournal begins to compare the size of the journal with the limit. Changes is the size of the changes in it. It is called with
// writing held.
func (s *Shelf) countJournal(changes int64) {
	var collection int64
	for _, one := range s.members.Load().sorted {
		collection += one.file.Extent().Length
	}
	s.journalLimit = s.settings.Limits.journalLimit(collection)
	s.changes, s.announceAt = changes, s.journalLimit
}

// isJournalDue reports whether there is something to do for Maintain. It is called with writing held.
func (s *Shelf) isJournalDue() bool {
	return !s.isEnded && (s.earlier != 0 || s.changes > s.journalLimit)
}

// isJournalFull reports whether nobody may write before there is a new journal. While there are two, the limit counts. Otherwise there is
// some room above it, so that whoever calls Maintain has time to do that. It is called with writing held.
func (s *Shelf) isJournalFull() bool {
	if s.earlier != 0 {
		return s.isJournalDue() && s.changes > s.journalLimit
	}
	return s.isJournalDue() && s.changes > s.journalLimit+s.journalLimit/4
}

// makeRoom starts a new journal if writers are faster than whoever calls Maintain, or waits for the one who does that already. So both
// journals together do not get longer than about twice the limit. It reports whether the journal is long enough for a new one. The caller
// must not hold any lock.
func (s *Shelf) makeRoom() (hasWork bool, err error) {
	s.writing.Lock()
	hasWork, isFull := !s.isEnded && s.changes > s.announceAt, s.isJournalFull()
	s.writing.Unlock()
	if !isFull {
		return hasWork, nil
	}
	s.structure.Lock()
	defer s.structure.Unlock()
	return false, s.renewJournal(s.isJournalFull)
}

// renewJournal puts a new journal in the place of the current one if that is still necessary, and deletes the current one with the data
// files that were replaced while it was in use. After an error, the next call goes on where this one stopped. It is called with structure
// held.
func (s *Shelf) renewJournal(isNecessary func() bool) error {
	s.writing.Lock()
	refusal, isWanted, hasEarlier := s.refusal(), isNecessary(), s.earlier != 0
	if isWanted {
		// If this fails, for example because the drive is full, not every change must announce that there is work.
		s.announceAt = s.changes + s.journalLimit/4
	}
	s.writing.Unlock()
	if refusal != nil {
		return refusal
	}
	if isWanted {
		if !hasEarlier {
			if err := s.startJournal(); err != nil {
				return fmt.Errorf("starting a journal: %w", err)
			}
		}
		if err := s.finishJournal(); err != nil {
			return fmt.Errorf("finishing a journal: %w", err)
		}
	}
	return s.removeObsolete()
}

// startJournal creates a journal and lets the next changes go there. Everything in the current one is on the drive then, so a change in the
// new one can never be confirmed while an earlier one is missing. It is called with structure held.
func (s *Shelf) startJournal() error {
	// Others can have put another collection in the place of this one.
	if err := s.checkFolder(); err != nil {
		return err
	}
	// Nobody can write below, so little must be left to flush there.
	if err := s.Flush(); err != nil {
		return err
	}
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.refusal(); err != nil {
		return err
	}
	if s.proven < s.next-1 {
		if err := s.flushAll(); err != nil {
			return err
		}
	}
	// The start has no list of the data files, because only the earlier journal has the changes that they can still lose.
	created, err := s.createJournal(s.journalNumber(), journal.Start{First: s.next}, nil)
	if err != nil {
		return err
	}
	if err := s.flushFolder(); err != nil {
		return errors.Join(err, created.Close(), s.removeFiles(journal.Name, []uint64{created.Number()}))
	}
	earlier := s.journal
	s.journal, s.first = created, s.next
	s.earlier, s.isListed = earlier.Number(), false
	s.obsolete, s.replaced = append(s.obsolete, s.replaced...), nil
	for _, one := range s.members.Load().sorted {
		if one.file.Extent() != one.flushed {
			continue
		}
		// The file had no changes since then.
		if one.read >= one.last {
			one.read = s.next - 1
		}
		one.last = s.next - 1
	}
	s.countJournal(0)
	return earlier.Close()
}

// finishJournal makes sure that the data files need nothing from the earlier journal, and deletes it. It is called with structure held.
func (s *Shelf) finishJournal() error {
	if !s.isListed {
		for one := s.nextUnsettled(); one != nil; one = s.nextUnsettled() {
			if err := s.settle(one); err != nil {
				return fmt.Errorf("data file %d: %w", one.file.Header().Number, err)
			}
		}
		if err := s.writeList(); err != nil {
			return err
		}
	}
	if err := s.removeFiles(journal.Name, []uint64{s.earlier}); err != nil {
		return err
	}
	// If the journal came back after a power failure, the files that it names would have to be there too.
	if err := s.flushFolder(); err != nil {
		return err
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	s.earlier, s.announceAt = 0, s.journalLimit
	return nil
}

// nextUnsettled returns a data file for which the earlier journal is needed, or nil. New files have all of its changes on the drive.
func (s *Shelf) nextUnsettled() *member {
	s.writing.Lock()
	defer s.writing.Unlock()
	for _, one := range s.members.Load().sorted {
		if one.read < s.first-1 {
			return one
		}
	}
	return nil
}

// settle flushes a data file and reads it. If the file is damaged, another one follows it as long as the earlier journal has its latest changes.
func (s *Shelf) settle(one *member) error {
	s.writing.Lock()
	// Others go on writing, so what is known now is less than what is on the drive later.
	flushed, last := one.file.Extent(), s.next-1
	s.writing.Unlock()
	defer s.settings.Budget.update(s, one.file)
	if !one.isDamaged {
		if err := one.file.Flush(); err != nil {
			return s.refuse(err)
		}
		err := one.file.Verify()
		if err != nil && !isFileDamage(err) {
			return err
		}
		one.isDamaged = err != nil // The file is not read again if there is no space for the new one.
	}
	if one.isDamaged {
		one.gate.Lock()
		defer one.gate.Unlock()
		_, err := s.startFollower(one)
		return err
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	one.flushed, one.last, one.read = flushed, last, last
	return nil
}

// writeList writes the list of the data files. Only the journal has it, so if it got lost, later changes must show that it was there.
func (s *Shelf) writeList() error {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.refusal(); err != nil {
		return err
	}
	if err := s.log(journal.ListRecord(s.next, s.list())); err != nil {
		return err
	}
	if err := s.flushAll(); err != nil {
		return err
	}
	s.isListed = true
	return nil
}

// removeObsolete deletes the data files that were replaced before the journal began. It is called with structure held.
func (s *Shelf) removeObsolete() error {
	for s.earlier == 0 && len(s.obsolete) > 0 {
		if err := s.removeFiles(datafile.Name, s.obsolete[:1]); err != nil {
			return err
		}
		s.obsolete = s.obsolete[1:]
	}
	return nil
}
