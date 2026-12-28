package shelf

import (
	"errors"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// followerOf describes the data file that takes all writes of a damaged one from now on. The damaged file can have newer versions of
// all documents that are not in the records.
func followerOf(damaged *member, records []record.Record) successor {
	return successor{
		part:    damaged.part,
		damaged: append(slices.Clone(damaged.damaged), damaged.file.Header().Number),
		fill:    func(file *datafile.File) error { return file.Append(records...) },
	}
}

// isFileDamage reports whether an error says that nothing can be found in a data file, and not only that one document is damaged.
func isFileDamage(err error) bool {
	return errors.Is(err, record.ErrDamaged) && !errors.Is(err, record.ErrBodyDamaged) && !errors.Is(err, ErrUnavailable)
}

// follow starts a data file that takes the place of a damaged one, with all of its writes that the journals have. The caller must not
// hold any lock, and looks for the data file again if there is no error.
func (s *Shelf) follow(damaged *member) error {
	s.structure.Lock()
	defer s.structure.Unlock()
	damaged.gate.Lock()
	defer damaged.gate.Unlock()
	if !s.isCurrent(damaged) {
		return nil // Somebody else found the damage first, or the collection was closed.
	}
	last, err := s.lastWrite()
	if err != nil {
		return err
	}
	found, err := s.findFiles()
	if err != nil {
		return err
	}
	// Others go on writing. What they write belongs to other parts and comes after the last write.
	journals, err := s.readJournals(found.journals)
	if err != nil {
		return err
	}
	known, err := newPast(journals)
	if err != nil {
		return err
	}
	return s.replace(damaged, []successor{followerOf(damaged, known.lastOfEach(damaged.part, last))})
}
