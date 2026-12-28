package shelf

import (
	"errors"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// followerOf describes the data file that takes all writes of a damaged one from now on. The damaged file can have newer versions of
// all documents that fill does not write.
func followerOf(damaged *member, fill func(file *datafile.File) error) successor {
	return successor{
		part:    damaged.part,
		damaged: append(slices.Clone(damaged.damaged), damaged.file.Header().Number),
		fill:    fill,
	}
}

// followAttempt is what one call does about a damaged data file. It tries only once to let another one follow, so that it always ends.
type followAttempt struct {
	isDone bool
	// err is why there is none, or nil.
	err error
}

// follow reports whether the caller must look for the data file again, after an error of the file.
func (a *followAttempt) follow(s *Shelf, damaged *member, err error) bool {
	if a.isDone || !isFileDamage(err) {
		return false
	}
	a.isDone, a.err = true, s.follow(damaged)
	return a.err == nil
}

// explain turns an error of a data file into one of this package, with the reason why nothing could be done about it.
func (a *followAttempt) explain(s *Shelf, from *member, id string, err error) error {
	explained := s.explain(from, id, err)
	var damage *DamageError
	if a.err != nil && errors.As(explained, &damage) {
		damage.Reason = errors.Join(damage.Reason, a.err)
	}
	return explained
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
	_, err := s.startFollower(damaged)
	return err
}

// startFollower does the same with structure and the gate of the file held. It returns the new file.
func (s *Shelf) startFollower(damaged *member) (created []*member, err error) {
	last, size := s.committed()
	// The journals are read only when the new file exists, because that is the first thing that a full drive refuses.
	return s.replace(damaged, []successor{followerOf(damaged, func(file *datafile.File) error {
		known, err := s.readPast(size)
		if err != nil {
			return err
		}
		return file.Append(known.writesOf(damaged.part, last)...)
	})})
}

// committed returns the number of the last write and the size of the journal with it.
func (s *Shelf) committed() (last uint64, size int64) {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.next - 1, s.journal.Size()
}

// readPast reads all journals, but only the first bytes of the current one. Others go on writing behind them, and can take back what
// they wrote. It is called with structure held.
func (s *Shelf) readPast(size int64) (*past, error) {
	found, err := s.findFiles()
	if err != nil {
		return nil, err
	}
	current := s.journal.Number()
	older := slices.DeleteFunc(found.journals, func(number uint64) bool { return number == current })
	journals, err := s.readJournals(older)
	if err != nil {
		return nil, err
	}
	content, err := journal.ReadPart(s.disk, s.folder, current, size, s.settings.Keys)
	if err != nil && !errors.Is(err, record.ErrDamaged) {
		return nil, err
	}
	return newPast(append(journals, content))
}
