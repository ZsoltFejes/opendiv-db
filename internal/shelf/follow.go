package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"syscall"
	"time"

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
	return s.guarded(func() error {
		_, err := s.startFollower(damaged)
		return err
	})
}

// noSpace says that there was no space for the file that takes the place of a damaged one.
type noSpace struct {
	err error
	// free is what was left at that time.
	free int64
	at   time.Time
}

// isUnchanged reports whether another attempt would fail too. There are limits that the free space does not show, for example for the
// number of files, so there is an attempt from time to time.
func (n *noSpace) isUnchanged(free int64) bool {
	return free <= n.free && time.Since(n.at) < time.Minute
}

// mustFollow lets another data file follow a damaged one, and returns it. It returns an error if the file is not damaged any more, because
// whoever found the damage could not do its work. It is called with structure and the gate of the file held.
func (s *Shelf) mustFollow(damaged *member, reason error) (created []*member, err error) {
	created, err = s.startFollower(damaged)
	if err == nil && len(created) == 0 {
		err = fmt.Errorf("the file was not readable for a moment: %v", reason)
	}
	return created, err
}

// startFollower creates the data file that follows a damaged one. It returns none if the file is not damaged any more. That happens if the
// folder was away for a moment. Other documents would be lost then without need. It is called with structure and the gate of the file held.
func (s *Shelf) startFollower(damaged *member) (created []*member, err error) {
	if err := s.stillFull(damaged); err != nil {
		return nil, err
	}
	if _, err := damaged.file.Verify(math.MaxUint64); !isFileDamage(err) {
		s.noteSpace(damaged, err)
		return nil, err
	} else if errors.Is(err, fs.ErrNotExist) {
		number := damaged.file.Header().Number
		if isThere, err := s.isInFolder(datafile.Name(number)); err != nil {
			return nil, err
		} else if isThere {
			return nil, awayError(number)
		}
	}
	created, err = s.replaceDamaged(damaged)
	s.noteSpace(damaged, err)
	return created, err
}

// stillFull returns an error if there was no space to do something about a damaged file, and there is no more now. While the drive is full,
// the same happens for each write, and would read the file and the journals each time. It is called with structure held.
func (s *Shelf) stillFull(damaged *member) error {
	if damaged.noSpace == nil {
		return nil
	}
	if free, err := s.disk.Free(s.folder); err != nil || !damaged.noSpace.isUnchanged(free) {
		return nil
	}
	return damaged.noSpace.err
}

// noteSpace notes the result of an attempt for stillFull. It is called with structure held.
func (s *Shelf) noteSpace(damaged *member, err error) {
	damaged.noSpace = nil
	if !errors.Is(err, syscall.ENOSPC) {
		return
	}
	if free, freeErr := s.disk.Free(s.folder); freeErr == nil {
		damaged.noSpace = &noSpace{err: err, free: free, at: time.Now()}
	}
}

// restore puts a new data file in the place of one in which the content of some documents is damaged, with what the journals have of them.
// It reports false if they have nothing. All other documents are copied. It is called with structure and the gate of the file held.
func (s *Shelf) restore(one *member, damaged []record.Record) (isRestored bool, err error) {
	saved, err := s.savedWrites(one)
	if err != nil {
		return false, err
	}
	isKnown := func(damaged record.Record) bool { _, found := saved.of(damaged); return found }
	if !slices.ContainsFunc(damaged, isKnown) {
		return false, nil
	}
	inJournals := func() (*savedWrites, error) { return saved, nil }
	_, err = s.replace(one, []successor{{part: one.part, damaged: one.damaged, fill: copyOf(one.file, one.part, inJournals)}})
	s.noteSpace(one, err)
	return err == nil, err
}

// awayError says that a data file was not found when it was opened, although it is in the folder. It is not about damage.
func awayError(number uint64) error {
	return fmt.Errorf("%s is in the folder, but it was not found when it was opened", datafile.Name(number))
}

func (s *Shelf) replaceDamaged(damaged *member) (created []*member, err error) {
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
	return newPast(s.own(append(journals, content)))
}
