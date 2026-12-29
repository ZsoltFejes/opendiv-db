package shelf

import (
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// LastWrite returns the number of the last write that counts.
func (s *Shelf) LastWrite() uint64 {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.next - 1
}

// LastChange returns the number of the last change of a document. Unlike LastWrite, it does not count what the shelf wrote for itself,
// like a list of the data files after a recovery.
func (s *Shelf) LastChange() (uint64, error) {
	content, err := journal.Read(s.disk, s.folder, s.journal.Number(), s.settings.Keys)
	if err != nil || content.Start == nil {
		return 0, err
	}
	last := content.Start.First - 1
	for _, r := range content.Records {
		if r.Kind == record.Document || r.Kind == record.Deletion {
			last = max(last, r.Number)
		}
	}
	return last, nil
}

// LastFlushed returns the number of the last write that is known to be on the drive.
func (s *Shelf) LastFlushed() uint64 {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.proven
}

// Follow returns a function that starts a file that follows the first data file of now. It can be called again.
func (s *Shelf) Follow() func() error {
	first := s.members.Load().sorted[0]
	return func() error { return s.follow(first) }
}

// DataFiles returns the numbers of all data files that the collection needs, with the damaged ones that others follow.
func (s *Shelf) DataFiles() []uint64 {
	var numbers []uint64
	for _, one := range s.members.Load().sorted {
		numbers = append(append(numbers, one.file.Header().Number), one.damaged...)
	}
	slices.Sort(numbers)
	return numbers
}

// ReplacedFiles returns the numbers of the data files that others took the place of, and that are still needed because a journal has their
// writes.
func (s *Shelf) ReplacedFiles() []uint64 {
	s.structure.Lock()
	defer s.structure.Unlock()
	return append(slices.Clone(s.obsolete), s.replaced...)
}

// Parts returns the part of each data file that is in use.
func (s *Shelf) Parts() map[uint64]part.Part {
	parts := map[uint64]part.Part{}
	for _, one := range s.members.Load().sorted {
		parts[one.file.Header().Number] = one.part
	}
	return parts
}

// DamagedFiles returns the numbers of the data files that others follow.
func (s *Shelf) DamagedFiles() []uint64 {
	var numbers []uint64
	for _, one := range s.members.Load().sorted {
		numbers = append(numbers, one.damaged...)
	}
	return numbers
}

// JournalLimit returns the size from which on a new journal starts in a collection of a size.
func (l Limits) JournalLimit(collection int64) int64 { return l.orDefaults().journalLimit(collection) }

// CurrentJournalLimit returns the size from which on a new journal starts after the current one.
func (s *Shelf) CurrentJournalLimit() int64 {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.journalLimit
}

// IsJournalFull reports whether the next change needs a new journal first.
func (s *Shelf) IsJournalFull() bool {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.isJournalFull()
}

// CloseWithJournal closes the collection without a new journal, so that the current one still has all changes. Close does that if there is
// no space for a new one.
func (s *Shelf) CloseWithJournal() error {
	s.writing.Lock()
	s.changes = 0
	s.writing.Unlock()
	return s.Close()
}

// JournalNumber returns the number of the current journal, or 0 if the collection is closed.
func (s *Shelf) JournalNumber() uint64 {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.journal == nil {
		return 0
	}
	return s.journal.Number()
}

// Memory returns how much the indexes in memory need.
func (s *Shelf) Memory() (size int64) {
	for _, one := range s.members.Load().sorted {
		size += one.file.Memory()
	}
	return size
}

// Files returns how many data files use memory or are open.
func (b *Budget) Files() int {
	most := 0
	for _, one := range []*share{b.memory, b.handles} {
		one.mutex.Lock()
		most = max(most, len(one.entries))
		one.mutex.Unlock()
	}
	return most
}

// Share is one of the limits of a Budget.
type Share = share

// NewShare returns a limit for something that weigh measures and giveUp frees.
func NewShare(limit int64, weigh func(*datafile.File) int64, giveUp func(*datafile.File) error) *Share {
	return &share{limit: limit, weigh: weigh, giveUp: giveUp}
}

// Update notes a use of a file without an owner.
func (s *share) Update(file *datafile.File) { s.update(nil, file) }

// OpenFilesFor returns the default for the open files of a Budget.
func OpenFilesFor(limit uint64, err error) int64 { return openFilesFor(limit, err) }

// Limits returns the limits for the memory and for the open files.
func (b *Budget) Limits() (memory, openFiles int64) { return b.memory.limit, b.handles.limit }

// JournalSize returns the length of the current journal.
func (s *Shelf) JournalSize() int64 {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.journal.Size()
}

// Kill gives up all files without writing anything, as if the program had ended.
func (s *Shelf) Kill() error { return s.release() }

// LastReached returns the last write that can be reached from the start of any of the journals.
func LastReached(journals ...journal.Content) (uint64, error) {
	known, err := newPast(journals)
	if err != nil {
		return 0, err
	}
	reached, _ := known.latest()
	return reached.last, nil
}

// SavedWrite returns the write that a damaged record had, if the journals have only one write, which is not known to be the last one.
func SavedWrite(saved, damaged record.Record) (record.Record, bool) {
	return (&savedWrites{all: map[uint64]record.Record{saved.Number: saved}}).of(damaged)
}
