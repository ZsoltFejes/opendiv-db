package shelf

import (
	"cmp"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// copySize is about how much is copied to a new data file at once. A larger document is copied alone.
const copySize = 1 << 20

// Limits say when data files are split and cleaned, and when a new journal starts. A value of 0 stands for the default.
type Limits struct {
	// Documents and Bytes are the most that a data file has before it is split. Old content does not count.
	Documents int
	Bytes     int64
	// OldBytes is the least old content for which a data file is cleaned.
	OldBytes int64
	// Journal is the size of the changes in a journal from which on a new one starts. In a small collection, that can be earlier.
	Journal int64
}

func (l Limits) orDefaults() Limits {
	return Limits{
		Documents: cmp.Or(l.Documents, 5000),
		Bytes:     cmp.Or(l.Bytes, 4<<20),
		OldBytes:  cmp.Or(l.OldBytes, 4<<20),
		Journal:   cmp.Or(l.Journal, 64<<20),
	}
}

// hasGrown reports whether so much was added to the file since the last look that it can need work. It is called with the gate of the file
// held, and is fast enough for each write, because it does not need the index.
func (m *member) hasGrown(limits Limits) bool {
	extent := m.file.Extent()
	return extent.Records-m.lookedAt.Records > limits.Documents || extent.Length-m.lookedAt.Length > limits.Bytes
}

// divide returns the parts of the data files that must take the place of a file. There are none if it can stay.
func (l Limits) divide(divided part.Part, usage datafile.Usage) []part.Part {
	isLarge := usage.Entries > l.Documents || usage.CurrentBytes > l.Bytes
	switch {
	case isLarge && usage.Entries >= 2 && divided.Depth < part.MaxDepth:
		first, second := divided.Halves()
		return []part.Part{first, second}
	case usage.OldBytes >= l.OldBytes && usage.OldBytes > usage.CurrentBytes:
		return []part.Part{divided}
	}
	return nil
}

// Maintain does one round of work: it starts a new journal if the current one is long, looks at the data files that grew, and splits or
// cleans those that need it. It goes on with the other files after an error. Then it tries the same file again only when that grew once
// more, or when it is called for another reason. If one round was not enough, it calls Settings.NeedsWork.
//
// When Settings.Stopped is closed, it returns nil after the data file that it is working on. The files that it did not reach stay too large
// until somebody has opened the collection again and changes a document in one of them: that calls Settings.NeedsWork, and Maintain then looks
// at all files.
//
// After a panic, nobody knows what was done already, so the collection cannot be changed any more until it is opened again.
func (s *Shelf) Maintain() (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			refusal := s.refuse(fmt.Errorf("panic: %v", cause))
			err = fmt.Errorf("%w\nThe panic was: %v\n%s", refusal, cause, debug.Stack())
		}
	}()
	return s.maintainAll()
}

func (s *Shelf) maintainAll() error {
	if s.isStopped() {
		return nil
	}
	var problems []error
	if err := s.maintainJournal(); err != nil {
		problems = append(problems, err)
	}
	hasMore := false
	_, refusal := s.lastWrite()
	for _, one := range s.members.Load().sorted {
		if refusal != nil || s.isStopped() {
			break
		}
		isLarge, err := s.maintain(one)
		if err != nil {
			problems = append(problems, fmt.Errorf("maintaining data file %d: %w", one.file.Header().Number, err))
			_, refusal = s.lastWrite()
		}
		hasMore = hasMore || isLarge
	}
	if len(problems) == 0 && refusal != nil {
		return refusal
	}
	if hasMore {
		s.announceWork()
	}
	return errors.Join(problems...)
}

// isStopped reports whether Maintain must leave the rest. Close itself never does that: it goes on with a new journal where Maintain
// stopped, so stopping in the middle of that would save nothing.
func (s *Shelf) isStopped() bool {
	select {
	case <-s.settings.Stopped:
		return true
	default:
		return false
	}
}

func (s *Shelf) maintainJournal() error {
	s.structure.Lock()
	defer s.structure.Unlock()
	s.forgetClosed()
	return s.renewJournal(s.isJournalDue)
}

// announceWork is called without any lock.
func (s *Shelf) announceWork() {
	if s.settings.NeedsWork != nil {
		s.settings.NeedsWork()
	}
}

// maintain splits or cleans one data file if that is necessary. It reports whether one of the new files needs work too.
func (s *Shelf) maintain(one *member) (hasMore bool, err error) {
	s.structure.Lock()
	defer s.structure.Unlock()
	one.gate.Lock()
	defer one.gate.Unlock()
	if !s.isCurrent(one) || !one.isUnfinished && !one.hasGrown(s.settings.Limits) {
		return false, nil
	}
	one.lookedAt = one.file.Extent()
	defer s.settings.Budget.update(s, one.file)
	created, err := s.renew(one)
	one.isUnfinished = err != nil
	for _, added := range created {
		hasMore = hasMore || added.hasGrown(s.settings.Limits)
	}
	return hasMore, err
}

// renew puts new data files in the place of one that is too large, has too much old content, or is damaged. It returns the new files. It is
// called with structure and the gate of the file held.
func (s *Shelf) renew(one *member) (created []*member, err error) {
	usage, err := one.file.Measure()
	if isFileDamage(err) {
		return s.mustFollow(one, err)
	}
	if err != nil {
		return nil, err
	}
	var wanted []successor
	inJournals := sync.OnceValues(func() (*savedWrites, error) { return s.savedWrites(one) })
	for _, half := range s.settings.Limits.divide(one.part, usage) {
		wanted = append(wanted, successor{part: half, damaged: one.damaged, fill: copyOf(one.file, half, inJournals)})
	}
	if len(wanted) == 0 {
		return nil, nil
	}
	return s.takeOver(one, wanted)
}

// takeOver puts copies in the place of a data file that is not known to be damaged. If it turns out to be, another file follows it instead.
// It returns the new files. It is called with structure and the gate of the file held.
func (s *Shelf) takeOver(one *member, wanted []successor) (created []*member, err error) {
	// From now on, the file is there for what the journal can lose, so all of it must be on the drive. After a failed flush, nobody knows
	// that, and another one proves nothing.
	if err := one.file.Flush(); err != nil {
		return nil, s.refuse(err)
	}
	created, err = s.replace(one, wanted)
	if isFileDamage(err) { // The index was loaded before the file was damaged.
		return s.mustFollow(one, err)
	}
	return created, err
}

// savedWrites is what the journals have of the documents of a data file.
type savedWrites struct {
	// last has the last write of each document. A document is not there if a later write can be missing.
	last map[string]record.Record
	// all has every write by its number.
	all map[uint64]record.Record
}

// savedWrites is called with structure and the gate of the file held.
func (s *Shelf) savedWrites(of *member) (*savedWrites, error) {
	last, size := s.committed()
	known, err := s.readPast(size)
	if err != nil {
		return nil, err
	}
	saved := &savedWrites{last: make(map[string]record.Record), all: known.writes}
	for _, found := range known.writesOf(of.part, last) {
		saved.last[found.ID] = found
	}
	return saved, nil
}

// of returns the write that a damaged record had. If the record still has its number, that says which one it was, also if others are
// missing in the journals.
func (w *savedWrites) of(damaged record.Record) (found record.Record, isKnown bool) {
	if same, isKnown := w.all[damaged.Number]; isKnown && same.ID == damaged.ID && (damaged.Time.IsZero() || same.Time.Equal(damaged.Time)) {
		return same, true
	}
	found, isKnown = w.last[damaged.ID]
	return found, isKnown
}

// copyOf returns a function that copies the last record of each document of a part to another file. It takes those that are damaged from the
// journals, which inJournals reads.
func copyOf(source *datafile.File, wanted part.Part, inJournals func() (*savedWrites, error)) func(target *datafile.File) error {
	return func(target *datafile.File) error {
		var waiting []record.Record
		size := 0
		isWanted := func(id string) bool { return wanted.Covers(part.Hash(id)) }
		err := source.EachOf(isWanted, func(stored record.Stored, err error) error {
			if errors.Is(err, record.ErrBodyDamaged) {
				saved, err := inJournals()
				if err != nil {
					return err
				}
				if known, isKnown := saved.of(stored.Record); isKnown {
					stored.Record = known
				} else if stored.Kind == record.Document {
					// Without this record, the document would look as if it had been deleted.
					stored.Kind = record.Unreadable
				}
			} else if err != nil {
				return err
			}
			waiting = append(waiting, stored.Record)
			if size += len(stored.ID) + len(stored.Body); size < copySize {
				return nil
			}
			err = target.Append(waiting...)
			waiting, size = nil, 0
			return err
		})
		if err != nil {
			return err
		}
		return target.Append(waiting...)
	}
}
