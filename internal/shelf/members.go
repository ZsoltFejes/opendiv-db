package shelf

import (
	"cmp"
	"errors"
	"slices"
	"sort"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// member is a data file of the collection.
type member struct {
	part part.Part
	file *datafile.File
	// damaged are the numbers of the files that this one follows, because they were damaged.
	damaged []uint64
	// gate is held by whoever changes documents of this file, and while it is replaced.
	gate sync.Mutex

	// flushed is how much of the file is known to be on the drive, with all writes of the part up to number last. Both are
	// guarded by Shelf.writing.
	flushed datafile.Extent
	last    uint64
	// read is the last write up to which no journal is needed for the file, because the file was read after it got them. That a write
	// succeeded proves nothing about the rest of the file, whose damage would make the write unreadable too. Read is never higher than
	// last. It is guarded by Shelf.writing.
	read uint64

	// lookedAt is how far the file went when Maintain looked at it last. isUnfinished is true if it could not do what was necessary
	// then. Both are guarded by gate.
	lookedAt     datafile.Extent
	isUnfinished bool

	// noSpace is why no other file took the place of this one although something in it is damaged, or nil. It is guarded by Shelf.structure.
	noSpace *noSpace
}

func (m *member) info() journal.FileInfo {
	header := m.file.Header()
	return journal.FileInfo{
		Number: header.Number, Part: m.part, Salt: header.Salt[:],
		Length: m.flushed.Length, Records: m.flushed.Records, Last: m.last, Damaged: m.damaged,
	}
}

// members has data files that together have every hash once. It never changes. If the collection is closed, there are none.
type members struct {
	sorted []*member // by hash
}

func newMembers(files []*member) *members {
	slices.SortFunc(files, func(one, other *member) int {
		first, _ := one.part.Range()
		second, _ := other.part.Range()
		return cmp.Compare(first, second)
	})
	return &members{sorted: files}
}

// find returns ErrClosed if there are no files.
func (m *members) find(hash uint64) (*member, error) {
	if len(m.sorted) == 0 {
		return nil, ErrClosed
	}
	following := sort.Search(len(m.sorted), func(index int) bool {
		first, _ := m.sorted[index].part.Range()
		return first > hash
	})
	return m.sorted[following-1], nil
}

// isCurrent reports whether the file is still in use. If not, others have its documents.
func (s *Shelf) isCurrent(one *member) bool {
	first, _ := one.part.Range()
	current, err := s.members.Load().find(first)
	return err == nil && current == one
}

// list returns what the journal has to know about the files. It is called with writing held.
func (s *Shelf) list() []journal.FileInfo {
	sorted := s.members.Load().sorted
	infos := make([]journal.FileInfo, 0, len(sorted))
	for _, one := range sorted {
		infos = append(infos, one.info())
	}
	return infos
}

// openMember returns the data file that the journal describes, without reading it.
func (s *Shelf) openMember(info journal.FileInfo) (*member, error) {
	header := record.Header{Kind: record.DataFile, Number: info.Number, Collection: s.id}
	copy(header.Salt[:], info.Salt)
	extent := datafile.Extent{Length: info.Length, Records: info.Records}
	file, err := datafile.Open(s.dataDisk(), s.folder, header, extent, len(info.Damaged) > 0, s.settings.Keys)
	if err != nil {
		return nil, err
	}
	return &member{part: info.Part, file: file, damaged: info.Damaged, flushed: extent, last: info.Last, read: info.Last}, nil
}

// changesByFile returns the changes of documents among the records, by their data files and in the same order. It looks at each record only
// once, because there can be many files and many records.
func (m *members) changesByFile(records []record.Record) (map[*member][]record.Record, error) {
	changes := make(map[*member][]record.Record, len(m.sorted))
	for _, found := range records {
		if !isIn(part.Part{}, found) {
			continue
		}
		target, err := m.find(part.Hash(found.ID))
		if err != nil {
			return nil, err
		}
		changes[target] = append(changes[target], found)
	}
	return changes, nil
}

// size returns the size of the file. The file is closed again until it is needed, because a collection can have more files than a program
// can have open.
func (m *member) size() (int64, error) {
	size, err := m.file.Size()
	_, closeErr := m.file.CloseHandle()
	return size, errors.Join(err, closeErr)
}

// isComplete reports whether the file is as long as the journal says.
func (m *member) isComplete() (bool, error) {
	size, err := m.size()
	if errors.Is(err, record.ErrDamaged) {
		return false, nil
	}
	return size == m.flushed.Length, err
}
