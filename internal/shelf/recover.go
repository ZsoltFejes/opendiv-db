package shelf

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// damagedSuffix is added to the names of files that are in no list and cannot be read completely.
const damagedSuffix = ".damaged"

// recovery brings a collection that was not closed back to the state after its last write that can be found.
type recovery struct {
	shelf    *Shelf
	journals []uint64
	data     []uint64
	past     *past
	state    state

	// readFrom says from which position on each data file was read.
	readFrom map[uint64]int64
	// unreadable has the files of which not everything could be read.
	unreadable map[uint64]bool
	// hasRecords is true if any file has one.
	hasRecords bool
	// damaged has the data files of the state that are shorter than they were, or missing.
	damaged map[*member]bool
	// isDamaged is true if anything is missing that no crash can explain.
	isDamaged bool
}

// recover is called with the content of each journal in found. It can be interrupted at any time and starts again then, because the
// files have everything in at least one place at each moment.
func (s *Shelf) recover(found foundFiles, contents []journal.Content) error {
	unopened, isConfirmed, err := s.identify(found, contents)
	if err != nil {
		return err
	}
	known, err := newPast(contents)
	if err != nil {
		return err
	}
	for number, reason := range unopened {
		// Nobody knows to which collection the file belongs, so the journals that name it can be those of another one. If they are not, it
		// does not matter that a file is away in whose place there are others.
		isNeeded := !known.replaced[number] && !known.damaged[number]
		if known.isPartOf(number) && (isNeeded || !isConfirmed) {
			return reason
		}
	}
	r := &recovery{
		shelf: s, journals: found.journals, data: found.data, past: known,
		readFrom: make(map[uint64]int64), unreadable: make(map[uint64]bool), damaged: make(map[*member]bool),
	}
	isStarted, err := r.find()
	if err != nil {
		return err
	}
	if !isStarted {
		return r.startAgain()
	}
	s.highest = max(s.highest, known.highest())
	if err := r.openMembers(); err != nil {
		return err
	}
	if err := r.keepWrites(); err != nil {
		return err
	}
	if err := r.completeFiles(); err != nil {
		return err
	}
	if err := r.goOn(); err != nil {
		return err
	}
	return r.removeLeftovers()
}

// find finds the last state, and reads the data files as far as necessary. It changes nothing. It reports false if the collection was
// never created completely.
func (r *recovery) find() (isStarted bool, err error) {
	for _, isWhole := range []bool{false, true} {
		if isStarted, err = r.search(isWhole); err != nil {
			return false, err
		}
		if !isStarted {
			return false, r.checkNeverUsed()
		}
		isMissing := r.past.firstMissing(r.state) <= r.state.last
		if r.past.flushed <= r.state.last && (isWhole || !isMissing) {
			return true, nil
		}
		// A crash can only take away what was not on the drive.
		r.isDamaged = true
	}
	return false, fmt.Errorf("%w: write %d is missing, and write %d was on the drive", record.ErrDamaged, r.state.last+1, r.past.flushed)
}

// search goes on until it finds nothing new, because each write from a data file can lead to more of them, and to other data files.
func (r *recovery) search(isWhole bool) (isStarted bool, err error) {
	for {
		r.state, isStarted = r.past.latest()
		hasNew, err := r.readDataFiles(isWhole)
		if err != nil || !hasNew {
			return isStarted, err
		}
	}
}

// readDataFiles reads data files behind the part that is known to be flushed, or as a whole. Those that are in no list are always read
// as a whole, because they can show that something is missing. A file that others took the place of is only read as a whole. The
// writes that it got since the first journal began were on the drive in a journal too, so if one is missing there, it was damaged, and then
// only this file can still have it. It reports whether there was anything to read.
func (r *recovery) readDataFiles(isWhole bool) (hasNew bool, err error) {
	flushed := make(map[uint64]int64)
	for _, info := range r.state.files {
		flushed[info.Number] = info.Length
	}
	for _, number := range r.data {
		if r.past.damaged[number] || r.past.replaced[number] && !isWhole {
			continue
		}
		position, isListed := flushed[number]
		// Of the other writes, the journals have everything that can be missing.
		neededFrom := uint64(0)
		if !isListed || isWhole {
			position, neededFrom = record.HeaderSize, r.past.firstMissing(r.state)
		}
		if from, isRead := r.readFrom[number]; isRead && from <= position {
			continue
		}
		if err := r.readDataFile(number, position, neededFrom); err != nil {
			return false, err
		}
		r.readFrom[number], hasNew = position, true
	}
	return hasNew, nil
}

// readDataFile reads a data file from position on. It keeps only the writes from number neededFrom on that are not known, because all
// data files together can be larger than the memory.
func (r *recovery) readDataFile(number uint64, position int64, neededFrom uint64) error {
	file, err := r.openDataFile(number)
	if err := r.unlessDamaged(number, err); err != nil {
		return err
	}
	if err != nil {
		r.unreadable[number] = true
		return nil
	}
	records, isComplete, err := file.Search(position)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err := r.unlessDamaged(number, err); err != nil {
		return err
	}
	if !isComplete {
		r.unreadable[number] = true
	}
	for _, one := range records {
		r.hasRecords = true
		if !r.past.isPartOf(number) {
			// It is not known which writes the file should have, but each of them was on the drive before the file was created.
			r.past.flushed = max(r.past.flushed, one.Number)
			continue
		}
		if one.Kind == record.Unreadable {
			// It has the number of the write that it stands for, but not its content.
			r.past.see(one)
			continue
		}
		isKnown, err := r.past.knows(one)
		if err != nil {
			return err
		}
		if !isKnown && one.Number >= neededFrom {
			r.past.writes[one.Number] = one
		}
	}
	return nil
}

// unlessDamaged returns an error of a data file, or nil if it says that the file is damaged. A file that was in the folder when recovery
// began and is not found now can be there again in a moment, so that is no damage. If no journal describes the file, nobody needs it. It is
// set aside then, because it can be a link that leads to nothing, and that must not stop the collection.
func (r *recovery) unlessDamaged(number uint64, err error) error {
	if errors.Is(err, fs.ErrNotExist) && slices.Contains(r.data, number) && r.past.isPartOf(number) {
		return awayError(number)
	}
	if errors.Is(err, record.ErrDamaged) {
		return nil
	}
	return err
}

// openDataFile opens a data file only for reading. Its header is needed if no journal has its salt.
func (r *recovery) openDataFile(number uint64) (*datafile.File, error) {
	s := r.shelf
	header := record.Header{Kind: record.DataFile, Number: number, Collection: s.id}
	if salt, isDescribed := r.past.files[number]; isDescribed {
		copy(header.Salt[:], salt)
	} else {
		var err error
		if header, err = datafile.ReadHeader(s.disk, s.folder, number, s.settings.Keys); err != nil {
			return nil, err
		}
		if header.Collection != s.id {
			return nil, fmt.Errorf("%s belongs to another collection", datafile.Name(number))
		}
	}
	return datafile.Open(s.dataDisk(), s.folder, header, datafile.Extent{}, false, s.settings.Keys)
}

// checkNeverUsed returns an error if there can be a document although there is no list of the data files.
func (r *recovery) checkNeverUsed() error {
	hasContent := r.hasRecords || len(r.past.writes) > 0 || len(r.past.starts) > 0
	for _, number := range r.data {
		size, err := r.sizeOf(datafile.Name(number))
		if err != nil {
			return err
		}
		hasContent = hasContent || r.unreadable[number] && size > record.HeaderSize
	}
	// The journal of a new collection has the list of one data file, whose number is not higher than that of any file.
	first := journal.Start{First: 1, Files: []journal.FileInfo{{
		Number: r.shelf.highest, Salt: make([]byte, len(record.Header{}.Salt)), Length: record.HeaderSize,
	}}}
	empty, err := journal.EmptySize(first, r.shelf.settings.Keys)
	if err != nil {
		return err
	}
	// The journal that is created together with the collection comes directly after its data file. It is only removed when a later journal is
	// complete and on the drive, so if it is there, nothing that is missing in the others was ever used.
	hasContent = hasContent || len(r.journals) > 0 && !slices.ContainsFunc(r.journals, r.isBehindDataFile)
	for _, number := range r.journals {
		size, err := r.sizeOf(journal.Name(number))
		if err != nil {
			return err
		}
		hasContent = hasContent || size > empty
	}
	if hasContent {
		return fmt.Errorf("%w: no journal has a list of the data files", record.ErrDamaged)
	}
	return nil
}

func (r *recovery) isBehindDataFile(number uint64) bool { return slices.Contains(r.data, number-1) }

func (r *recovery) sizeOf(name string) (int64, error) {
	file, err := r.shelf.disk.Open(filepath.Join(r.shelf.folder, name))
	if err != nil {
		return 0, fmt.Errorf("opening leftover file: %w", err)
	}
	size, err := file.Size()
	return size, errors.Join(err, file.Close())
}

// isWithoutRecords reports whether a data file has no complete header. A program that ends while it creates one leaves that.
func (r *recovery) isWithoutRecords(number uint64) (bool, error) {
	size, err := r.sizeOf(datafile.Name(number))
	if errors.Is(err, syscall.EIO) || errors.Is(err, fs.ErrNotExist) {
		return false, nil // The content cannot be read, so nobody knows it.
	}
	return size < record.HeaderSize, err
}

// startAgain removes what is left over from creating the collection, and creates it.
func (r *recovery) startAgain() error {
	// If this is interrupted, checkNeverUsed must still find a journal directly behind its data file, or none at all.
	others := slices.DeleteFunc(slices.Clone(r.journals), r.isBehindDataFile)
	if err := r.shelf.removeFiles(journal.Name, others); err != nil {
		return err
	}
	if err := r.shelf.flushFolder(); err != nil {
		return err
	}
	first := slices.DeleteFunc(slices.Clone(r.journals), func(number uint64) bool { return slices.Contains(others, number) })
	if err := r.shelf.removeFiles(journal.Name, first); err != nil {
		return err
	}
	// After a power failure, a removed journal can be back, also one that the last program removed. The files that it names must be there
	// then, because it would look as if they had been lost.
	if err := r.shelf.flushFolder(); err != nil {
		return err
	}
	if err := r.shelf.removeFiles(datafile.Name, r.data); err != nil {
		return err
	}
	return r.shelf.create()
}

// openMembers opens the data files of the state, and finds out which of them are not as long as they were on the drive, or need a write
// that is missing.
func (r *recovery) openMembers() error {
	s := r.shelf
	files := make([]*member, 0, len(r.state.files))
	for _, info := range r.state.files {
		one, err := s.openMember(info)
		if err != nil {
			return err
		}
		files = append(files, one)
	}
	s.members.Store(newMembers(files)) // From here on, release closes them.
	for _, one := range files {
		number := one.file.Header().Number
		_, err := one.size() // Opening a file that is too short is an error.
		if err := r.unlessDamaged(number, err); err != nil {
			return err
		}
		r.damaged[one] = err != nil || !r.past.reaches(one.last, r.state) || r.past.damaged[number]
		if r.damaged[one] && !slices.Contains(r.state.start.Damaged, number) {
			// Until another file follows it, only the start of the new journal says so, even if the file can be read again.
			r.state.start.Damaged = append(slices.Clone(r.state.start.Damaged), number)
		}
		// A recovery that was interrupted can have found the damage first.
		r.isDamaged = r.isDamaged || r.damaged[one] || len(one.damaged) > 0
	}
	return nil
}

// keepWrites puts everything that the old journals have into a new one, and removes them. They must be gone before the first new write,
// because they can have records with numbers that are used again.
func (r *recovery) keepWrites() error {
	s := r.shelf
	records := r.past.between(r.state.start.First-1, r.state.last)
	r.state.start.Copied = 0
	for _, one := range records {
		if one.Kind != record.List { // Nothing is lost with a list if the writes before it are there.
			r.state.start.Copied = one.Number
		}
	}
	// The last program can have ended before it flushed the folder. After a power failure, there must not be only an incomplete new journal,
	// because that looks as if the collection had lost its documents.
	if err := s.flushFolders(); err != nil {
		return err
	}
	number, err := s.journalNumber()
	if err != nil {
		return err
	}
	created, err := s.createJournal(number, r.state.start, records)
	if err != nil {
		return err
	}
	s.journal = created
	if err := r.vouch(); err != nil {
		// The old journals are still there. If the drive is full, each attempt would need more space otherwise.
		s.journal = nil
		return errors.Join(err, created.Close(), s.removeFiles(journal.Name, []uint64{created.Number()}))
	}
	if err := s.removeFiles(journal.Name, r.journals); err != nil {
		return err
	}
	return s.flushFolder()
}

// vouch lets the new journal say what it has, because it is the only one from now on. It could not do that before it was flushed,
// because a power failure would look like damage then. The record has no number, because behind a gap, the old journals and the ends of
// the data files can still have writes with the next numbers.
func (r *recovery) vouch() error {
	if err := r.shelf.flushFolder(); err != nil {
		return err
	}
	return r.write(journal.RepeatedStart(r.state.start, r.state.last))
}

// write adds a record to the new journal and flushes it.
func (r *recovery) write(added record.Record) error {
	target := r.shelf.journal
	if err := target.Write(added); err != nil {
		return err
	}
	target.Commit()
	return target.Flush()
}

// completeFiles gives each data file the writes that it does not have. What is behind the flushed part is written again, because
// nobody knows whether it is on the drive. A file that is damaged stays as it is, and another one follows it.
func (r *recovery) completeFiles() error {
	s := r.shelf
	known := s.members.Load()
	writes, err := known.changesByFile(r.past.between(r.state.start.First-1, r.state.last))
	if err != nil {
		return err
	}
	for _, one := range known.sorted {
		if r.damaged[one] {
			follower, err := s.createMember(followerOf(one, func(file *datafile.File) error {
				return file.Append(writes[one]...)
			}))
			if err != nil {
				return err
			}
			s.use(one, []*member{follower})
			if err := one.file.Close(); err != nil {
				return fmt.Errorf("closing damaged file: %w", err)
			}
			one = follower
		} else if err := completeFile(one, writes[one]); err != nil {
			return cmp.Or(r.unlessDamaged(one.file.Header().Number, err), err)
		}
		// This flushes the file. It is opened again when it is needed.
		if _, err := one.file.CloseHandle(); err != nil {
			return err
		}
		one.flushed, one.last = one.file.Extent(), r.state.last
		if _, isUnread := writes[one]; !isUnread {
			one.read = one.last
		} else {
			one.read = 0 // The file is read before the next journal takes the place of the new one. Now, that would make opening slow.
		}
	}
	// The journal must never name a file that can still get lost.
	return s.flushFolder()
}

// completeFile adds those of the writes that are behind the flushed part. None of them can be missing, or the file would be damaged.
func completeFile(one *member, writes []record.Record) error {
	missing := slices.DeleteFunc(writes, func(found record.Record) bool { return found.Number <= one.last })
	if err := one.file.Append(missing...); err != nil {
		return err
	}
	// The file is cut only now, so that it has the last writes at each moment, like the journal.
	return one.file.Cut()
}

// goOn makes the journal usable for new writes. Everything is on the drive, and no file has a write that does not count, so the numbers
// can be used again.
func (r *recovery) goOn() error {
	s := r.shelf
	list := journal.ListRecord(r.state.last+1, s.list())
	list.Proven = r.state.last
	if err := r.write(list); err != nil {
		return err
	}
	s.next, s.proven = list.Number+1, list.Number
	s.countJournal(changesIn(s.journal, r.past.between(r.state.start.First-1, r.state.last)))
	return nil
}

// removeLeftovers removes the data files that nobody needs. If anything can be missing, they get another name instead.
func (r *recovery) removeLeftovers() error {
	s := r.shelf
	replaced, leftover, err := sortOut(r.data, s.list(), r.past.between(r.state.start.First-1, r.state.last))
	if err != nil {
		return err
	}
	s.replaced = replaced
	for _, number := range leftover {
		_, isRead := r.readFrom[number]
		isRemovable := isRead && !r.unreadable[number]
		if !isRemovable {
			if isRemovable, err = r.isWithoutRecords(number); err != nil {
				return err
			}
		}
		if isRemovable && !r.isDamaged {
			if err := s.removeFiles(datafile.Name, []uint64{number}); err != nil {
				return err
			}
			continue
		}
		path := filepath.Join(s.folder, datafile.Name(number))
		if err := s.disk.Rename(path, path+damagedSuffix); err != nil {
			return fmt.Errorf("setting a file aside: %w", err)
		}
	}
	return s.flushFolder()
}
