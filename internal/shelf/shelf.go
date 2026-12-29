// Package shelf has a collection of documents: data files, each with the documents of one range of hashes, and a journal with the
// latest writes. It makes sure that both agree, and that a confirmed write survives.
package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// LockName is the name of the file that is locked while somebody uses the folder.
const LockName = ".opendivdb-lock"

var (
	// ErrNotFound reports that there is no such document. Nothing else but a deletion makes a document disappear.
	ErrNotFound = errors.New("document not found")
	// ErrUnreadable reports a document that exists or may exist, but whose content is damaged.
	ErrUnreadable = errors.New("document is unreadable")
	// ErrUnavailable reports that nothing in the collection can be used, or that it cannot be changed any more.
	ErrUnavailable = errors.New("collection is unavailable")
	// ErrClosed reports that the collection was closed.
	ErrClosed = errors.New("collection is closed")
	// ErrMoved reports that something else is in the place of the folder now, or nothing.
	ErrMoved = errors.New("the folder is no longer in its place")
)

// Document is a document of the collection.
type Document struct {
	ID   string
	Time time.Time
	Data []byte
}

// Settings are the same for the whole life of a Shelf.
type Settings struct {
	Keys record.Keys
	// FlushWrites makes every change wait until it is on the drive.
	FlushWrites bool
	Limits      Limits
	// Budget can be the same for several collections. If it is nil, the collection has its own with the defaults.
	Budget *Budget
	// Changed is called after each change, in the order of the changes, and must not use the Shelf. It can be nil.
	Changed func(id string)
	// NeedsFlush is called for the first change since the last flush, and must not use the Shelf. It can be nil.
	NeedsFlush func()
	// NeedsWork is called when Maintain has something to do, while the caller holds no lock of the Shelf. It can be nil.
	NeedsWork func()
	// Stopped is closed when Maintain must leave the rest of its work, because somebody waits for it before Close. It can be nil.
	Stopped <-chan struct{}
}

// Shelf is an open collection. It is safe for concurrent use. It starts no goroutines.
//
// Its locks are always taken in this order: structure, member.gate, flushing, writing.
type Shelf struct {
	disk     disk.Disk
	folder   string
	settings Settings
	lock     disk.Lock
	// id is in each file of the collection. It never changes after Open.
	id record.CollectionID

	// structure is held while files are created, replaced or closed.
	structure sync.Mutex
	// flushing is held during a flush of the journal, so that everybody who waits for it shares the next one.
	flushing sync.Mutex
	// members has all data files. It is replaced as a whole with writing held.
	members atomic.Pointer[members]

	// writing is held while something is added to the journal. It guards everything below.
	writing sync.Mutex
	journal *journal.Journal
	// next is the number of the next write.
	next uint64
	// proven is the last write that is known to be on the drive.
	proven uint64
	// first is the number of the first write in the journal.
	first uint64
	// changes is the size of the changes of documents in the journal, and journalLimit that from which on a new one starts. AnnounceAt is
	// the size from which on Settings.NeedsWork is called.
	changes, journalLimit, announceAt int64
	// earlier is the number of the journal before this one as long as it exists, or 0. It changes only with structure held too.
	earlier uint64
	// isFlushNeeded is true if NeedsFlush was called since the last flush began.
	isFlushNeeded bool
	// isEnded is true if the last record of the journal says that everything was flushed. The next change takes its place.
	isEnded bool
	// isClosing is true as soon as Close was called.
	isClosing bool
	lastTime  time.Time
	// failure is the reason why nothing can be changed any more, or nil.
	failure error

	// highest is the highest number that a file ever had. It is guarded by structure, like everything below.
	highest uint64
	// replaced are the data files that others took the place of since the journal started. Apart from the journal, only they have the
	// versions and deletions that were not copied, so they must stay as long as the journal.
	replaced []uint64
	// obsolete are those that were replaced before the journal started. They are deleted after the earlier journal.
	obsolete []uint64
	// isListed is true if the journal has a list of the data files, so that nobody needs the earlier one.
	isListed bool
	// retired are replaced files that somebody can still be reading.
	retired []*datafile.File
}

// Open opens the collection in a folder, and creates both if necessary. It returns ErrUnavailable together with the reason if that is
// not possible.
func Open(d disk.Disk, folder string, settings Settings) (*Shelf, error) {
	settings.Limits = settings.Limits.orDefaults()
	if settings.Budget == nil {
		settings.Budget = NewBudget(0, 0)
	}
	s := &Shelf{disk: d, folder: folder, settings: settings}
	isFinished := false
	defer func() {
		if !isFinished { // After a panic, somebody can try again.
			_ = s.release()
		}
	}()
	if err := s.open(); err != nil {
		isFinished = true
		return nil, errors.Join(fmt.Errorf("%w: %w", ErrUnavailable, err), s.release())
	}
	for _, one := range s.members.Load().sorted {
		s.settings.Budget.update(s, one.file) // New files have an index.
	}
	isFinished = true
	return s, nil
}

func (s *Shelf) open() error {
	var err error
	s.lock, err = s.disk.Lock(s.lockPath())
	if errors.Is(err, fs.ErrNotExist) {
		// Another program can create the same collection now. The lock decides which of them gets it.
		if err := s.disk.CreateFolder(s.folder); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("creating folder: %w", err)
		}
		s.lock, err = s.disk.Lock(s.lockPath())
	}
	if err != nil {
		return fmt.Errorf("locking folder: %w", err)
	}
	found, err := s.findFiles()
	if err != nil {
		return err
	}
	if len(found.journals) == 0 && len(found.data) == 0 {
		// Files that another program created and removed must not come back after a power failure, because they have another ID.
		if err := s.flushFolder(); err != nil {
			return err
		}
		return s.create()
	}
	journals, err := s.readJournals(found.journals)
	if err != nil {
		return err
	}
	if isOpen, err := s.openEnded(found, journals); err != nil || isOpen {
		return err
	}
	return s.recover(found, journals)
}

// ID returns the ID that all files of the collection have, also after Close.
func (s *Shelf) ID() record.CollectionID { return s.id }

func (s *Shelf) lockPath() string { return filepath.Join(s.folder, LockName) }

// foundFiles has the numbers of the files in the folder.
type foundFiles struct{ journals, data []uint64 }

// numberOf returns the number at the beginning of a name. Files of others can have one too.
func numberOf(name string) (number uint64, isNumbered bool) {
	text, _, _ := strings.Cut(name, ".")
	number, err := strconv.ParseUint(text, 10, 64)
	return number, err == nil
}

func (s *Shelf) findFiles() (foundFiles, error) {
	entries, err := s.disk.Entries(s.folder)
	if err != nil {
		return foundFiles{}, fmt.Errorf("reading folder: %w", err)
	}
	var found foundFiles
	for _, entry := range entries {
		number, isNumbered := numberOf(entry.Name)
		if !isNumbered {
			continue
		}
		switch {
		case entry.Name == journal.Name(number):
			found.journals = append(found.journals, number)
		case entry.Name == datafile.Name(number):
			found.data = append(found.data, number)
		case isAside(entry.Name, number): // Its number is not used again either.
		default:
			continue // It belongs to somebody else.
		}
		s.highest = max(s.highest, number)
	}
	return found, nil
}

// isInFolder reports whether a file is in the folder. That a file cannot be found when it is opened proves less, because the folder can have
// been away just then, and that is an error here.
func (s *Shelf) isInFolder(name string) (bool, error) {
	entries, err := s.disk.Entries(s.folder)
	if err != nil {
		return false, fmt.Errorf("listing files: %w", err)
	}
	return slices.ContainsFunc(entries, func(entry disk.Entry) bool { return entry.Name == name }), nil
}

func (s *Shelf) newNumber() (uint64, error) {
	if s.highest == math.MaxUint64 {
		return 0, errors.New("there is no number left for another file")
	}
	s.highest++
	return s.highest, nil
}

// create makes the files of a new collection. Nothing can be confirmed before all of them and their names are on the drive.
func (s *Shelf) create() error {
	// If another program has begun to create the collection, there can be files with its ID again after a power failure.
	if s.id == (record.CollectionID{}) {
		s.id = record.NewCollectionID()
	}
	first, err := s.createMember(successor{part: part.Part{}, fill: func(*datafile.File) error { return nil }})
	if err != nil {
		return err
	}
	s.members.Store(newMembers([]*member{first}))
	s.countJournal(0)
	// The journal must never name a file that can still get lost.
	if err := s.flushFolder(); err != nil {
		return err
	}
	s.next = 1
	number, err := s.newNumber()
	if err != nil {
		return err
	}
	if s.journal, err = s.createJournal(number, journal.Start{First: s.next, Files: s.list()}, nil); err != nil {
		return err
	}
	return s.flushFolders()
}

func (s *Shelf) flushFolder() error {
	if err := s.disk.FlushFolder(s.folder); err != nil {
		return fmt.Errorf("flushing folder: %w", err)
	}
	return nil
}

// flushFolders makes sure that the names of all files are on the drive, and that of the folder too.
func (s *Shelf) flushFolders() error {
	if err := s.flushFolder(); err != nil {
		return err
	}
	if err := s.disk.FlushFolder(filepath.Dir(s.folder)); err != nil {
		return fmt.Errorf("flushing the folder above: %w", err)
	}
	return nil
}

// readJournals returns the content of the journals. Those that cannot be read have none.
func (s *Shelf) readJournals(numbers []uint64) ([]journal.Content, error) {
	contents := make([]journal.Content, 0, len(numbers))
	for _, number := range numbers {
		content, err := journal.Read(s.disk, s.folder, number, s.settings.Keys)
		if err != nil && !errors.Is(err, record.ErrDamaged) {
			return nil, err
		}
		contents = append(contents, content)
	}
	return contents, nil
}

// openEnded opens a collection that was closed. It changes nothing, and reads only the headers of the data files. It reports false if the
// files are not as Close left them, or if there are others that nobody needs.
func (s *Shelf) openEnded(found foundFiles, journals []journal.Content) (isOpen bool, err error) {
	// Close writes a list, and then that everything was flushed.
	if len(journals) != 1 || !journals[0].Closed {
		return false, nil
	}
	s.id = journals[0].Header.Collection // If the data files belong to another collection, they are not as this journal says.
	records := journals[0].Records
	if len(records) < 2 || records[len(records)-2].Kind != record.List {
		return false, nil
	}
	files, err := journal.Files(records[len(records)-2])
	if err != nil {
		return false, err
	}
	replaced, leftover, err := sortOut(found.data, files, records)
	if err != nil || len(leftover) > 0 {
		return false, err
	}
	if s.hasForeign(found.data) { // It can also be in the place of a file that nobody needs, and must not be deleted as that.
		return false, nil
	}
	opened := make([]*member, 0, len(files))
	for _, info := range files {
		one, err := s.openMember(info)
		if err != nil {
			return false, err
		}
		if isComplete, err := one.isComplete(); err != nil || !isComplete {
			return false, err
		}
		opened = append(opened, one)
	}
	if s.journal, err = journal.Open(s.disk, s.folder, journals[0], s.settings.Keys); err != nil {
		return false, err
	}
	known := newMembers(opened)
	changes, err := known.changesByFile(records)
	if err != nil {
		return false, err
	}
	for one := range changes {
		one.read = 0 // Close found no space for a new journal, and flushed the file without reading it.
	}
	s.members.Store(known)
	s.next, s.isEnded = records[len(records)-1].Number, true
	s.proven, s.replaced = s.next-1, replaced
	s.countJournal(changesIn(s.journal, records))
	return true, nil
}

// Close flushes everything, so that opening the collection again needs no recovery, and ends its use. It waits for calls that are
// running, and all later ones return ErrClosed. The files are closed even if it returns an error or ends with a panic.
func (s *Shelf) Close() (err error) {
	s.structure.Lock()
	defer s.structure.Unlock()
	if s.isClosed() {
		return nil
	}
	defer func() { err = errors.Join(err, s.release()) }()
	// The next program reads the whole journal, so a short one is left for it.
	hasChanges := func() bool { return !s.isEnded && (s.earlier != 0 || s.changes > 0) }
	err = s.renewJournal(hasChanges)
	if !errors.Is(err, ErrUnavailable) {
		err = errors.Join(err, s.end())
	}
	return err
}

// end writes that everything was flushed, as the last record of the journal. If the earlier journal is still there, the next program recovers
// the collection from both, because there is only one journal in a collection that was closed.
func (s *Shelf) end() error {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.writing.Lock()
	defer s.writing.Unlock()
	s.isClosing = true
	if s.failure != nil {
		return s.failure
	}
	if s.isEnded {
		return nil
	}
	if err := s.writeEnd(); err != nil {
		s.fail(err)
		return s.failure
	}
	s.proven, s.isEnded = s.next-1, true
	return nil
}

func (s *Shelf) writeEnd() error {
	if err := s.checkFolder(); err != nil {
		return err
	}
	// The last record must not reach the drive before anything that it vouches for.
	if err := s.journal.Flush(); err != nil {
		return err
	}
	s.proven = s.next - 1 // The next records say so, in case that everything before them gets damaged.
	for _, one := range s.members.Load().sorted {
		if err := one.file.Flush(); err != nil {
			return err
		}
		one.flushed, one.last = one.file.Extent(), s.next-1
	}
	if err := s.flushFolder(); err != nil {
		return err
	}
	if err := s.log(journal.ListRecord(s.next, s.list())); err != nil {
		return err
	}
	// The next program removes record.Closed before it writes, but it needs the list.
	if err := s.journal.Flush(); err != nil {
		return err
	}
	if err := s.log(record.Record{Kind: record.Closed}); err != nil {
		return err
	}
	return s.journal.Flush()
}

// release closes all files. What was not flushed before is with the operating system.
func (s *Shelf) release() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	s.isClosing = true
	var problems []error
	files := s.retired
	if open := s.members.Swap(&members{}); open != nil {
		for _, one := range open.sorted {
			files = append(files, one.file)
		}
	}
	for _, file := range files {
		problems = append(problems, file.Close())
		s.settings.Budget.forget(file)
	}
	if s.journal != nil {
		problems = append(problems, s.journal.Close())
	}
	// The lock is last, because the next program can use the files as soon as it is gone.
	if s.lock != nil {
		problems = append(problems, s.lock.Close())
	}
	return errors.Join(problems...)
}

func (s *Shelf) isClosed() bool { return len(s.members.Load().sorted) == 0 }
