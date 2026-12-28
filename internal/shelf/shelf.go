// Package shelf has a collection of documents: data files, each with the documents of one range of hashes, and a journal with the
// latest writes. It makes sure that both agree, and that a confirmed write survives.
package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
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
	// Changed is called after each change, in the order of the changes, and must not use the Shelf. It can be nil.
	Changed func(id string)
	// NeedsFlush is called for the first change since the last flush, and must not use the Shelf. It can be nil.
	NeedsFlush func()
}

// Shelf is an open collection. It is safe for concurrent use. It starts no goroutines.
//
// Its locks are always taken in this order: structure, member.gate, flushing, writing.
type Shelf struct {
	disk     disk.Disk
	folder   string
	settings Settings
	lock     disk.Lock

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
	// isFlushNeeded is true if NeedsFlush was called since the last flush began.
	isFlushNeeded bool
	// isEnded is true if the last record of the journal says that everything was flushed.
	isEnded bool
	// isClosing is true as soon as Close was called.
	isClosing bool
	lastTime  time.Time
	// failure is the reason why nothing can be changed any more, or nil.
	failure error

	// highest is the highest number that a file ever had. It is guarded by structure.
	highest uint64
}

// Open opens the collection in a folder, and creates both if necessary. It returns ErrUnavailable together with the reason if that is
// not possible.
func Open(d disk.Disk, folder string, settings Settings) (*Shelf, error) {
	s := &Shelf{disk: d, folder: folder, settings: settings}
	if err := s.open(); err != nil {
		return nil, errors.Join(fmt.Errorf("%w: %w", ErrUnavailable, err), s.release())
	}
	return s, nil
}

func (s *Shelf) open() error {
	var err error
	s.lock, err = s.disk.Lock(s.lockPath())
	if errors.Is(err, fs.ErrNotExist) {
		if err := s.disk.CreateFolder(s.folder); err != nil {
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
		return s.create()
	}
	return s.openEnded(found)
}

func (s *Shelf) lockPath() string { return filepath.Join(s.folder, LockName) }

// foundFiles has the numbers of the files in the folder.
type foundFiles struct{ journals, data []uint64 }

func (s *Shelf) findFiles() (foundFiles, error) {
	entries, err := s.disk.Entries(s.folder)
	if err != nil {
		return foundFiles{}, fmt.Errorf("reading folder: %w", err)
	}
	var found foundFiles
	for _, entry := range entries {
		text, _, _ := strings.Cut(entry.Name, ".")
		number, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			continue
		}
		// The numbers of files that were set aside are not used again either.
		s.highest = max(s.highest, number)
		switch entry.Name {
		case journal.Name(number):
			found.journals = append(found.journals, number)
		case datafile.Name(number):
			found.data = append(found.data, number)
		}
	}
	return found, nil
}

func (s *Shelf) newNumber() uint64 {
	s.highest++
	return s.highest
}

// create makes the files of a new collection. Nothing can be confirmed before all of them and their names are on the drive.
func (s *Shelf) create() error {
	file, err := datafile.Create(s.disk, s.folder, s.newNumber(), s.settings.Keys)
	if err != nil {
		return err
	}
	first := &member{part: part.Part{}, file: file}
	s.members.Store(newMembers([]*member{first}))
	first.flushed = file.Extent()
	if err := file.Flush(); err != nil {
		return err
	}
	// The journal must never name a file that can still get lost.
	if err := s.disk.FlushFolder(s.folder); err != nil {
		return fmt.Errorf("flushing folder: %w", err)
	}
	s.next = 1
	start := journal.Start{First: s.next, Files: s.list()}
	if s.journal, err = journal.Create(s.disk, s.folder, s.newNumber(), s.settings.Keys, start); err != nil {
		return err
	}
	if err := s.journal.Flush(); err != nil {
		return err
	}
	return s.flushFolders()
}

// flushFolders makes sure that the names of all files are on the drive, and that of the folder too.
func (s *Shelf) flushFolders() error {
	if err := s.disk.FlushFolder(s.folder); err != nil {
		return fmt.Errorf("flushing folder: %w", err)
	}
	if err := s.disk.FlushFolder(filepath.Dir(s.folder)); err != nil {
		return fmt.Errorf("flushing the folder above: %w", err)
	}
	return nil
}

// errNotEnded reports that the files are not as Close left them.
var errNotEnded = errors.New("it was not closed")

// openEnded opens a collection that was closed. It changes nothing, and reads only the journal.
func (s *Shelf) openEnded(found foundFiles) error {
	if len(found.journals) != 1 {
		return errNotEnded
	}
	content, err := journal.Read(s.disk, s.folder, found.journals[0], s.settings.Keys)
	if err != nil {
		return err
	}
	// Close writes a list, and then that everything was flushed.
	if len(content.Records) < 2 || !content.Closed || content.Records[len(content.Records)-2].Kind != record.List {
		return errNotEnded
	}
	files, err := journal.Files(content.Records[len(content.Records)-2])
	if err != nil {
		return err
	}
	opened := make([]*member, 0, len(files))
	for _, info := range files {
		one, err := s.openMember(info)
		if err != nil {
			return err
		}
		opened = append(opened, one)
		if size, err := one.file.Size(); err != nil {
			return err
		} else if size != info.Length {
			return errNotEnded
		}
		if _, err := one.file.CloseHandle(); err != nil {
			return err
		}
	}
	if s.journal, err = journal.Open(s.disk, s.folder, content, s.settings.Keys); err != nil {
		return err
	}
	s.members.Store(newMembers(opened))
	s.proven = content.Records[len(content.Records)-1].Number
	s.next, s.isEnded = s.proven+1, true
	return nil
}

// Close flushes everything, so that opening the collection again needs no recovery, and ends its use. It waits for calls that are
// running, and all later ones return ErrClosed. The files are closed even if it returns an error.
func (s *Shelf) Close() error {
	s.structure.Lock()
	defer s.structure.Unlock()
	if s.isClosed() {
		return nil
	}
	return errors.Join(s.end(), s.release())
}

// end writes that everything was flushed, as the last record of the journal.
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
	for _, one := range s.members.Load().sorted {
		if err := one.file.Flush(); err != nil {
			return err
		}
		one.flushed, one.last = one.file.Extent(), s.next-1
	}
	if err := s.disk.FlushFolder(s.folder); err != nil {
		return fmt.Errorf("flushing folder: %w", err)
	}
	if err := s.log(journal.ListRecord(s.next, s.list())); err != nil {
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
	var problems []error
	if open := s.members.Swap(&members{}); open != nil {
		for _, one := range open.sorted {
			problems = append(problems, one.file.Close())
		}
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
