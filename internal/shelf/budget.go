package shelf

import (
	"cmp"
	"container/list"
	"errors"
	"io/fs"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// Budget limits what the data files of several collections use together: the memory of their indexes, and the open files. What was not
// used for the longest time is given up first, and loaded or opened again when it is needed. For a moment, there can be more, as much as
// those need who work at that time. A Budget is safe for concurrent use.
type Budget struct {
	memory, handles *share
}

// NewBudget returns a Budget for so many bytes of memory and so many open files. A value of 0 stands for the default, which is 64 MB, and
// a part of the files that the program can have open.
func NewBudget(memoryLimit int64, openFiles int) *Budget {
	mostFiles := int64(openFiles)
	if mostFiles == 0 {
		mostFiles = openFilesFor(disk.OpenFileLimit())
	}
	return &Budget{
		memory: &share{
			limit: cmp.Or(memoryLimit, 64<<20),
			weigh: countMemory,
			giveUp: func(file *datafile.File) error {
				file.Drop()
				return nil
			},
		},
		handles: &share{
			limit: mostFiles,
			weigh: countHandle,
			giveUp: func(file *datafile.File) error {
				_, err := file.CloseHandle()
				return err
			},
		},
	}
}

// openFilesFor returns how many files may be open in a program with a limit. A file is flushed before it is closed, so writes to more files
// than that are slow. The rest is for what else the program does. The error says that the limit is not known.
func openFilesFor(limit uint64, err error) int64 {
	if err != nil {
		return 256
	}
	return int64(min(max(limit/4, 64), 4096))
}

func countMemory(file *datafile.File) int64 {
	if file.IsClosed() {
		return 0
	}
	return file.Memory()
}

func countHandle(file *datafile.File) int64 {
	if file.IsOpen() {
		return 1
	}
	return 0
}

// update must be called after each use of a data file. It can write to other files, so the caller must not hold writing or flushing of any
// collection.
func (b *Budget) update(owner *Shelf, used *datafile.File) {
	b.memory.update(owner, used)
	b.handles.update(owner, used)
}

// forget must be called for each file that was closed for good.
func (b *Budget) forget(closed *datafile.File) {
	b.memory.forget(closed)
	b.handles.forget(closed)
}

// share is what the files use of one thing. It never waits for a file while it holds its lock. It does not wait for somebody who uses a file
// either, except for a flush of the file.
type share struct {
	limit int64
	// weigh returns how much a file uses just now, without waiting.
	weigh func(file *datafile.File) int64
	// giveUp lets a file use nothing, unless somebody needs it just now.
	giveUp func(file *datafile.File) error

	mutex   sync.Mutex
	used    int64
	updates uint64 // counts the calls of update
	entries map[*datafile.File]*list.Element
	order   list.List // of *holding, the one that was used last is the first
}

// holding is what one file uses.
type holding struct {
	owner *Shelf
	file  *datafile.File
	size  int64
	// usedAt is the number of the last update after a use of the file.
	usedAt uint64
}

func (s *share) update(owner *Shelf, used *datafile.File) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.updates++
	if known := s.count(owner, used); known != nil {
		known.Value.(*holding).usedAt = s.updates
		s.order.MoveToFront(known)
	}
	// Somebody needs these files, and calls update later. Whoever did that already is not counted.
	var busy map[*datafile.File]uint64
	// Others can go on using files as fast as this call gives them up. They give up something on their own then, so this one can end.
	for rounds := len(s.entries); s.used > s.limit && rounds > 0; rounds-- {
		oldest := s.oldest(used, busy)
		if oldest == nil {
			return
		}
		usedAt := oldest.usedAt
		s.used, oldest.size = s.used-oldest.size, 0 // so that nobody else chooses it too
		s.release(oldest)
		if s.count(oldest.owner, oldest.file) != nil {
			if busy == nil {
				busy = map[*datafile.File]uint64{}
			}
			busy[oldest.file] = usedAt
		}
	}
}

func (s *share) forget(closed *datafile.File) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.count(nil, closed)
}

// count notes how much a file uses now. It returns nil if that is nothing.
func (s *share) count(owner *Shelf, file *datafile.File) *list.Element {
	size := s.weigh(file)
	place := s.entries[file]
	if place == nil {
		if size == 0 {
			return nil
		}
		if s.entries == nil {
			s.entries = map[*datafile.File]*list.Element{}
		}
		place = s.order.PushFront(&holding{owner: owner, file: file})
		s.entries[file] = place
	}
	known := place.Value.(*holding)
	s.used, known.size = s.used+size-known.size, size
	if size == 0 {
		s.order.Remove(place)
		delete(s.entries, file)
		return nil
	}
	return place
}

// oldest returns the file that was not used for the longest time, without the one that was used just now and those that are busy, or nil.
func (s *share) oldest(used *datafile.File, busy map[*datafile.File]uint64) *holding {
	for place := s.order.Back(); place != nil; place = place.Prev() {
		candidate := place.Value.(*holding)
		usedAt, isBusy := busy[candidate.file]
		if candidate.size > 0 && candidate.file != used && (!isBusy || usedAt != candidate.usedAt) {
			return candidate
		}
	}
	return nil
}

// release lets a file give up what it uses. It is called with mutex held, and does not hold it meanwhile.
func (s *share) release(chosen *holding) {
	s.mutex.Unlock()
	defer s.mutex.Lock()
	// A file that was replaced or closed meanwhile gives up everything on its own.
	if err := s.giveUp(chosen.file); err != nil && !errors.Is(err, fs.ErrClosed) {
		_ = chosen.owner.refuse(err) // Whoever changes that collection next gets the error.
	}
}
