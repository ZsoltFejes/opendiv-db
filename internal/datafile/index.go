package datafile

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// State is what a file knows about a document.
type State int

const (
	// Missing means that there is no such document.
	Missing State = iota
	// Exists means that the file has the document.
	Exists
	// Unreadable means that there is a document, but its data was damaged before the file was written.
	Unreadable
	// Unknown means that the damaged file that this one follows may have the document.
	Unknown
)

// entryOverhead is about how much memory an entry of the index needs besides the ID.
const entryOverhead = 56

// index has the place of the last record of each document.
type index struct {
	entries      map[string]entry
	currentBytes int64
	memory       int64
}

type entry struct {
	position int64
	length   uint32
	kind     record.Kind
}

func newIndex() *index {
	return &index{entries: make(map[string]entry)}
}

// add records what is in the file last. Deletions are needed only in a file that follows a damaged one.
func (i *index) add(stored record.Stored, keepDeletions bool) {
	if old, found := i.entries[stored.ID]; found {
		i.count(old, stored.ID, -1)
		delete(i.entries, stored.ID)
	}
	if stored.Kind == record.Deletion && !keepDeletions {
		return
	}
	added := entry{position: stored.Position, length: uint32(stored.Length), kind: stored.Kind}
	i.entries[stored.ID] = added
	i.count(added, stored.ID, 1)
}

func (i *index) count(changed entry, id string, sign int) {
	i.currentBytes += int64(sign) * int64(changed.length)
	i.memory += int64(sign) * int64(len(id)+entryOverhead)
}

// Usage says what a file has.
type Usage struct {
	// Entries counts the documents, and in a file that follows a damaged one the deletions too.
	Entries int
	// CurrentBytes and OldBytes are the sizes of the records that count and of all others.
	CurrentBytes, OldBytes int64
	// Memory is about how much the index needs.
	Memory int64
}

// Usage returns what the file has if its index is loaded.
func (f *File) Usage() (usage Usage, loaded bool) {
	f.content.RLock()
	defer f.content.RUnlock()
	if f.index == nil {
		return Usage{}, false
	}
	return f.usage(f.index), true
}

// Measure returns what the file has, and loads its index if necessary.
func (f *File) Measure() (usage Usage, err error) {
	err = f.withIndex(func(index *index) { usage = f.usage(index) })
	return usage, err
}

// usage is called with content held.
func (f *File) usage(index *index) Usage {
	return Usage{
		Entries:      len(index.entries),
		CurrentBytes: index.currentBytes,
		OldBytes:     f.extent.Length - record.HeaderSize - index.currentBytes,
		Memory:       index.memory,
	}
}

// Drop frees the memory of the index, unless somebody uses it just now. It is loaded again when it is needed.
func (f *File) Drop() {
	if !f.content.TryLock() {
		return
	}
	defer f.content.Unlock()
	f.setIndex(nil)
}

// Load reads the index if it is not in memory. It returns record.ErrDamaged if something in the file is not what was written,
// except for the data of documents, which it does not look at.
func (f *File) Load() error {
	f.content.Lock()
	defer f.content.Unlock()
	if f.index != nil {
		return nil
	}
	loaded := newIndex()
	if err := f.use(func(file disk.File) error {
		return f.readHeads(file, f.extent, func(stored record.Stored) { loaded.add(stored, f.follows) })
	}); err != nil {
		return err
	}
	f.setIndex(loaded)
	return nil
}

// Verify reads the file as Load does, also if the index is in memory, and returns the same errors. It keeps nothing. Writing goes on
// meanwhile. The file is opened once more for that, because the open one can have been deleted, and nobody would find it later.
func (f *File) Verify() error {
	extent := f.Extent()
	file, err := f.disk.Open(f.path)
	if err != nil {
		return describe(f.path, err)
	}
	if err = f.examine(file); err == nil {
		err = f.readHeads(file, extent, func(record.Stored) {})
	}
	return errors.Join(err, file.Close())
}

// readHeads calls visit with all records up to an extent, without their bodies.
func (f *File) readHeads(file disk.File, extent Extent, visit func(stored record.Stored)) error {
	records := 0
	content := &window{file: file, end: extent.Length}
	for position := int64(record.HeaderSize); position < extent.Length; records++ {
		stored, err := f.readHead(content, position)
		if err != nil {
			return err
		}
		visit(stored)
		position += stored.Length
	}
	if records != extent.Records {
		return fmt.Errorf("%w: %s has %d records and not %d", record.ErrDamaged, f.path, records, extent.Records)
	}
	return nil
}

func (f *File) readHead(content *window, position int64) (record.Stored, error) {
	start, err := content.at(position, record.FrameSize)
	if err != nil {
		return record.Stored{}, describe(f.path, err)
	}
	if size, valid := record.HeadSize(start); valid && size > int64(len(start)) && position+size <= content.end {
		if start, err = content.at(position, size); err != nil {
			return record.Stored{}, describe(f.path, err)
		}
	}
	stored, err := f.codec.DecodeHead(start, position, content.end-position)
	if err != nil {
		return record.Stored{}, fmt.Errorf("reading %s: %w", f.path, err)
	}
	return stored, nil
}

// window reads a file in large parts, and leaves out large bodies that nobody asks for.
type window struct {
	file    disk.File
	end     int64
	content []byte
	start   int64
}

// at returns the file from position on, with at least needed bytes unless the file ends before.
func (w *window) at(position, needed int64) ([]byte, error) {
	needed = min(needed, w.end-position)
	if position < w.start || position+needed > w.start+int64(len(w.content)) {
		size := min(max(needed, bufferSize), w.end-position)
		if int64(cap(w.content)) < size {
			w.content = make([]byte, size)
		}
		w.content, w.start = w.content[:size], position
		if count, err := w.file.ReadAt(w.content, position); int64(count) < size {
			w.content = nil
			return nil, err
		}
	}
	return w.content[position-w.start:], nil
}

// withIndex loads the index if necessary and calls use while content is held for reading.
func (f *File) withIndex(use func(index *index)) error {
	for {
		f.content.RLock()
		if f.index != nil {
			defer f.content.RUnlock()
			use(f.index)
			return nil
		}
		f.content.RUnlock()
		if err := f.Load(); err != nil {
			return err
		}
	}
}

// State returns what the file knows about a document.
func (f *File) State(id string) (state State, err error) {
	err = f.withIndex(func(index *index) { _, state = f.find(index, id) })
	return state, err
}

func (f *File) find(index *index, id string) (entry, State) {
	found, exists := index.entries[id]
	switch {
	case !exists && f.follows:
		return entry{}, Unknown
	case !exists || found.kind == record.Deletion:
		return entry{}, Missing
	case found.kind == record.Unreadable:
		return entry{}, Unreadable
	}
	return found, Exists
}

// Read returns a document if its state is Exists. It returns record.ErrBodyDamaged if only this document is damaged, and other
// errors if nothing can be said about it.
func (f *File) Read(id string) (record.Stored, State, error) {
	var place entry
	var state State
	if err := f.withIndex(func(index *index) { place, state = f.find(index, id) }); err != nil || state != Exists {
		return record.Stored{}, state, err
	}
	content := make([]byte, place.length)
	var readErr error
	if err := f.use(func(file disk.File) error {
		if count, err := file.ReadAt(content, place.position); count < len(content) {
			readErr = describe(f.path, err)
		}
		return nil
	}); err != nil {
		return record.Stored{}, state, err // Nothing in the file can be used.
	}
	if readErr != nil && !errors.Is(readErr, record.ErrDamaged) {
		return record.Stored{}, state, readErr
	}
	stored, err := f.decode(content, id, place)
	return stored, state, err
}

// decode reads one record of the index. Whatever is wrong with it is a problem of this document alone, because the index has the
// places of all others.
func (f *File) decode(content []byte, id string, place entry) (record.Stored, error) {
	stored, err := f.codec.Decode(content, place.position)
	if errors.Is(err, record.ErrDamaged) || err == nil && stored.ID != id {
		err = fmt.Errorf("%w: %w", record.ErrBodyDamaged, err)
	}
	if err != nil {
		stored.ID, stored.Kind = id, place.kind
		return stored, fmt.Errorf("reading %s: %w", f.path, err)
	}
	return stored, nil
}

// IDs returns the IDs of all documents in no particular order, also of those that are unreadable.
func (f *File) IDs() (ids []string, err error) {
	err = f.withIndex(func(index *index) {
		ids = make([]string, 0, len(index.entries))
		for id, entry := range index.entries {
			if entry.kind != record.Deletion {
				ids = append(ids, id)
			}
		}
	})
	return ids, err
}

type namedEntry struct {
	entry
	id string
}

// Each calls visit with the last record of each document in the order of the file, also with deletions if the file keeps them. A
// damaged document comes with record.ErrBodyDamaged and its ID. Each ends with the first error that visit returns. Writing goes on
// meanwhile, so visit sees the documents as they were at the beginning.
func (f *File) Each(visit func(stored record.Stored, err error) error) error {
	return f.EachOf(func(string) bool { return true }, visit)
}

// EachOf does the same for the documents whose IDs are wanted.
func (f *File) EachOf(isWanted func(id string) bool, visit func(stored record.Stored, err error) error) error {
	var entries []namedEntry
	if err := f.withIndex(func(index *index) {
		entries = make([]namedEntry, 0, len(index.entries))
		for id, entry := range maps.All(index.entries) {
			if isWanted(id) {
				entries = append(entries, namedEntry{entry, id})
			}
		}
	}); err != nil {
		return err
	}
	slices.SortFunc(entries, func(one, other namedEntry) int { return cmp.Compare(one.position, other.position) })
	return f.use(func(file disk.File) error {
		for len(entries) > 0 {
			count, start := together(entries), entries[0].position
			last := entries[count-1]
			content, _, err := disk.ReadAround(file, start, last.position+int64(last.length)-start)
			if err != nil {
				return fmt.Errorf("reading %s: %w", f.path, err)
			}
			for _, one := range entries[:count] {
				from := min(one.position-start, int64(len(content)))
				if err := visit(f.decode(content[from:min(from+int64(one.length), int64(len(content)))], one.id, one.entry)); err != nil {
					return err
				}
			}
			entries = entries[count:]
		}
		return nil
	})
}

// together returns how many entries are read at once. Old records between them are read too, unless they are many.
func together(entries []namedEntry) int {
	const largestGap = 64 << 10
	end := entries[0].position + int64(entries[0].length)
	for index, next := range entries[1:] {
		nextEnd := next.position + int64(next.length)
		if next.position-end > largestGap || nextEnd-entries[0].position > bufferSize {
			return index + 1
		}
		end = nextEnd
	}
	return len(entries)
}
