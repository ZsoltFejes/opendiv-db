// Package datafile has the files with the documents of one part of a collection. New versions of a document are appended, and the
// last one in the file counts.
package datafile

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Suffix is the end of the names of data files.
const Suffix = ".data"

// bufferSize is how much is read or written at once. A larger record is read or written alone.
const bufferSize = 1 << 20

// Name returns the name of the data file with a number.
func Name(number uint64) string {
	return fmt.Sprintf("%010d%s", number, Suffix)
}

// Extent is how far a file goes.
type Extent struct {
	Length  int64
	Records int
}

// File is a data file. Its methods can be used from several goroutines at once, except those that write: Write, Commit, Discard
// and Append must be called by one goroutine at a time.
type File struct {
	disk   disk.Disk
	path   string
	header record.Header
	codec  *record.Codec
	buffer []byte // for writing
	// isUnsettled says that something can be behind the extent, because a write was neither committed nor discarded.
	isUnsettled bool

	// content guards what is known about the file. Nobody holds it while the drive works, except to load the index.
	content sync.RWMutex
	extent  Extent
	follows bool
	index   *index // nil if it is not loaded

	// handle guards file and is held for reading while somebody uses it.
	handle sync.RWMutex
	file   disk.File // nil if it is not open
	closed bool
	// isRetired says that nobody may begin to use the file any more.
	isRetired atomic.Bool
	// written counts the changes of the file, and flushed is the count at the last flush that succeeded.
	written, flushed atomic.Uint64
}

// Create creates a data file without documents. Nothing of it is flushed. If the file follows a damaged one, it is not known what
// the documents are that it does not have.
func Create(d disk.Disk, folder string, number uint64, follows bool, keys record.Keys) (*File, error) {
	header := record.NewHeader(record.DataFile, number)
	encoded, err := header.Encode(keys)
	if err != nil {
		return nil, err
	}
	created, err := Open(d, folder, header, Extent{Length: record.HeaderSize}, follows, keys)
	if err != nil {
		return nil, err
	}
	created.index = newIndex()
	if created.file, err = d.Create(created.path); err != nil {
		return nil, fmt.Errorf("creating data file: %w", err)
	}
	created.written.Add(1)
	if _, err := created.file.WriteAt(encoded, 0); err != nil {
		return nil, errors.Join(fmt.Errorf("creating data file: %w", err), created.Close(), d.Remove(created.path))
	}
	return created, nil
}

// Open returns the data file with this header, of which extent is used. It does not look at the file. Follows is the same as for
// Create.
func Open(d disk.Disk, folder string, header record.Header, extent Extent, follows bool, keys record.Keys) (*File, error) {
	codec, err := record.NewCodec(header, keys)
	if err != nil {
		return nil, err
	}
	return &File{disk: d, path: filepath.Join(folder, Name(header.Number)), header: header, codec: codec, extent: extent, follows: follows}, nil
}

// ReadHeader reads the header of a data file that is in no list. It returns record.ErrDamaged if there is none, and
// record.ErrWrongKey or record.ErrNewerVersion if this program must not use the file.
func ReadHeader(d disk.Disk, folder string, number uint64, keys record.Keys) (record.Header, error) {
	path := filepath.Join(folder, Name(number))
	file, err := d.Open(path)
	if err != nil {
		return record.Header{}, describe(path, err)
	}
	content, _, err := disk.ReadAround(file, 0, record.HeaderSize)
	if err = errors.Join(err, file.Close()); err != nil {
		return record.Header{}, fmt.Errorf("reading %s: %w", path, err)
	}
	header, err := record.DecodeHeader(content, keys)
	if err == nil && (header.Kind != record.DataFile || header.Number != number) {
		err = fmt.Errorf("%w: it is another file", record.ErrDamaged)
	}
	if err != nil {
		return record.Header{}, fmt.Errorf("reading %s: %w", path, err)
	}
	return header, nil
}

// Header returns the header of the file.
func (f *File) Header() record.Header { return f.header }

// Extent returns how far the file goes, with everything that was committed.
func (f *File) Extent() Extent {
	f.content.RLock()
	defer f.content.RUnlock()
	return f.extent
}

// StopFollowing records that the file has everything that is known about its documents.
func (f *File) StopFollowing() {
	f.content.Lock()
	defer f.content.Unlock()
	f.follows, f.index = false, nil
}

// use calls do with the open file, which nobody closes meanwhile.
func (f *File) use(do func(file disk.File) error) error {
	for {
		f.handle.RLock()
		if f.isRetired.Load() {
			f.leave() // The file can have been opened at the moment when it was retired.
			return f.closedError()
		}
		if f.file != nil {
			defer f.leave()
			return do(f.file)
		}
		f.handle.RUnlock()
		if err := f.open(); err != nil {
			return err
		}
	}
}

// leave ends one use of the open file. The last one closes a file that is retired.
func (f *File) leave() {
	f.handle.RUnlock()
	if f.isRetired.Load() {
		_ = f.tryClose() // The user got what it needed.
	}
}

func (f *File) open() error {
	f.handle.Lock()
	defer f.handle.Unlock()
	if f.closed {
		return f.closedError()
	}
	if f.file != nil {
		return nil
	}
	opened, err := f.disk.Open(f.path)
	if err != nil && f.isRetired.Load() {
		return f.closedError() // It was deleted.
	}
	if err != nil {
		return describe(f.path, err)
	}
	f.file = opened
	return nil
}

func (f *File) closedError() error { return fmt.Errorf("using data file %s: %w", f.path, fs.ErrClosed) }

// describe adds record.ErrDamaged to errors which say that content is gone. Drives report bad sectors with EIO. Other errors, for
// example because the program has too many open files, say nothing about the content.
func describe(path string, err error) error {
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EIO) || errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: reading %s: %w", record.ErrDamaged, path, err)
	}
	return fmt.Errorf("reading %s: %w", path, err)
}

// Write writes a record behind the end of the file. It counts only after Commit, and Discard takes it back, which is also
// necessary after an error.
func (f *File) Write(r record.Record) (record.Stored, error) {
	encoded, err := f.codec.Append(f.buffer[:0], f.extent.Length, r)
	if err != nil {
		return record.Stored{}, err
	}
	f.keepBuffer(encoded)
	if err := f.writeAt(encoded, f.extent.Length); err != nil {
		return record.Stored{}, err
	}
	r.Body = nil
	return record.Stored{Record: r, Position: f.extent.Length, Length: int64(len(encoded))}, nil
}

// keepBuffer keeps a buffer for the next write unless it is unusually large.
func (f *File) keepBuffer(buffer []byte) {
	if cap(buffer) <= 2*bufferSize {
		f.buffer = buffer
	}
}

func (f *File) writeAt(encoded []byte, position int64) error {
	return f.use(func(file disk.File) error {
		f.written.Add(1)
		f.isUnsettled = true
		if _, err := file.WriteAt(encoded, position); err != nil {
			return fmt.Errorf("writing %s: %w", f.path, err)
		}
		return nil
	})
}

// Commit makes a written record a part of the file.
func (f *File) Commit(written record.Stored) {
	f.content.Lock()
	defer f.content.Unlock()
	f.add(written)
}

// add is called with content held.
func (f *File) add(written record.Stored) {
	f.isUnsettled = false
	f.extent.Length += written.Length
	f.extent.Records++
	if f.index != nil {
		f.index.add(written, f.follows)
	}
}

// Discard removes what was written since the last Commit, and waits until that is on the drive. Otherwise a power failure could
// bring it back, among what is written later.
func (f *File) Discard() error {
	if !f.isUnsettled {
		return nil
	}
	if err := f.Cut(); err != nil {
		return err
	}
	f.isUnsettled = false
	return f.Flush()
}

// Append writes and commits many records at once. After an error, the file can have some of them.
func (f *File) Append(records ...record.Record) error {
	var buffer []byte // It is large, and most files never need it again.
	for len(records) > 0 {
		encoded, position := buffer[:0], f.extent.Length
		var written []record.Stored
		for len(records) > 0 && len(encoded) < bufferSize {
			start := len(encoded)
			var err error
			if encoded, err = f.codec.Append(encoded, position+int64(start), records[0]); err != nil {
				return err
			}
			head := records[0]
			head.Body = nil
			written = append(written, record.Stored{Record: head, Position: position + int64(start), Length: int64(len(encoded) - start)})
			records = records[1:]
		}
		buffer = encoded
		if err := f.writeAt(encoded, position); err != nil {
			return err
		}
		f.content.Lock()
		for _, one := range written {
			f.add(one)
		}
		f.content.Unlock()
	}
	return nil
}

// Flush waits until everything that was written before is on the drive.
func (f *File) Flush() error {
	if f.written.Load() == f.flushed.Load() {
		return nil
	}
	return f.use(f.flush)
}

func (f *File) flush(file disk.File) error {
	written := f.written.Load()
	if err := file.Flush(); err != nil {
		return fmt.Errorf("flushing %s: %w", f.path, err)
	}
	f.flushed.Store(written)
	return nil
}

// CloseHandle closes the file until it is needed again, unless somebody uses it just now. It flushes the file first, because the
// system can forget a failed write of a closed file without telling anybody.
func (f *File) CloseHandle() (closed bool, err error) {
	if err := f.Flush(); err != nil {
		return false, err
	}
	if !f.handle.TryLock() {
		return false, nil
	}
	defer f.handle.Unlock()
	if f.file == nil || f.written.Load() != f.flushed.Load() {
		return false, nil
	}
	err = f.file.Close()
	f.file = nil
	return true, err
}

// IsOpen reports whether the file uses one of the open files of the program.
func (f *File) IsOpen() bool {
	f.handle.RLock()
	defer f.handle.RUnlock()
	return f.file != nil
}

// Close ends the use of the file without flushing it. It waits until nobody uses it.
func (f *File) Close() error {
	f.handle.Lock()
	defer f.handle.Unlock()
	return f.close()
}

// Retire does the same without waiting: who uses the file already can go on, and the last one closes it. Then it can be deleted, because
// nobody else gets an error that looks like damage.
func (f *File) Retire() error {
	f.isRetired.Store(true)
	return f.tryClose()
}

// tryClose closes the file unless somebody uses it just now.
func (f *File) tryClose() error {
	if !f.handle.TryLock() {
		return nil
	}
	defer f.handle.Unlock()
	return f.close()
}

// IsClosed reports whether the file was closed for good.
func (f *File) IsClosed() bool {
	f.handle.RLock()
	defer f.handle.RUnlock()
	return f.closed
}

// close is called with handle held.
func (f *File) close() error {
	f.closed = true
	if f.file == nil {
		return nil
	}
	err := f.file.Close()
	f.file = nil
	return err
}

// Size returns the size of the file on the disk. It returns record.ErrDamaged if there is none.
func (f *File) Size() (size int64, err error) {
	err = f.use(func(file disk.File) error {
		size, err = file.Size()
		return err
	})
	return size, err
}

// Cut removes everything behind the extent of the file.
func (f *File) Cut() error {
	return f.use(func(file disk.File) error {
		f.written.Add(1)
		if err := file.Truncate(f.extent.Length); err != nil {
			return fmt.Errorf("cutting %s: %w", f.path, err)
		}
		return nil
	})
}

// Search returns all records that can be found in a file from position on, also behind its extent and after damage. Those whose
// content is damaged are left out. Complete says that there is nothing else in this part of the file. Search returns
// record.ErrNewerVersion if a newer version of the library wrote one of the records.
func (f *File) Search(position int64) (records []record.Record, complete bool, err error) {
	err = f.use(func(file disk.File) error {
		size, err := file.Size()
		if err != nil {
			return err
		}
		content, isReadable, err := disk.ReadAround(file, position, size-position)
		if err != nil {
			return fmt.Errorf("reading %s: %w", f.path, err)
		}
		end := position // of the records that follow each other from position on
		for stored, err := range f.codec.Search(content, position) {
			switch {
			case err == nil:
				records = append(records, stored.Record)
				if stored.Position == end {
					end += stored.Length
				}
			case !errors.Is(err, record.ErrBodyDamaged):
				return fmt.Errorf("reading %s: %w", f.path, err)
			}
		}
		complete = isReadable && end == size
		return nil
	})
	return records, complete, err
}
