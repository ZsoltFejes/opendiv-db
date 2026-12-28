package journal

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Content is what a journal has.
type Content struct {
	// Start is nil if it cannot be read.
	Start *Start
	// Records are all others that can be read, in the order of the file and each once.
	Records []record.Record
	// Damaged says that something is wrong before the last record. Unfinished says that something is wrong behind it, which can
	// be a write that was interrupted.
	Damaged, Unfinished bool
	// Closed says that the last record is record.Closed and that nothing is wrong.
	Closed bool

	header record.Header
	// last is where the last record begins if nothing is wrong.
	last int64
}

// Read reads a journal as far as possible. It returns record.ErrDamaged if there is no usable header, and record.ErrWrongKey or
// record.ErrNewerVersion if this program must not use the file.
func Read(d disk.Disk, folder string, number uint64, keys record.Keys) (Content, error) {
	path := filepath.Join(folder, Name(number))
	content, err := read(d, path, number, keys)
	if err != nil {
		return Content{}, fmt.Errorf("reading %s: %w", path, err)
	}
	return content, nil
}

func read(d disk.Disk, path string, number uint64, keys record.Keys) (Content, error) {
	stored, complete, err := readFile(d, path)
	if err != nil {
		return Content{}, err
	}
	header, intact, err := readHeader(stored, number, keys)
	if err != nil {
		return Content{}, err
	}
	codec, err := record.NewCodec(header, keys)
	if err != nil {
		return Content{}, err
	}
	reader := &reader{codec: codec, stored: stored, seen: make(map[uint64]bool)}
	reader.found = Content{header: header, Damaged: !intact || !complete}
	if err := reader.readAll(); err != nil {
		return Content{}, err
	}
	return reader.found, nil
}

func readFile(d disk.Disk, path string) (stored []byte, complete bool, err error) {
	file, err := d.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, fmt.Errorf("%w: %w", record.ErrDamaged, err)
	}
	if err != nil {
		return nil, false, err
	}
	size, err := file.Size()
	if err == nil {
		stored, complete, err = disk.ReadAround(file, 0, size)
	}
	return stored, complete, errors.Join(err, file.Close())
}

// readHeader returns the first header that is right. Intact says whether both are, with nothing but zeros in between.
func readHeader(stored []byte, number uint64, keys record.Keys) (header record.Header, intact bool, err error) {
	first, firstErr := record.DecodeHeader(stored, keys)
	second, secondErr := record.DecodeHeader(stored[min(len(stored), copyDistance):], keys)
	if firstErr != nil {
		first = second
	}
	switch {
	case firstErr != nil && secondErr != nil:
		// A wrong key or a newer version says more than damage, and only an undamaged header can say it.
		if errors.Is(firstErr, record.ErrDamaged) {
			firstErr = secondErr
		}
		return record.Header{}, false, firstErr
	case first.Kind != record.Journal || first.Number != number:
		return record.Header{}, false, fmt.Errorf("%w: it is another file", record.ErrDamaged)
	}
	intact = firstErr == nil && secondErr == nil && first == second && isZero(stored[record.HeaderSize:copyDistance])
	return first, intact, nil
}

func isZero(content []byte) bool {
	return len(bytes.TrimLeft(content, "\x00")) == 0
}

type reader struct {
	codec  *record.Codec
	stored []byte
	found  Content
	// seen has the numbers of the records that were found, because some are there twice.
	seen map[uint64]bool
}

func (r *reader) readAll() error {
	position := min(int64(recordsStart), int64(len(r.stored)))
	for position < int64(len(r.stored)) {
		size, err := r.readNext(position)
		if err != nil {
			return err
		}
		if size == 0 {
			return r.search(position)
		}
		r.found.last = position
		position += size
	}
	last := len(r.found.Records) - 1
	r.found.Closed = !r.found.Damaged && r.found.Start != nil && last >= 0 && r.found.Records[last].Kind == record.Closed
	return nil
}

// readNext reads the record at position with its copy if it has one, and returns the size of both. The size is 0 if something is
// wrong.
func (r *reader) readNext(position int64) (size int64, err error) {
	stored, err := r.codec.Decode(r.stored[position:], position)
	if errors.Is(err, record.ErrDamaged) || errors.Is(err, record.ErrBodyDamaged) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	size = stored.Length
	if isTwice(stored.Kind) {
		copyStart := size + copyDistance
		if position+copyStart > int64(len(r.stored)) || !isZero(r.stored[position+size:position+copyStart]) {
			return 0, nil
		}
		second, err := r.codec.Decode(r.stored[position+copyStart:], position+copyStart)
		if err != nil || second.Kind != stored.Kind || second.Number != stored.Number || !bytes.Equal(second.Body, stored.Body) {
			return 0, nil
		}
		size = copyStart + second.Length
	}
	return size, r.add(stored)
}

// search finds what is left behind a place where something is wrong.
func (r *reader) search(position int64) error {
	r.found.Unfinished = true
	for stored, err := range r.codec.Search(r.stored[position:], position) {
		if errors.Is(err, record.ErrBodyDamaged) {
			continue
		}
		if err != nil {
			return err
		}
		r.found.Damaged = true
		if err := r.add(stored); err != nil {
			return err
		}
	}
	return nil
}

func (r *reader) add(stored record.Stored) error {
	if stored.Kind == record.Start {
		start, err := decode[Start](stored.Record)
		r.found.Start = &start
		return err
	}
	if !r.seen[stored.Number] {
		r.seen[stored.Number] = true
		r.found.Records = append(r.found.Records, stored.Record)
	}
	return nil
}
