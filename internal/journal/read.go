package journal

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Content is what a journal has.
type Content struct {
	Header record.Header
	// Start is nil if it cannot be read.
	Start *Start
	// Proven is the last write that was on the drive when the start was written or repeated.
	Proven uint64
	// Records are all others that can be read, in the order of the file and each once.
	Records []record.Record
	// Damaged says that something is wrong before the last record that can be read. Usually, a write that was interrupted leaves something
	// wrong only behind all of them. But if a record is there twice and only its second copy is not complete, the first one is found behind
	// the place where something is wrong, so that is no proof of damage.
	Damaged bool
	// Closed says that the last record is record.Closed and that nothing is wrong.
	Closed bool

	// last is where the last record begins if nothing is wrong.
	last int64
}

// Read reads a journal as far as possible. It returns record.ErrDamaged if there is no usable header, and record.ErrWrongKey or
// record.ErrNewerVersion if this program must not use the file. That there is no such file is another error, because the caller found it in
// the folder. It says nothing about the content if somebody moves the folder away for a moment.
func Read(d disk.Disk, folder string, number uint64, keys record.Keys) (Content, error) {
	return ReadPart(d, folder, number, math.MaxInt64, keys)
}

// ReadPart does the same with the first size bytes. Somebody can write behind them meanwhile.
func ReadPart(d disk.Disk, folder string, number uint64, size int64, keys record.Keys) (Content, error) {
	path := filepath.Join(folder, Name(number))
	content, err := read(d, path, number, size, keys)
	if err != nil {
		return Content{}, fmt.Errorf("reading %s: %w", path, err)
	}
	return content, nil
}

func read(d disk.Disk, path string, number uint64, size int64, keys record.Keys) (Content, error) {
	stored, complete, err := readFile(d, path, size)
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
	reader.found = Content{Header: header, Damaged: !intact || !complete}
	if err := reader.readAll(); err != nil {
		return Content{}, err
	}
	return reader.found, nil
}

func readFile(d disk.Disk, path string, size int64) (stored []byte, complete bool, err error) {
	file, err := d.Open(path)
	// Other errors, for example because the program has too many open files, say nothing about the content.
	if errors.Is(err, syscall.EIO) {
		return nil, false, fmt.Errorf("%w: %w", record.ErrDamaged, err)
	}
	if err != nil {
		return nil, false, err
	}
	stored, complete, err = disk.ReadAround(file, 0, size)
	return stored, complete, errors.Join(err, file.Close())
}

// HeaderPlaces returns where a journal has its header, which is there twice.
func HeaderPlaces() []int64 { return []int64{0, copyDistance} }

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

// isZero is for the space between two copies, which is never longer than copyDistance.
func isZero(content []byte) bool {
	var zeros [copyDistance]byte
	return bytes.Equal(content, zeros[:len(content)])
}

type reader struct {
	codec  *record.Codec
	stored []byte
	found  Content
	// seen has the numbers of the records that were found, because some are there twice.
	seen map[uint64]bool
	// lastKind is that of the last record, also if that is a start.
	lastKind record.Kind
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
	r.found.Closed = !r.found.Damaged && r.found.Start != nil && r.lastKind == record.Closed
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
	r.lastKind = stored.Kind
	if stored.Kind == record.Start {
		r.found.Proven = max(r.found.Proven, stored.Proven)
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
