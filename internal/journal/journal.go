// Package journal has the files with the latest writes of a collection and the list of its data files. All writers of the
// collection wait for the same flush of the journal.
package journal

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

const (
	// Suffix is the end of the names of journals.
	Suffix = ".journal"
	// copyDistance is the least number of bytes between two copies, so that one damaged sector cannot hit both.
	copyDistance = 4096
	// recordsStart is the place of the first record, behind the second header.
	recordsStart = copyDistance + record.HeaderSize
	// largestBuffer is the largest buffer that is kept for the next write.
	largestBuffer = 1 << 20
)

// Name returns the name of the journal with a number.
func Name(number uint64) string {
	return fmt.Sprintf("%010d%s", number, Suffix)
}

// Journal is a journal that can be written to. Flush can be called at any time, and all other methods by one goroutine at a time.
type Journal struct {
	path   string
	number uint64
	codec  *record.Codec
	file   disk.File
	end    int64
	// pending is the size of what was written since the last Commit.
	pending int64
	// isUnsettled says that something can be behind the end, because a write was neither committed nor discarded, or because the
	// journal was closed.
	isUnsettled bool
	buffer      []byte
}

// Create creates a journal. Nothing of it is flushed.
func Create(d disk.Disk, folder string, number uint64, keys record.Keys, start Start) (*Journal, error) {
	header := record.NewHeader(record.Journal, number)
	encoded, err := header.Encode(keys)
	if err != nil {
		return nil, err
	}
	created, err := newJournal(folder, header, keys)
	if err != nil {
		return nil, err
	}
	if created.file, err = d.Create(created.path); err != nil {
		return nil, fmt.Errorf("creating journal: %w", err)
	}
	headers := make([]byte, recordsStart)
	copy(headers, encoded)
	copy(headers[copyDistance:], encoded)
	_, err = created.file.WriteAt(headers, 0)
	if err == nil {
		created.end = recordsStart
		err = created.Write(RepeatedStart(start, start.First-1))
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("creating journal: %w", err), created.file.Close(), d.Remove(created.path))
	}
	created.Commit()
	return created, nil
}

// EmptySize returns the size of a journal that has no records yet.
func EmptySize(start Start, keys record.Keys) (int64, error) {
	empty, err := newJournal("", record.NewHeader(record.Journal, 0), keys)
	if err != nil {
		return 0, err
	}
	encoded, err := empty.encode(RepeatedStart(start, start.First-1), recordsStart)
	return recordsStart + int64(len(encoded)), err
}

func newJournal(folder string, header record.Header, keys record.Keys) (*Journal, error) {
	codec, err := record.NewCodec(header, keys)
	if err != nil {
		return nil, err
	}
	return &Journal{path: filepath.Join(folder, Name(header.Number)), number: header.Number, codec: codec}, nil
}

// Open opens a journal that is closed, for writing in the place of record.Closed. The flush of this record can have failed, which
// nobody can find out any more, so Discard must remove it before the first Write.
func Open(d disk.Disk, folder string, content Content, keys record.Keys) (*Journal, error) {
	if !content.Closed {
		return nil, fmt.Errorf("opening journal %d: it is not closed", content.header.Number)
	}
	opened, err := newJournal(folder, content.header, keys)
	if err != nil {
		return nil, err
	}
	if opened.file, err = d.Open(opened.path); err != nil {
		return nil, fmt.Errorf("opening journal: %w", err)
	}
	opened.end, opened.isUnsettled = content.last, true
	return opened, nil
}

// Number returns the number of the journal.
func (j *Journal) Number() uint64 { return j.number }

// Size returns the size of what was committed.
func (j *Journal) Size() int64 { return j.end }

// Write writes a record behind the end, or twice if everything depends on it. It counts only after Commit, and Discard takes it
// back, which is also necessary after an error.
func (j *Journal) Write(r record.Record) error {
	encoded, err := j.encode(r, j.end)
	if err != nil {
		return err
	}
	if cap(encoded) <= largestBuffer {
		j.buffer = encoded
	}
	j.isUnsettled = true
	if _, err := j.file.WriteAt(encoded, j.end); err != nil {
		return fmt.Errorf("writing %s: %w", j.path, err)
	}
	j.pending = int64(len(encoded))
	return nil
}

// encode returns a record for this place, with its copy if it has one. The result is only valid until the next call.
func (j *Journal) encode(r record.Record, position int64) ([]byte, error) {
	encoded, err := j.codec.Append(j.buffer[:0], position, r)
	if err != nil || !isTwice(r.Kind) {
		return encoded, err
	}
	encoded = append(encoded, make([]byte, copyDistance)...)
	return j.codec.Append(encoded, position+int64(len(encoded)), r)
}

// Commit makes the written record a part of the journal.
func (j *Journal) Commit() {
	j.end += j.pending
	j.pending, j.isUnsettled = 0, false
}

// Discard removes what is behind the last committed record, and waits until that is on the drive.
func (j *Journal) Discard() error {
	if !j.isUnsettled {
		return nil
	}
	if err := j.file.Truncate(j.end); err != nil {
		return fmt.Errorf("cutting %s: %w", j.path, err)
	}
	j.pending, j.isUnsettled = 0, false
	return j.Flush()
}

// Flush waits until everything that was written before is on the drive.
func (j *Journal) Flush() error {
	if err := j.file.Flush(); err != nil {
		return fmt.Errorf("flushing %s: %w", j.path, err)
	}
	return nil
}

// Close ends the use of the journal without flushing it.
func (j *Journal) Close() error { return j.file.Close() }
