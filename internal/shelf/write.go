package shelf

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Write stores a document with the current time and returns that. The caller checks the ID, because every one is possible here. If it
// returns ErrUnavailable, the write can count after opening the collection again, because the drive refused to flush it, or to take it back
// after another error.
func (s *Shelf) Write(id string, data []byte) (time.Time, error) {
	written, _, err := s.change(id, func(*member) (record.Record, action, error) {
		return record.Record{Kind: record.Document, ID: id, Body: data}, stamp, nil
	})
	return written.Time, err
}

// WriteIf does the same as Write if check returns nil for the document that is stored, which is empty if there is none. Otherwise, it returns
// the error of check and writes nothing. Nobody else changes the document in between. Check must not use the Shelf. If the document cannot be
// read, WriteIf returns a DamageError without calling check.
func (s *Shelf) WriteIf(id string, data []byte, check func(current Document) error) (time.Time, error) {
	written, _, err := s.change(id, func(target *member) (record.Record, action, error) {
		stored, state, err := target.file.Read(id)
		if err != nil {
			return record.Record{}, skip, err
		}
		current, err := target.result(id, stored, state)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return record.Record{}, skip, err
		}
		if err := check(current); err != nil {
			return record.Record{}, skip, err
		}
		return record.Record{Kind: record.Document, ID: id, Body: data}, stamp, nil
	})
	return written.Time, err
}

// Store stores a document with its own time. The caller checks the ID, because every one is possible here. It reports false if the
// collection has exactly this version already. After ErrUnavailable, the same is true as for Write.
func (s *Shelf) Store(document Document) (changed bool, err error) {
	_, changed, err = s.change(document.ID, func(target *member) (record.Record, action, error) {
		wanted := record.Record{Kind: record.Document, ID: document.ID, Time: document.Time, Body: document.Data}
		stored, state, err := target.file.Read(document.ID)
		if err != nil && !errors.Is(err, record.ErrBodyDamaged) {
			return record.Record{}, skip, err
		}
		if err == nil && state == datafile.Exists && stored.Time.Equal(document.Time) && bytes.Equal(stored.Body, document.Data) {
			return record.Record{}, skip, nil
		}
		return wanted, keep, nil
	})
	return changed, err
}

// Delete removes a document. If it returns ErrNotFound with Settings.FlushWrites, the deletion by somebody else is on the drive. After
// ErrUnavailable, the same is true as for Write.
func (s *Shelf) Delete(id string) error {
	_, deleted, err := s.change(id, func(target *member) (record.Record, action, error) {
		state, err := target.file.State(id)
		if err != nil || state == datafile.Missing {
			return record.Record{}, skip, err
		}
		return record.Record{Kind: record.Deletion, ID: id}, stamp, nil
	})
	if err == nil && !deleted {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return err
}

// action says what change does with a record.
type action int

const (
	skip  action = iota // It is not written.
	keep                // It is written as it is.
	stamp               // It gets the current time.
)

// change writes the record that prepare returns. Nobody else changes the file in between.
func (s *Shelf) change(id string, prepare func(target *member) (record.Record, action, error)) (written record.Record, changed bool, err error) {
	hasWork, err := s.makeRoom()
	if err != nil {
		return record.Record{}, false, fmt.Errorf("changing document %s: %w", id, err)
	}
	hash := part.Hash(id)
	for attempt := (followAttempt{}); ; {
		target, err := s.members.Load().find(hash)
		if err != nil {
			return record.Record{}, false, err
		}
		done, err := s.changeIn(target, prepare)
		s.settings.Budget.update(s, target.file)
		if err != nil && !errors.Is(err, ErrUnavailable) && !s.isCurrent(target) {
			continue // Other files have its documents now, or the collection was closed.
		}
		hasWork = hasWork || done.hasGrown
		if attempt.follow(s, target, err) {
			continue
		}
		if err == nil && s.settings.FlushWrites {
			err = s.waitFor(done.number)
		}
		if err != nil {
			return record.Record{}, false, fmt.Errorf("changing document %s: %w", id, attempt.explain(s, target, id, err))
		}
		if hasWork {
			s.announceWork()
		}
		return done.written, done.written.Kind != 0, nil
	}
}

// errReplaced reports that the caller must look for the data file again.
var errReplaced = errors.New("the data file is no longer in use")

// change is what one attempt to change a document did.
type change struct {
	written record.Record
	// number is that of the last write that the result depends on.
	number uint64
	// hasGrown is true if the data file grew so much that it can need work.
	hasGrown bool
}

// changeIn changes a document in the data file that has its part.
func (s *Shelf) changeIn(target *member, prepare func(target *member) (record.Record, action, error)) (change, error) {
	target.gate.Lock()
	defer target.gate.Unlock()
	if !s.isCurrent(target) {
		return change{}, errReplaced
	}
	number, err := s.lastWrite()
	if err != nil {
		return change{}, err
	}
	prepared, action, err := prepare(target)
	if err != nil {
		return change{}, err
	}
	done := change{number: number}
	if action != skip {
		if err := s.exclusively(func() (err error) {
			done.written, err = s.append(target.file, prepared, action == stamp)
			return err
		}); err != nil {
			return change{}, err
		}
		done.number = done.written.Number
	}
	done.hasGrown = target.hasGrown(s.settings.Limits)
	return done, nil
}

// lastWrite returns an error if nothing can be changed.
func (s *Shelf) lastWrite() (uint64, error) {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.next - 1, s.refusal()
}

// exclusively calls do with writing held, unless nothing can be changed any more. After a panic, the files can have a part of a change, so
// nothing can be changed until the collection is opened again.
func (s *Shelf) exclusively(do func() error) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.refusal(); err != nil {
		return err
	}
	isFinished := false
	defer func() {
		if !isFinished {
			s.fail(errors.New("a panic interrupted a change"))
		}
	}()
	err := do()
	isFinished = true
	return err
}

// guarded calls do without writing held. After a panic, nobody knows what was done already, so nothing can be changed until the collection is
// opened again.
func (s *Shelf) guarded(do func() error) error {
	isFinished := false
	defer func() {
		if !isFinished {
			_ = s.refuse(errors.New("a panic interrupted work on the files"))
		}
	}()
	err := do()
	isFinished = true
	return err
}

// refusal is called with writing held.
func (s *Shelf) refusal() error {
	if s.isClosing {
		return ErrClosed
	}
	return s.failure
}

// append writes a record to its data file and to the journal, or to none of them. It is called with writing held.
func (s *Shelf) append(target *datafile.File, added record.Record, isStamped bool) (record.Record, error) {
	if isStamped {
		added.Time = s.now()
	}
	if err := s.goOn(); err != nil {
		return record.Record{}, err
	}
	added.Number, added.Proven = s.next, s.proven
	stored, err := target.Write(added)
	if err == nil {
		err = s.journal.Write(added)
	}
	if err != nil {
		// Both files must be as before on the drive too, because the next write gets the same number.
		if discardErr := errors.Join(target.Discard(), s.journal.Discard()); discardErr != nil {
			s.fail(discardErr)
			err = errors.Join(err, s.failure)
		}
		return record.Record{}, err
	}
	target.Commit(stored)
	before := s.journal.Size()
	s.commit()
	s.changes += s.journal.Size() - before
	if s.settings.Changed != nil {
		s.settings.Changed(added.ID)
	}
	return added, nil
}

// goOn makes a journal that says that everything was flushed usable for the next record. It is called with writing held.
func (s *Shelf) goOn() error {
	if !s.isEnded {
		return nil
	}
	if err := s.journal.Discard(); err != nil {
		s.fail(err)
		return s.failure
	}
	s.isEnded = false
	return nil
}

// commit makes the last record of the journal count. It is called with writing held.
func (s *Shelf) commit() {
	s.journal.Commit()
	s.next++
	if !s.isFlushNeeded {
		s.isFlushNeeded = true
		if s.settings.NeedsFlush != nil {
			s.settings.NeedsFlush()
		}
	}
}

// log writes a record that is only in the journal. It is called with writing held.
func (s *Shelf) log(added record.Record) error {
	if err := s.goOn(); err != nil {
		return err
	}
	added.Number, added.Proven = s.next, s.proven
	if err := s.journal.Write(added); err != nil {
		if discardErr := s.journal.Discard(); discardErr != nil {
			s.fail(discardErr)
			err = errors.Join(err, s.failure)
		}
		return err
	}
	s.commit()
	return nil
}

// now returns the time of a write. It is never before that of another one since the collection was opened, even if somebody changes the
// clock.
func (s *Shelf) now() time.Time {
	if now := time.Now().UTC(); now.After(s.lastTime) {
		s.lastTime = now
	}
	return s.lastTime
}

// Flush waits until all changes are on the drive.
func (s *Shelf) Flush() error {
	number, err := s.lastWrite()
	if err != nil {
		return err
	}
	return s.waitFor(number)
}

// waitFor waits until a write is on the drive. One caller flushes for all others that wait.
func (s *Shelf) waitFor(number uint64) error {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.writing.Lock()
	if s.proven >= number || s.failure != nil {
		defer s.writing.Unlock()
		if s.proven >= number {
			return nil
		}
		return s.failure
	}
	// What is written from here on can miss the flush.
	target, current := s.next-1, s.journal
	s.isFlushNeeded = false
	s.writing.Unlock()
	err := s.guarded(func() error { return s.flushJournal(current) })
	s.writing.Lock()
	defer s.writing.Unlock()
	if err != nil {
		s.fail(err)
	}
	// Somebody else can have flushed the journal to take back a write. If that failed, the system told only them, and this flush proves
	// nothing.
	if s.failure != nil {
		return s.failure
	}
	s.proven = target
	return nil
}

// flushAll flushes the journal while nobody can write to it. It is called with flushing and writing held.
func (s *Shelf) flushAll() error {
	if err := s.flushJournal(s.journal); err != nil {
		s.fail(err)
		return s.failure
	}
	s.proven, s.isFlushNeeded = s.next-1, false
	return nil
}

// flushJournal returns an error too if the journal is no longer in its folder.
func (s *Shelf) flushJournal(flushed *journal.Journal) error {
	if err := flushed.Flush(); err != nil {
		return err
	}
	return s.checkFolder()
}

// fail refuses all changes from now on. It is called with writing held.
func (s *Shelf) fail(err error) {
	if s.failure == nil {
		s.failure = fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
}

// refuse does the same without any lock held, and returns the reason.
func (s *Shelf) refuse(err error) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	s.fail(err)
	return s.failure
}

// Refusal returns the reason why nothing can be changed any more until the collection is opened again, or nil. It is an ErrUnavailable. If a
// flush failed, nobody knows whether the last changes are on the drive.
func (s *Shelf) Refusal() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.failure
}

// CheckFolder returns ErrUnavailable if the folder is no longer in its place or cannot be reached. Reading can go on for a while then, because
// files stay open.
func (s *Shelf) CheckFolder() error {
	err := s.checkFolder()
	switch {
	case s.isClosed():
		return ErrClosed
	case err != nil:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return nil
}

// checkFolder returns an error if the folder was removed or replaced. Writing to its open files would go on without an error.
func (s *Shelf) checkFolder() error {
	inPlace, err := s.disk.InPlace(s.lockPath(), s.lock)
	if err != nil {
		return fmt.Errorf("checking folder: %w", err)
	}
	if !inPlace {
		return errors.New("the folder is no longer in its place")
	}
	return nil
}
