package shelf_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// damages counts what happened in all rounds of TestDamage.
type damages struct {
	noEffect, partly, everything, unreadable, documents, powerFailures, silent atomic.Uint64
	interruptedBefore, interruptedAfter, compared                              atomic.Uint64
}

// damage changes one place on the drive. It returns the path of the file and what it did.
func (w *world) damage() (path, what string) {
	entries, err := w.disk.Entries(folder)
	if err != nil {
		return "", err.Error()
	}
	var paths []string
	for _, entry := range entries {
		// The lock and a file that was just created are empty.
		if path := folder + "/" + entry.Name; len(w.disk.Content(path)) > 0 {
			paths = append(paths, path)
		}
	}
	path = paths[w.random.IntN(len(paths))]
	content := w.disk.Content(path)
	const sector = 4096
	place := w.random.IntN(len(content))
	first := place / sector * sector
	last := min(len(content), first+sector)
	switch w.random.IntN(6) {
	case 0:
		w.disk.SetContent(path, nil)
		return path, "missing file"
	case 1:
		w.disk.SetContent(path, content[:place])
		return path, fmt.Sprintf("cut at %d of %d", place, len(content))
	case 2:
		clear(content[first:last])
		w.disk.SetContent(path, content)
		return path, fmt.Sprintf("zeros from %d of %d", first, len(content))
	case 3:
		for index := range content[first:last] {
			content[first+index] = 0xAA
		}
		w.disk.SetContent(path, content)
		return path, fmt.Sprintf("garbage from %d of %d", first, len(content))
	case 4:
		w.disk.FailReads(path, int64(first), int64(first+sector))
		return path, fmt.Sprintf("bad sector at %d of %d", first, len(content))
	default:
		content[place] ^= 1 << w.random.IntN(8)
		w.disk.SetContent(path, content)
		return path, fmt.Sprintf("changed byte %d of %d", place, len(content))
	}
}

// end ends the program in one of three ways.
func (w *world) end(s *shelf.Shelf) (last ending, err error) {
	switch w.random.IntN(3) {
	case 0:
		if err := s.Close(); err != nil {
			return ending{}, fmt.Errorf("Close returned %w", err)
		}
		w.history.confirmed = w.history.done
		last.isFlushed = true
	case 1:
		last = ending{isPowerFailure: true, isFlushed: true}
	}
	w.history.observe(s)
	w.interrupt(last.isPowerFailure)
	return last, nil
}

// ending says how the programs ended that used the collection.
type ending struct {
	// isPowerFailure is true if the power failed when something was not on the drive.
	isPowerFailure bool
	// isFlushed is true if everything is on the drive now.
	isFlushed bool
}

// interruptOpen opens the collection and ends the program at some time, or soon after it. The drive can be full, or fail.
func (w *world) interruptOpen() (isPowerFailure bool, err error) {
	switch w.random.IntN(8) {
	case 0:
		w.disk.SetFailures(0.1)
	case 1:
		w.limitSpace(w.random.IntN(20_000))
	default:
		w.disk.StopAfter(w.random.IntN(50))
	}
	_, err = shelf.Open(w.disk, folder, w.settings)
	w.disk.SetFailures(0)
	w.disk.SetSpace(-1)
	if err != nil && !isExpected(err) && !errors.Is(err, record.ErrDamaged) {
		return false, fmt.Errorf("does not open: %w", err)
	}
	isPowerFailure = w.random.IntN(2) == 0
	w.interrupt(isPowerFailure)
	return isPowerFailure, nil
}

// One place on the drive is damaged once. Nothing may be wrong without an error, also not later, when the program goes on.
func TestDamage(t *testing.T) {
	t.Parallel()
	var count damages
	rounds := simulate(t, func(seed uint64) error { return damageRound(seed, &count) })
	t.Logf("RESULT damage: %d rounds, %d without effect, %d made %d of %d documents unreadable, %d stopped the collection; "+
		"in %d rounds the power failed at the same time, and then a confirmed write was missing without an error %d times; "+
		"recovery was interrupted before the damage in %d rounds and after it in %d, of which %d could be compared with one that was not",
		rounds, count.noEffect.Load(), count.partly.Load(), count.unreadable.Load(), count.documents.Load(), count.everything.Load(),
		count.powerFailures.Load(), count.silent.Load(), count.interruptedBefore.Load(), count.interruptedAfter.Load(), count.compared.Load())
}

func damageRound(seed uint64, count *damages) error {
	w, err := newWorld(seed, 2)
	if err != nil {
		return err
	}
	w.settings.FlushWrites = w.random.IntN(4) == 0
	s, err := w.prepare()
	if err != nil {
		return err
	}
	var path, what string
	var last ending
	if w.random.IntN(3) == 0 {
		// The program goes on and may notice nothing.
		path, what = w.damage()
		if err := w.work(s, w.random.IntN(40)); err != nil {
			return fmt.Errorf("%s in %s: %w", what, path, err)
		}
		if last, err = w.end(s); err != nil {
			return fmt.Errorf("%s in %s: %w", what, path, err)
		}
	} else {
		if w.random.IntN(2) == 0 {
			// The damage hits an interrupted write.
			w.disk.StopAfter(w.random.IntN(10))
			if err := w.work(s, 10); err != nil {
				return err
			}
			isPowerFailure := w.random.IntN(2) == 0
			last = ending{isPowerFailure: isPowerFailure, isFlushed: isPowerFailure}
			w.history.observe(s)
			w.interrupt(isPowerFailure)
		} else if last, err = w.end(s); err != nil {
			return err
		}
		if w.random.IntN(3) == 0 {
			// The damage hits an interrupted recovery.
			isPowerFailure, err := w.interruptOpen()
			if err != nil {
				return err
			}
			last = ending{isPowerFailure: last.isPowerFailure || isPowerFailure && !last.isFlushed, isFlushed: isPowerFailure}
			count.interruptedBefore.Add(1)
		}
		path, what = w.damage()
	}
	if err := w.useDamaged(seed, count, path, last); err != nil {
		return fmt.Errorf("%s in %s, %+v: %w", what, path, last, err)
	}
	return nil
}

// useDamaged opens the collection after the damage and goes on. Several programs before that can end while they do the same.
func (w *world) useDamaged(seed uint64, count *damages, path string, last ending) error {
	var err error
	var reference *opened
	isInterrupted := w.random.IntN(2) == 0
	isComparable := isInterrupted
	if isInterrupted {
		count.interruptedAfter.Add(1)
		other := *w
		other.disk = w.disk.Clone(rand.New(rand.NewPCG(seed, 5)))
		if reference, err = other.openDamaged(&damages{}, path, last.isPowerFailure); err != nil {
			return err
		}
		for range 1 + w.random.IntN(3) {
			isPowerFailure, err := w.interruptOpen()
			if err != nil {
				return err
			}
			// If everything was on the drive with the damage, a power failure takes away only what these programs did.
			if isPowerFailure && !last.isFlushed {
				last.isPowerFailure, isComparable = true, false
			}
		}
	}
	if last.isPowerFailure {
		count.powerFailures.Add(1)
	}
	known, err := w.openDamaged(count, path, last.isPowerFailure)
	if err != nil {
		return err
	}
	if isComparable {
		count.compared.Add(1)
		if (known == nil) != (reference == nil) {
			return fmt.Errorf("recovery was interrupted, and the collection opens: %t. It should be %t", known != nil, reference != nil)
		}
		if known != nil {
			if err := known.known.expectSame(reference.known); err != nil {
				return fmt.Errorf("recovery was interrupted: %w", err)
			}
		}
	}
	if known == nil {
		return nil
	}
	// Drives replace a bad sector when it is written.
	w.disk.FailReads(path, 0, 0)
	return w.goOn(known)
}

// prepare fills a collection. Only sometimes, its data file is read before the damage.
func (w *world) prepare() (*shelf.Shelf, error) {
	for remaining := w.random.IntN(3); ; remaining-- {
		s, err := shelf.Open(w.disk, folder, w.settings)
		if err != nil {
			return nil, err
		}
		if remaining < 0 {
			if w.random.IntN(2) == 0 {
				_, err = readAll(s)
			}
			return s, err
		}
		if err := w.work(s, 1+w.random.IntN(60)); err != nil {
			return nil, err
		}
		if w.random.IntN(2) == 0 {
			if err := s.Close(); err != nil {
				return nil, err
			}
		}
		w.disk.Restart()
		w.history.begin(w.history.last())
	}
}

// opened is a collection after damage, with what was known then.
type opened struct {
	shelf *shelf.Shelf
	known found
	// damaged is the path of the damaged file.
	damaged string
}

// openDamaged opens the collection after the damage. It returns nil if the collection cannot be used any more.
func (w *world) openDamaged(count *damages, path string, isPowerFailure bool) (*opened, error) {
	isInJournal := strings.HasSuffix(path, journal.Suffix)
	s, err := shelf.Open(w.disk, folder, w.settings)
	if errors.Is(err, shelf.ErrUnavailable) && errors.Is(err, record.ErrDamaged) && isInJournal {
		count.everything.Add(1)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("does not open: %w", err)
	}
	known, err := readAll(s)
	if err != nil {
		return nil, err
	}
	count.documents.Add(documentCount)
	count.unreadable.Add(uint64(len(known.unreadable)))
	if len(known.unreadable) > 0 {
		count.partly.Add(1)
	} else {
		count.noEffect.Add(1)
	}
	index, err := w.history.reached(known)
	if err != nil {
		return nil, err
	}
	if earliest := w.history.earliest(isPowerFailure); index < earliest {
		if !isPowerFailure || !isInJournal {
			return nil, fmt.Errorf("write %d is the last one, and write %d must be there", index, earliest)
		}
		// Only the journal had the last confirmed writes. This is the case that no design with one flush can notice.
		count.silent.Add(1)
	}
	w.history.begin(w.history.states[index])
	return &opened{s, known, path}, nil
}

// goOn uses the collection with new journals and crashes. What was known must stay known.
func (w *world) goOn(o *opened) error {
	for range 3 {
		if w.random.IntN(3) == 0 {
			w.disk.StopAfter(w.random.IntN(200))
		}
		if err := w.work(o.shelf, w.random.IntN(40)); err != nil {
			return fmt.Errorf("later: %w", err)
		}
		w.history.observe(o.shelf)
		isPowerFailure := w.random.IntN(2) == 0
		if w.random.IntN(3) == 0 && o.shelf.Close() == nil {
			w.history.confirmed = w.history.done
		}
		w.interrupt(isPowerFailure)
		var err error
		if o.shelf, err = shelf.Open(w.disk, folder, w.settings); err != nil {
			return fmt.Errorf("does not open later: %w", err)
		}
		later, err := readAll(o.shelf)
		if err != nil {
			return fmt.Errorf("later: %w", err)
		}
		for id := range later.unreadable {
			if !o.known.unreadable[id] {
				return fmt.Errorf("%s became unreadable later", id)
			}
		}
		index, err := w.history.reached(later)
		if err != nil {
			return fmt.Errorf("later: %w", err)
		}
		if earliest := w.history.earliest(isPowerFailure); index < earliest {
			return fmt.Errorf("later, write %d is the last one, and write %d must be there", index, earliest)
		}
		if err := w.checkFiles(o.shelf, o.damaged); err != nil {
			return fmt.Errorf("later: %w", err)
		}
		// Everything that was written since then is known too.
		for id := range w.history.changed(index) {
			if later.unreadable[id] {
				return fmt.Errorf("%s was written, but it is unreadable", id)
			}
		}
		w.history.begin(w.history.states[index])
		o.known = later
	}
	return nil
}

// changed returns the documents that were written or deleted up to a write.
func (h *history) changed(index int) map[string]bool {
	ids := map[string]bool{}
	for number := range index {
		before, after := h.states[number], h.states[number+1]
		for document := range documentCount {
			if id := documentID(document); before[id] != after[id] {
				ids[id] = true
			}
		}
	}
	return ids
}
