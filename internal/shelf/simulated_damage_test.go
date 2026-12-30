package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// damages counts what happened in all rounds of TestDamage.
type damages struct {
	replacements
	noEffect, partly, everything, unreadable, documents, powerFailures, silent atomic.Uint64
	interruptedBefore, interruptedAfter, compared, returned, again, failing    atomic.Uint64
	unnoticed, settled, unsettled                                              atomic.Uint64
}

// hit is what damaged one place on the drive.
type hit struct {
	path, what string
	// isOpened says that a program could open the collection since then.
	isOpened bool
	// before is the content of a file that is missing or cannot be read. It can come back.
	before []byte
	// isByte says that only one byte was changed.
	isByte bool
	// mustOpen says that the collection must open, because the data files have everything.
	mustOpen bool
	// isOver says that the damaged journal was replaced by a later one, so it excuses nothing any more.
	isOver bool
}

func (h hit) isInJournal() bool { return strings.HasSuffix(h.path, journal.Suffix) && !h.isOver }

// journals returns the paths of the journals.
func (w *world) journals() (paths []string, err error) {
	entries, err := w.disk.Entries(folder)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name, journal.Suffix) {
			paths = append(paths, folder+"/"+entry.Name)
		}
	}
	return paths, err
}

// noteReplaced notes that the damage of a journal is over. After a program could open the collection, its new journal has everything that the
// earlier ones had. While the program runs that was there at the time of the damage, this is so when all earlier journals are gone. If the
// damaged journal itself is missing, nobody can see when it would have gone.
func (w *world) noteReplaced(damage *hit) error {
	journals, err := w.journals()
	if err != nil || !damage.isInJournal() || damage.what == missingFile && !damage.isOpened || len(journals) == 0 {
		return err
	}
	isEarlier := func(path string) bool { return slices.Contains(w.earlier, path) }
	if damage.isOver = !slices.ContainsFunc(journals, isEarlier); damage.isOver {
		damage.mustOpen = false
	}
	return nil
}

const missingFile = "missing file"

// keepJournaled notes that all confirmed writes that the journals have must stay readable, because a data file is damaged.
func (w *world) keepJournaled() error {
	paths, err := w.journals()
	if err != nil {
		return err
	}
	for _, path := range paths {
		var number uint64
		if _, err := fmt.Sscanf(path, folder+"/%d", &number); err != nil {
			return err
		}
		content, err := journal.Read(w.disk, folder, number, w.settings.Keys)
		if errors.Is(err, record.ErrDamaged) {
			continue // It was never complete.
		}
		if err != nil {
			return err
		}
		for _, one := range content.Records {
			if (one.Kind == record.Document || one.Kind == record.Deletion) && one.Number <= w.history.numbers[w.history.confirmed] {
				w.journaled = append(w.journaled, one.ID)
			}
		}
	}
	return nil
}

// bringBack makes the file readable again, as it was.
func (h hit) bringBack(d *simulated.Disk) {
	d.FailReads(h.path, 0, 0)
	d.SetContent(h.path, h.before)
}

// anyFile returns a file of the collection with its content. The lock and a file that was just created are empty. There are many data files,
// so the journal gets half of the damage.
func (w *world) anyFile() (path string, content []byte, err error) {
	entries, err := w.disk.Entries(folder)
	if err != nil {
		return "", nil, err
	}
	var paths []string
	for _, entry := range entries {
		if path := folder + "/" + entry.Name; len(w.disk.Content(path)) > 0 {
			paths = append(paths, path)
		}
	}
	isOther := func(path string) bool { return !strings.HasSuffix(path, journal.Suffix) }
	if journals := slices.DeleteFunc(slices.Clone(paths), isOther); len(journals) > 0 && w.random.IntN(2) == 0 {
		paths = journals
	}
	path = paths[w.random.IntN(len(paths))]
	return path, w.disk.Content(path), nil
}

// damage changes one place on the drive.
func (w *world) damage() (hit, error) {
	path, content, err := w.anyFile()
	if err == nil {
		err = w.noteDamage(path)
	}
	if err != nil {
		return hit{}, err
	}
	const sector = 4096
	place := w.random.IntN(len(content))
	first := place / sector * sector
	last := min(len(content), first+sector)
	switch w.random.IntN(6) {
	case 0:
		w.disk.SetContent(path, nil)
		return hit{path: path, what: missingFile, before: content}, nil
	case 1:
		w.disk.SetContent(path, content[:place])
		return hit{path: path, what: fmt.Sprintf("cut at %d of %d", place, len(content))}, nil
	case 2:
		clear(content[first:last])
		w.disk.SetContent(path, content)
		return hit{path: path, what: fmt.Sprintf("zeros from %d of %d", first, len(content))}, nil
	case 3:
		for index := range content[first:last] {
			content[first+index] = 0xAA
		}
		w.disk.SetContent(path, content)
		return hit{path: path, what: fmt.Sprintf("garbage from %d of %d", first, len(content))}, nil
	case 4:
		w.disk.FailReads(path, int64(first), int64(first+sector))
		return hit{path: path, what: fmt.Sprintf("bad sector at %d of %d", first, len(content)), before: content}, nil
	default:
		content[place] ^= 1 << w.random.IntN(8)
		w.disk.SetContent(path, content)
		return hit{path: path, what: fmt.Sprintf("changed byte %d of %d", place, len(content)), isByte: true}, nil
	}
}

// cutBehindRecord cuts a file where a record ends. What is left looks as if nothing was missing.
func (w *world) cutBehindRecord() (hit, error) {
	path, content, err := w.anyFile()
	if err == nil {
		err = w.noteDamage(path)
	}
	if err != nil {
		return hit{}, err
	}
	ends := recordEnds(content)
	if len(ends) == 0 {
		return w.damage()
	}
	end := ends[w.random.IntN(len(ends))]
	w.disk.SetContent(path, content[:end])
	return hit{path: path, what: fmt.Sprintf("cut behind a record at %d of %d", end, len(content))}, nil
}

// hasEverything reports whether these data files have the last version of every document.
func (w *world) hasEverything(numbers []uint64) (bool, error) {
	last := map[string]record.Record{}
	for _, number := range numbers {
		header, err := datafile.ReadHeader(w.disk, folder, number, w.settings.Keys)
		if errors.Is(err, record.ErrDamaged) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		file, err := datafile.Open(w.disk, folder, header, datafile.Extent{}, false, w.settings.Keys)
		if err != nil {
			return false, err
		}
		records, _, err := file.Search(record.HeaderSize)
		if err := errors.Join(err, file.Close()); err != nil {
			return false, err
		}
		for _, one := range records {
			if one.Number >= last[one.ID].Number {
				last[one.ID] = one
			}
		}
	}
	documents := found{documents: map[string]string{}}
	for id, one := range last {
		if one.Kind == record.Document {
			documents.documents[id] = string(one.Body)
		}
	}
	return documents.compare(w.history.states[w.history.done]) == nil, nil
}

// damageSecond damages something in a collection that uses these data files. If only one byte of a journal is wrong and the data files
// have everything, the collection must open. That is true even if the first damage took the other copy of the same write, because a list
// was written since then, and nothing before it is needed.
func (w *world) damageSecond(dataFiles []uint64) (hit, error) {
	hasEverything, err := w.hasEverything(dataFiles)
	if err != nil {
		return hit{}, err
	}
	if w.random.IntN(2) == 0 {
		return w.cutBehindRecord()
	}
	second, err := w.damage()
	second.mustOpen = second.isByte && second.isInJournal() && hasEverything
	return second, err
}

// end ends the program in one of three ways.
func (w *world) end(s *shelf.Shelf) (last ending, err error) {
	switch w.random.IntN(3) {
	case 0:
		if err := s.Close(); err == nil {
			w.history.confirmed = w.history.done
			last.isFlushed = true
		} else if !isExpected(err) {
			return ending{}, fmt.Errorf("Close returned %w", err)
		}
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

// interruptOpen opens the collection and ends the program at some time, or soon after it. The drive can be full, or fail, or files are away
// for a moment.
func (w *world) interruptOpen() (isPowerFailure bool, err error) {
	canBeAway := false
	switch w.random.IntN(8) {
	case 0:
		w.disk.SetFailures(0.1)
	case 1:
		w.limitSpace(w.random.IntN(20_000))
	case 2:
		canBeAway = true
		w.disk.SetAway(0.1)
	case 3:
		w.disk.SetReadFailures(0.1)
	default:
		w.disk.StopAfter(w.random.IntN(50))
	}
	_, err = w.start()
	w.disk.SetFailures(0)
	w.disk.SetReadFailures(0)
	w.disk.SetAway(0)
	w.disk.SetSpace(-1)
	if err != nil && !isExpected(err) && !canBeAway && !errors.Is(err, record.ErrDamaged) {
		return false, fmt.Errorf("does not open: %w", err)
	}
	isPowerFailure = w.random.IntN(2) == 0
	w.interrupt(isPowerFailure)
	return isPowerFailure, nil
}

// Places on the drive are damaged once or twice, and a missing or unreadable file can come back. Nothing may be wrong without an error,
// also not later, when the program goes on.
func TestDamage(t *testing.T) {
	t.Parallel()
	var count damages
	rounds := simulate(t, func(seed uint64) error { return damageRound(seed, &count) })
	t.Logf("RESULT damage: %d rounds, %d without effect, %d made %d of %d documents unreadable, %d stopped the collection; "+
		"in %d rounds the power failed at the same time, and then a confirmed write was missing without an error %d times; "+
		"recovery was interrupted before the damage in %d rounds and after it in %d, of which %d could be compared with one that was not; "+
		"a file came back %d times, and there was a second damage %d times; the drive failed or was full while a program used a "+
		"damaged file %d times; %d programs went on without looking for damage; %d damages were settled, and %d were not; %v",
		rounds, count.noEffect.Load(), count.partly.Load(), count.unreadable.Load(), count.documents.Load(), count.everything.Load(),
		count.powerFailures.Load(), count.silent.Load(), count.interruptedBefore.Load(), count.interruptedAfter.Load(), count.compared.Load(),
		count.returned.Load(), count.again.Load(), count.failing.Load(), count.unnoticed.Load(),
		count.settled.Load(), count.unsettled.Load(), &count.replacements)
	count.expectSome(t, rounds)
	if rounds >= 500 && count.settled.Load() == 0 {
		t.Errorf("in %d rounds, no damage was settled", rounds)
	}
}

func damageRound(seed uint64, count *damages) error {
	w, err := newWorld(seed, 2, &count.replacements)
	if err != nil {
		return err
	}
	w.settings.FlushWrites = w.random.IntN(4) == 0
	s, err := w.prepare()
	if err != nil {
		return err
	}
	var damage hit
	var last ending
	if w.random.IntN(3) == 0 {
		// The program goes on and may notice nothing.
		if damage, err = w.damage(); err != nil {
			return err
		}
		if last, err = w.useUnnoticed(s, count); err != nil {
			return fmt.Errorf("%s in %s: %w", damage.what, damage.path, err)
		}
		damage.before = nil // The program can have changed the file meanwhile.
		if err = w.noteReplaced(&damage); err != nil {
			return err
		}
	} else if damage, last, err = w.damageAfterEnd(s, count); err != nil {
		return err
	}
	// Every write is in a data file too, also the ones that were replaced or deleted later.
	damage.mustOpen = damage.isByte && damage.isInJournal() && !last.isPowerFailure
	if w.random.IntN(2) == 0 {
		if isUsable, err := w.goOnUnnoticed(count, &damage, &last); err != nil || !isUsable {
			if err != nil {
				err = fmt.Errorf("%s in %s: %w", damage.what, damage.path, err)
			}
			return err
		}
	}
	known, err := w.useDamaged(seed, count, damage, last)
	if err == nil && known == nil && damage.before != nil {
		damage.bringBack(w.disk)
		count.returned.Add(1)
		// Nothing is damaged any more.
		known, err = w.openDamaged(count, hit{}, last.isPowerFailure)
		if err == nil && known.known.isDamaged {
			err = errors.New("the file is back, and documents are unreadable")
		}
	}
	if err == nil && known != nil {
		// Drives replace a bad sector when it is written.
		w.disk.FailReads(damage.path, 0, 0)
		known.damaged = []string{damage.path}
		if err = w.goOn(count, known, 1+w.random.IntN(3)); err == nil {
			err = w.damageAgain(seed, count, known, damage)
		}
	}
	if err != nil {
		return fmt.Errorf("%s in %s, %+v: %w", damage.what, damage.path, last, err)
	}
	return nil
}

// noteDamage is called before a file is damaged. It notes what must stay readable: all changes of documents from now on, and if it is a data
// file, what the journals have.
func (w *world) noteDamage(path string) (err error) {
	w.history.damagedAt, w.written, w.journaled = len(w.history.states)-1, map[string]bool{}, nil
	if w.earlier, err = w.journals(); err != nil || strings.HasSuffix(path, journal.Suffix) {
		return err
	}
	return w.keepJournaled()
}

// useUnnoticed lets a program use a collection in which something is damaged, and ends it. The drive can fail or be full meanwhile.
func (w *world) useUnnoticed(s *shelf.Shelf, count *damages) (ending, error) {
	switch w.random.IntN(6) {
	case 0:
		w.disk.SetFailures(0.05)
		count.failing.Add(1)
	case 1:
		w.limitSpace(w.random.IntN(10_000))
		count.failing.Add(1)
	case 2:
		w.disk.SetReadFailures(0.02)
		count.failing.Add(1)
	}
	err := w.use(s, w.random.IntN(40))
	if w.random.IntN(2) == 0 {
		w.disk.SetFailures(0)
		w.disk.SetReadFailures(0)
		w.disk.SetSpace(-1)
	}
	var last ending
	if err == nil {
		last, err = w.end(s)
	}
	w.disk.SetFailures(0)
	w.disk.SetReadFailures(0)
	w.disk.SetSpace(-1)
	return last, err
}

// goOnUnnoticed lets programs use the collection that do not look for the damage, one after the other. It reports false if the collection
// cannot be used any more.
func (w *world) goOnUnnoticed(count *damages, damage *hit, last *ending) (isUsable bool, err error) {
	for range 1 + w.random.IntN(3) {
		damage.before = nil // The programs can change the file.
		s, err := w.startDamaged(count, *damage)
		if s == nil || err != nil {
			return false, err
		}
		change, err := s.LastChange()
		if err != nil {
			return false, err
		}
		if err := w.goOnFrom(count, w.history.at(change), *damage, last.isPowerFailure); err != nil {
			return false, err
		}
		count.unnoticed.Add(1)
		if *last, err = w.useUnnoticed(s, count); err != nil {
			return false, fmt.Errorf("without looking for the damage: %w", err)
		}
		damage.mustOpen, damage.isOpened = damage.mustOpen && !last.isPowerFailure, true
		if err := w.noteReplaced(damage); err != nil {
			return false, err
		}
	}
	return true, nil
}

// damageAfterEnd ends the program, and then something is damaged.
func (w *world) damageAfterEnd(s *shelf.Shelf, count *damages) (damage hit, last ending, err error) {
	if w.random.IntN(2) == 0 {
		// The damage hits an interrupted write.
		w.disk.StopAfter(w.random.IntN(10))
		if err := w.use(s, 10); err != nil {
			return hit{}, ending{}, err
		}
		isPowerFailure := w.random.IntN(2) == 0
		last = ending{isPowerFailure: isPowerFailure, isFlushed: isPowerFailure}
		w.history.observe(s)
		w.interrupt(isPowerFailure)
	} else if last, err = w.end(s); err != nil {
		return hit{}, ending{}, err
	}
	if w.random.IntN(3) == 0 {
		// The damage hits an interrupted recovery.
		isPowerFailure, err := w.interruptOpen()
		if err != nil {
			return hit{}, ending{}, err
		}
		last = ending{isPowerFailure: last.isPowerFailure || isPowerFailure && !last.isFlushed, isFlushed: isPowerFailure}
		count.interruptedBefore.Add(1)
	}
	damage, err = w.damage()
	return damage, last, err
}

// damageAgain uses a collection that was damaged and recovered. Then the damaged file comes back, or something else is damaged, or both.
func (w *world) damageAgain(seed uint64, count *damages, o *opened, first hit) error {
	if err := w.use(o.shelf, w.random.IntN(20)); err != nil {
		return fmt.Errorf("later: %w", err)
	}
	var needed []uint64
	isFollowed := false
	for _, number := range o.shelf.DataFiles() {
		if !slices.Contains(o.shelf.DamagedFiles(), number) {
			needed = append(needed, number)
		} else if first.path == folder+"/"+datafile.Name(number) {
			isFollowed = true
		}
	}
	last, err := w.end(o.shelf)
	if err != nil {
		return err
	}
	var second hit
	// Only a file that another one follows can come back as it was. The collection does without a journal whose writes it has in another
	// one, and it goes on writing to a data file if nothing that it needs is damaged.
	isBack := first.before != nil && isFollowed && w.random.IntN(3) > 0
	if isBack {
		first.bringBack(w.disk)
		count.returned.Add(1)
	}
	if w.random.IntN(3) > 0 {
		if second, err = w.damageSecond(needed); err != nil {
			return err
		}
		// What was not confirmed can be gone.
		second.mustOpen = second.mustOpen && w.history.confirmed == w.history.done
		count.again.Add(1)
	}
	known, err := w.useDamaged(seed, count, second, last)
	if err == nil && known != nil {
		w.disk.FailReads(second.path, 0, 0)
		known.damaged = append(slices.Clone(o.damaged), second.path)
		err = w.goOn(count, known, 1)
	}
	if err != nil {
		return fmt.Errorf("the file is back: %t, and then %s in %s, %+v: %w", isBack, second.what, second.path, last, err)
	}
	return nil
}

// useDamaged opens the collection after the damage. Several programs before that can end while they do the same. It returns nil if the
// collection cannot be used any more.
func (w *world) useDamaged(seed uint64, count *damages, damage hit, last ending) (*opened, error) {
	var err error
	var reference *opened
	isInterrupted := w.random.IntN(2) == 0
	isComparable := isInterrupted
	if isInterrupted {
		count.interruptedAfter.Add(1)
		other := *w
		other.disk, other.written = w.disk.Clone(rand.New(rand.NewPCG(seed, 5))), maps.Clone(w.written)
		if reference, err = other.openDamaged(&damages{}, damage, last.isPowerFailure); err != nil {
			return nil, err
		}
		for range 1 + w.random.IntN(3) {
			isPowerFailure, err := w.interruptOpen()
			if err != nil {
				return nil, err
			}
			// If everything was on the drive with the damage, a power failure takes away only what these programs did.
			if isPowerFailure && !last.isFlushed {
				last.isPowerFailure, isComparable, damage.mustOpen = true, false, false
			}
		}
	}
	if last.isPowerFailure {
		count.powerFailures.Add(1)
	}
	known, err := w.openDamaged(count, damage, last.isPowerFailure)
	if err != nil {
		return nil, err
	}
	if isComparable {
		count.compared.Add(1)
		if (known == nil) != (reference == nil) {
			return nil, fmt.Errorf("recovery was interrupted, and the collection opens: %t. It should be %t", known != nil, reference != nil)
		}
		if known != nil {
			if err := known.known.expectSame(reference.known); err != nil {
				return nil, fmt.Errorf("recovery was interrupted: %w", err)
			}
		}
	}
	return known, nil
}

// prepare fills a collection. Only sometimes, its data file is read before the damage.
func (w *world) prepare() (*shelf.Shelf, error) {
	for remaining := w.random.IntN(3); ; remaining-- {
		s, err := w.start()
		if err != nil {
			return nil, err
		}
		if remaining < 0 {
			if w.random.IntN(2) == 0 {
				_, err = readAll(s)
			}
			return s, err
		}
		if err := w.use(s, 1+w.random.IntN(60)); err != nil {
			return nil, err
		}
		if w.random.IntN(2) == 0 {
			if err := s.Close(); err != nil {
				return nil, err
			}
		}
		w.disk.Restart()
		w.history.goOnFrom(len(w.history.states) - 1)
	}
}

// opened is a collection after damage, with what was known then.
type opened struct {
	shelf *shelf.Shelf
	known found
	// damaged are the paths of the damaged files.
	damaged []string
}

// startDamaged opens the collection after the damage. It returns nil if the collection cannot be used any more.
func (w *world) startDamaged(count *damages, damage hit) (*shelf.Shelf, error) {
	s, err := w.start()
	if errors.Is(err, shelf.ErrUnavailable) && errors.Is(err, record.ErrDamaged) && damage.isInJournal() && !damage.mustOpen {
		count.everything.Add(1)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("does not open: %w", err)
	}
	return s, nil
}

// goOnFrom lets the history begin again with the last write that counts, unless one is missing that must be there.
func (w *world) goOnFrom(count *damages, index int, damage hit, isPowerFailure bool) error {
	if earliest := w.history.earliest(isPowerFailure); index < earliest {
		if !isPowerFailure || !damage.isInJournal() {
			return fmt.Errorf("write %d is the last one, and write %d must be there", index, earliest)
		}
		// Only the journal had the last confirmed writes. This is the case that no design with one flush can notice.
		count.silent.Add(1)
	}
	last := index
	if isPowerFailure && damage.isInJournal() && index > w.history.confirmed {
		// The power failure can take a write that was not confirmed out of the middle of the journal. If the journal before that is damaged,
		// nobody can say any more that only this is missing. It can be a newer version of any document, so confirmed ones are unreadable too.
		last = w.history.damagedAt
	}
	maps.Copy(w.written, w.history.changed(w.history.damagedAt, last))
	w.history.goOnFrom(index)
	return nil
}

// openDamaged opens the collection after the damage and reads everything. It returns nil if the collection cannot be used any more.
func (w *world) openDamaged(count *damages, damage hit, isPowerFailure bool) (*opened, error) {
	s, err := w.startDamaged(count, damage)
	if s == nil || err != nil {
		return nil, err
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
	if err := w.goOnFrom(count, index, damage, isPowerFailure); err != nil {
		return nil, err
	}
	for id := range w.written {
		if known.unreadable[id] {
			return nil, fmt.Errorf("%s was written after the damage, and it is unreadable", id)
		}
	}
	return w.restoreJournaled(&opened{shelf: s, known: known})
}

// restoreJournaled returns the collection when everything can be read that a journal had when a data file was damaged. As long as only a
// journal has a document, that is unreadable. It moves to a data file before the journal goes away, and Close starts a new journal. If the
// drive was full when the collection was closed, and nobody has written since then, Close leaves the journal. Then a write must be enough.
func (w *world) restoreJournaled(o *opened) (*opened, error) {
	isLost := func(id string) bool { return o.known.unreadable[id] }
	if !slices.ContainsFunc(w.journaled, isLost) {
		return o, nil
	}
	journal := o.shelf.JournalNumber()
	if err := w.reopen(o); err != nil {
		return nil, err
	}
	readable := slices.Sorted(maps.Keys(o.known.documents))
	if slices.ContainsFunc(w.journaled, isLost) && o.shelf.JournalNumber() == journal && len(readable) > 0 {
		// The same content again changes nothing that anybody knows.
		if _, err := o.shelf.Write(readable[0], []byte(o.known.documents[readable[0]])); err != nil {
			return nil, fmt.Errorf("writing after the damage: %w", err)
		}
		if err := w.reopen(o); err != nil {
			return nil, err
		}
	}
	if index := slices.IndexFunc(w.journaled, isLost); index >= 0 {
		return nil, fmt.Errorf("%s was in a journal when a data file was damaged, and it is unreadable", w.journaled[index])
	}
	return o, nil
}

// reopen closes the collection, opens it again and reads everything.
func (w *world) reopen(o *opened) (err error) {
	if err := o.shelf.Close(); err != nil {
		return fmt.Errorf("closing after the damage: %w", err)
	}
	w.disk.Restart()
	if o.shelf, err = w.start(); err != nil {
		return fmt.Errorf("does not open after closing: %w", err)
	}
	o.known, err = readAll(o.shelf)
	return err
}

// goOn uses the collection with new journals and crashes. What was known must stay known.
func (w *world) goOn(count *damages, o *opened, times int) error {
	for range times {
		if w.random.IntN(3) == 0 {
			w.disk.StopAfter(w.random.IntN(200))
		}
		if err := w.use(o.shelf, w.random.IntN(40)); err != nil {
			return fmt.Errorf("later: %w", err)
		}
		if w.random.IntN(2) == 0 {
			if err := w.repair(count, o); err != nil {
				return fmt.Errorf("repairing: %w", err)
			}
		}
		w.history.observe(o.shelf)
		isPowerFailure := w.random.IntN(2) == 0
		if w.random.IntN(3) == 0 && o.shelf.Close() == nil {
			w.history.confirmed = w.history.done
		}
		w.interrupt(isPowerFailure)
		var err error
		if o.shelf, err = w.start(); err != nil {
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
		if err := w.checkFiles(o.shelf, o.damaged...); err != nil {
			return fmt.Errorf("later: %w", err)
		}
		// Everything that was written since then is known too.
		for id := range w.history.changed(0, index) {
			if later.unreadable[id] {
				return fmt.Errorf("%s was written, but it is unreadable", id)
			}
		}
		w.history.goOnFrom(index)
		o.known = later
	}
	return nil
}

// repair does what a live backup does: it stores everything again that the user knows and that cannot be read, and settles the damage. From then
// on, every document must be readable. The program can be stopped at any time meanwhile, and the user can go on.
func (w *world) repair(count *damages, o *opened) error {
	var damagedParts []*shelf.DamageError
	readable := map[string]bool{}
	for document, err := range o.shelf.After(0, "") {
		var damage *shelf.DamageError
		switch {
		case err == nil:
			readable[document.ID] = true
		case !errors.As(err, &damage):
			if errors.Is(err, simulated.ErrStopped) {
				return nil
			}
			return err
		case damage.ID == "":
			damagedParts = append(damagedParts, damage)
		}
	}
	for number := range documentCount {
		id := documentID(number)
		if readable[id] {
			continue
		}
		data, exists := w.history.last()[id]
		var err error
		if exists {
			err = o.shelf.Store(shelf.Document{ID: id, Data: []byte(data)})
		} else if err = o.shelf.Delete(id); errors.Is(err, shelf.ErrNotFound) {
			err = nil
		}
		if isExpected(err) {
			return nil // The next comparison would try again.
		}
		if err != nil {
			return err
		}
		if w.random.IntN(8) == 0 {
			if err := w.use(o.shelf, 1+w.random.IntN(3)); err != nil {
				return err
			}
		}
	}
	for _, damage := range damagedParts {
		switch err := o.shelf.Settle(damage); {
		case isExpected(err) || errors.Is(err, shelf.ErrUnreadable):
			count.unsettled.Add(1)
		case err != nil:
			return err
		default:
			count.settled.Add(1)
			w.history.observe(o.shelf)
			for number := range documentCount {
				if id := documentID(number); damage.First <= part.Hash(id) && part.Hash(id) <= damage.Last {
					delete(o.known.unreadable, id)
				}
			}
		}
	}
	return nil
}

// changed returns the documents that were written or deleted after one write and up to another.
func (h *history) changed(from, to int) map[string]bool {
	ids := map[string]bool{}
	for number := from; number < to; number++ {
		before, after := h.states[number], h.states[number+1]
		for document := range documentCount {
			if id := documentID(document); before[id] != after[id] {
				ids[id] = true
			}
		}
	}
	return ids
}
