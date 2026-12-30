package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file are about data files that are damaged before a write, and nobody has noticed it. Then only the journal has that
// write, whatever happens until somebody reads the file.

// writeToDamaged returns a collection with two data files. An old record of the first one is damaged, and mine is a document in it that was
// confirmed after that. Other belongs to the second file.
func writeToDamaged(t *testing.T) (d *simulated.Disk, s *shelf.Shelf, mine, other string) {
	t.Helper()
	d = newDisk(t)
	s = open(t, d, splitting())
	split(t, s, 2)
	check(t, s.Close())
	s = open(t, d, renewing())
	numbers := s.DataFiles()
	mine, other = idsIn(s.Parts()[numbers[0]], 1)[0], idsIn(s.Parts()[numbers[1]], 1)[0]
	damageRecord(t, d, folder+"/"+datafile.Name(numbers[0]), 0)
	write(t, s, mine, "confirmed")
	check(t, s.Flush())
	return d, s, mine, other
}

// expectConfirmed lets two new journals start because of writes to the other file, and expects that the document is still there.
func expectConfirmed(t *testing.T, when string, s *shelf.Shelf, mine, other string) {
	t.Helper()
	for range 2 {
		before := s.JournalNumber()
		for number := 0; s.JournalNumber() == before; number++ {
			write(t, s, other, fmt.Sprint(number))
			check(t, s.Maintain())
		}
	}
	if got := state(t, s, mine); got != "confirmed" {
		t.Errorf("%s: the confirmed document is %s", when, got)
	}
}

func TestUnreadFileAfterKill(t *testing.T) {
	d, s, mine, other := writeToDamaged(t)
	for range 3 { // Each recovery copies the write into another journal.
		d.Restart()
		s = open(t, d, renewing())
	}
	expectConfirmed(t, "after three kills", s, mine, other)
}

// Close leaves the changes in the journal if it cannot start a new one.
func TestUnreadFileAfterClosing(t *testing.T) {
	d, s, mine, other := writeToDamaged(t)
	check(t, s.CloseWithJournal())
	s = open(t, d, renewing())
	expectConfirmed(t, "after closing", s, mine, other)
}

// With each amount of free space, a new journal gets as far as it can. Then the program is closed or killed.
func TestUnreadFileOnFullDrive(t *testing.T) {
	t.Parallel()
	each := func(t *testing.T, isClosed bool) {
		failed, finished := 0, 0
		for space := int64(0); space < 40_000 && !t.Failed(); space += 250 {
			d, s, mine, other := writeToDamaged(t)
			for number := 0; !s.IsJournalFull(); number++ {
				write(t, s, mine, "confirmed")
			}
			d.SetSpace(used(t, d) + space)
			var err error
			if isClosed {
				err = s.Close()
			} else {
				err = s.Maintain()
			}
			if errors.Is(err, syscall.ENOSPC) {
				failed++
			} else if check(t, err); true {
				finished++
			}
			d.SetSpace(-1)
			d.Restart()
			s = open(t, d, renewing())
			expectConfirmed(t, fmt.Sprintf("with %d bytes, closed %t", space, isClosed), s, mine, other)
		}
		if !t.Failed() && (failed < 20 || finished < 20) {
			t.Errorf("%d times there was not enough space, and %d times there was", failed, finished)
		}
	}
	t.Run("closed", func(t *testing.T) { each(t, true) })
	t.Run("killed", func(t *testing.T) { each(t, false) })
}

// A new data file has copies of writes that are in the journal, so it is read before it takes the place of another one. If that fails, it
// is not the other file that is damaged.
func TestNewFileIsRead(t *testing.T) {
	for name, damage := range map[string]func(d *simulated.Disk, path string){
		"a record":         func(d *simulated.Disk, path string) { damageRecord(t, d, path, 0) },
		"only the content": func(d *simulated.Disk, path string) { damageBody(t, d, path, "content") },
	} {
		d := newDisk(t)
		hook := &flushHook{Disk: d}
		s := open(t, hook, splitting())
		want := map[string]string{}
		for number := range 5 {
			want[fmt.Sprint(number)] = "content"
			write(t, s, fmt.Sprint(number), "content")
		}
		hook.flushed = func(path string) error {
			if strings.HasSuffix(path, datafile.Suffix) && !strings.HasSuffix(path, datafile.Name(1)) {
				hook.flushed = nil
				damage(d, path)
			}
			return nil
		}
		if err := s.Maintain(); err == nil || errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("%s: Maintain returned %v, want an error, and the collection can still be changed", name, err)
		}
		if numbers := s.DataFiles(); len(numbers) != 1 || numbers[0] != 1 || len(s.DamagedFiles()) > 0 {
			t.Errorf("%s: the data files are %v, and %v are damaged, want only file 1", name, numbers, s.DamagedFiles())
		}
		write(t, s, "0", "content")
		if maintain(t, s); len(s.Parts()) != 2 {
			t.Errorf("%s: the file was not split later: %v", name, s.Parts())
		}
		expect(t, s, want)
	}
}

// The program goes on with a file that was deleted while it was open, as if it was still there. The next one does not find it.
func TestDeletedFileThatIsOpen(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "old", "1")
	d.SetContent(files(t, d, datafile.Suffix)[0], nil)
	write(t, s, "mine", "confirmed")
	expectConfirmed(t, "while the file is open", s, "mine", "other")
	d.Restart()
	if got := state(t, open(t, d, renewing()), "mine"); got != "confirmed" {
		t.Errorf("for the next program, the confirmed document is %s", got)
	}
}

// A file is split or cleaned while a part of it cannot be read. The new files get the documents in this part from the journal if that has
// them, and only the others become unreadable.
func TestNewFilesGetWritesFromTheJournal(t *testing.T) {
	for name, settings := range map[string]shelf.Settings{"cleaned": cleaning(), "split": splitting()} {
		d := newDisk(t)
		s := open(t, d, settings)
		write(t, s, "old", "1")
		check(t, s.Close())
		s = open(t, d, settings)
		want := map[string]string{"old": "unreadable", "mine": "confirmed"}
		expectStates(t, s, map[string]string{"old": "1"}) // The index is in memory now.
		d.FailReads(files(t, d, datafile.Suffix)[0], 0, 4096)
		write(t, s, "mine", "confirmed")
		for number := range 8 {
			id := "other"
			if name == "split" {
				id = fmt.Sprint("other ", number)
			}
			write(t, s, id, fmt.Sprint(number))
			want[id] = fmt.Sprint(number)
		}
		if gone := maintain(t, s); len(gone) != 1 {
			t.Fatalf("%s: the files %v were replaced, want one", name, gone)
		}
		expectStates(t, s, want)
		d.Restart()
		expectStates(t, open(t, d, settings), want)
	}
}

// damagedWrite returns a collection with a document that only the data file has, and with a confirmed one that is damaged there. The journal
// has that one too.
func damagedWrite(t *testing.T) (*simulated.Disk, *shelf.Shelf) {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "old", "1")
	check(t, s.Close())
	s = open(t, d, renewing())
	write(t, s, "mine", "confirmed")
	check(t, s.Flush())
	damageBody(t, d, files(t, d, datafile.Suffix)[0], "confirmed")
	return d, s
}

// Only the content of a document is damaged, and all other records can still be found. The journal has the last copy.
func TestDamagedDocumentIsTakenFromTheJournal(t *testing.T) {
	for name, next := range map[string]func(d *simulated.Disk, s *shelf.Shelf) *shelf.Shelf{
		"in use": func(_ *simulated.Disk, s *shelf.Shelf) *shelf.Shelf { return s },
		"killed": func(d *simulated.Disk, _ *shelf.Shelf) *shelf.Shelf {
			d.Restart()
			s := open(t, d, renewing())
			// The recovery wrote the document again, and that is damaged too.
			damageBody(t, d, files(t, d, datafile.Suffix)[0], "confirmed")
			return s
		},
		"closed without space": func(d *simulated.Disk, s *shelf.Shelf) *shelf.Shelf {
			check(t, s.CloseWithJournal())
			return open(t, d, renewing())
		},
		// The list of the files is there, and the record behind it is not that says that everything was flushed.
		"killed while closing": func(d *simulated.Disk, s *shelf.Shelf) *shelf.Shelf {
			check(t, s.CloseWithJournal())
			path := files(t, d, ".journal")[0]
			ends := recordEnds(d.Content(path))
			d.SetContent(path, d.Content(path)[:ends[len(ends)-1]])
			return open(t, d, renewing())
		},
	} {
		d, s := damagedWrite(t)
		s = next(d, s)
		expectConfirmed(t, name, s, "mine", "other")
		if got := state(t, s, "old"); got != "1" || len(s.DamagedFiles()) > 0 {
			t.Errorf("%s: the old document is %s, and %v are damaged", name, got, s.DamagedFiles())
		}
	}
}

// Somebody writes while a new journal is on its way and the data file is flushed. Only the new journal has that write, so its content must be
// read before the next one takes its place.
func TestDamagedWriteDuringNewJournal(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, renewing())
	for number := 0; !s.IsJournalFull(); number++ {
		write(t, s, "other", fmt.Sprint(number))
	}
	hook.before = func(path string) error {
		if strings.HasSuffix(path, datafile.Suffix) {
			hook.before = nil
			write(t, s, "mine", "confirmed")
		}
		return nil
	}
	check(t, s.Maintain())
	check(t, s.Flush())
	damageBody(t, d, files(t, d, datafile.Suffix)[0], "confirmed")
	expectConfirmed(t, "written meanwhile", s, "mine", "other")
}

// The file with the damaged document follows another damaged file. The next one must know of that too, or the documents that were lost
// before would look as if they had never been there.
func TestDamagedDocumentInFollower(t *testing.T) {
	d, s, mine, other := writeToDamaged(t)
	expectConfirmed(t, "after the first damage", s, mine, other)
	write(t, s, mine, "confirmed")
	check(t, s.Flush())
	var lost string
	for number, one := range s.Parts() {
		if ids := idsIn(one, 2); ids[0] == mine {
			lost = ids[1]
			damageBody(t, d, folder+"/"+datafile.Name(number), "confirmed")
		}
	}
	files, damaged := s.DataFiles(), s.DamagedFiles()
	if got := state(t, s, lost); got != "unreadable" {
		t.Fatalf("after the first damage, a document that was lost is %s", got)
	}
	expectConfirmed(t, "after the second damage", s, mine, other)
	if slices.Equal(s.DataFiles(), files) {
		t.Error("no other file took the place of the damaged one")
	}
	if got, after := state(t, s, lost), s.DamagedFiles(); got != "unreadable" || !slices.Equal(after, damaged) {
		t.Errorf("after the second damage, a document that was lost is %s, and the damaged files are %v, want %v", got, after, damaged)
	}
}

// The content of a document is damaged in the data file, and so is a later write in the journal. The writes before that gap in the journal can
// be old versions, but the damaged record has the number of the right one.
func TestDamagedDocumentBeforeGapInJournal(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "old", "1")
	check(t, s.Close())
	s = open(t, d, renewing())
	write(t, s, "mine", "older")
	write(t, s, "mine", "confirmed")
	write(t, s, "pear", "unrelated")
	check(t, s.Flush())
	damageBody(t, d, files(t, d, datafile.Suffix)[0], "confirmed")
	damageBody(t, d, files(t, d, journal.Suffix)[0], "unrelated")
	expectConfirmed(t, "with a gap in the journal", s, "mine", "other")
	expectStates(t, s, map[string]string{"old": "1", "pear": "unrelated"})
}

// There was no space to repair a data file, and then it could be read again. The next time that there is little space, that error is no longer
// true. Somebody noticed that either because of a new journal, or because a reader did not find the file for a moment.
func TestOldErrorAboutSpaceIsForgotten(t *testing.T) {
	const left = 50_000 // is enough for a journal, and not for another data file.
	for _, isReader := range []bool{false, true} {
		d := newDisk(t)
		hook := &awayHook{Disk: d}
		settings := renewing()
		settings.Budget = shelf.NewBudget(0, 1)
		s := open(t, hook, settings)
		write(t, s, "old", strings.Repeat("x", 2*left))
		check(t, s.Close())
		s = open(t, hook, settings)
		other := neighbour(t, hook, settings)
		fill := func() {
			for number := 0; !s.IsJournalFull(); number++ {
				write(t, s, "other", fmt.Sprint(number))
			}
		}
		leave := func(space int64) {
			const large = 1 << 40
			d.SetSpace(large)
			free, err := d.Free(folder)
			check(t, err)
			d.SetSpace(large - free + space)
		}
		write(t, s, "mine", "confirmed")
		path := files(t, d, datafile.Suffix)[0]
		place := bytes.LastIndex(d.Content(path), []byte("confirmed"))
		damageBody(t, d, path, "confirmed")
		fill()
		leave(left)
		if err := s.Maintain(); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("Maintain returned %v, want that there is no space", err)
		}
		content := d.Content(path)
		content[place]--
		d.SetContent(path, content)
		d.SetSpace(-1)
		if isReader {
			expectStates(t, other, map[string]string{"old": "1"}) // This closes the file.
			count := 0
			hook.opening = func(opened string) bool { return opened == path && isNext(&count, 1) }
			expectStates(t, s, map[string]string{"mine": "confirmed"})
			if count < 2 {
				t.Errorf("the file was opened %d times, want another time after it was away", count)
			}
		} else {
			check(t, s.Maintain())
			fill()
		}
		leave(left / 2)
		if err := s.Maintain(); err != nil {
			t.Errorf("because of a reader %t: Maintain returned %v although the file can be read", isReader, err)
		}
	}
}

// Nobody may ever get the content of another document, whatever happened to the files.
func TestSavedWriteIsOfTheSameDocument(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	saved := record.Record{Kind: record.Document, Number: 7, ID: "apple", Time: now, Body: []byte("1")}
	for name, test := range map[string]struct {
		id     string
		time   time.Time
		isSame bool
	}{
		"the same write":             {"apple", now, true},
		"the time cannot be read":    {"apple", time.Time{}, true},
		"another document":           {"pear", now, false},
		"another write of that name": {"apple", now.Add(time.Second), false},
	} {
		damaged := record.Record{Kind: record.Document, Number: 7, ID: test.id, Time: test.time}
		if found, isKnown := shelf.SavedWrite(saved, damaged); isKnown != test.isSame || isKnown && string(found.Body) != "1" {
			t.Errorf("%s: found %v, %t", name, found, isKnown)
		}
	}
}

// Nothing has another copy of a document that was damaged long ago. That must not stop new journals, and all others stay readable.
func TestDamageWithoutAnotherCopyStopsNothing(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "old", "1")
	write(t, s, "lost", "damaged")
	check(t, s.Close())
	damageBody(t, d, files(t, d, datafile.Suffix)[0], "damaged")
	s = open(t, d, renewing())
	write(t, s, "mine", "confirmed")
	d.Restart() // From now on, the program does not know which parts of the file were read.
	s = open(t, d, renewing())
	before := s.DataFiles()
	expectConfirmed(t, "with an old damage", s, "mine", "other")
	expectStates(t, s, map[string]string{"old": "1", "lost": "unreadable"})
	if after := s.DataFiles(); len(after) != 1 || after[0] != before[0] {
		t.Errorf("the data files are %v, want %v, because a new one would have nothing more", after, before)
	}
}

// While there is no space for a new data file, the journal with the last copy stays.
func TestDamagedDocumentOnFullDrive(t *testing.T) {
	failed, finished := 0, 0
	for space := int64(0); space < 40_000 && !t.Failed(); space += 250 {
		d, s := damagedWrite(t)
		for number := 0; !s.IsJournalFull(); number++ {
			write(t, s, "other", fmt.Sprint(number))
		}
		d.SetSpace(used(t, d) + space)
		isKnown := false
		for range 2 {
			before := bytesRead(t, d)
			if err := s.Maintain(); errors.Is(err, syscall.ENOSPC) {
				if count := bytesRead(t, d) - before; isKnown && count > 0 {
					t.Errorf("with %d bytes, %d were read again although there was no space the first time", space, count)
				}
				isKnown = true
				failed++
			} else if check(t, err); true {
				finished++
			}
		}
		d.SetSpace(-1)
		d.Restart()
		s = open(t, d, renewing())
		expectConfirmed(t, fmt.Sprintf("with %d bytes", space), s, "mine", "other")
		expectStates(t, s, map[string]string{"old": "1"})
	}
	if !t.Failed() && (failed < 20 || finished < 20) {
		t.Errorf("%d times there was not enough space, and %d times there was", failed, finished)
	}
}
