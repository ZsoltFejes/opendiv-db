package shelf_test

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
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
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, splitting())
	want := map[string]string{}
	for number := range 5 {
		want[fmt.Sprint(number)] = "1"
		write(t, s, fmt.Sprint(number), "1")
	}
	hook.flushed = func(path string) error {
		if strings.HasSuffix(path, datafile.Suffix) && !strings.HasSuffix(path, datafile.Name(1)) {
			hook.flushed = nil
			damageRecord(t, d, path, 0)
		}
		return nil
	}
	if err := s.Maintain(); err == nil || errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Maintain returned %v, want an error, and the collection can still be changed", err)
	}
	if numbers := s.DataFiles(); len(numbers) != 1 || numbers[0] != 1 || len(s.DamagedFiles()) > 0 {
		t.Errorf("the data files are %v, and %v are damaged, want only file 1", numbers, s.DamagedFiles())
	}
	write(t, s, "0", "1")
	if maintain(t, s); len(s.Parts()) != 2 {
		t.Errorf("the file was not split later: %v", s.Parts())
	}
	expect(t, s, want)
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
