package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file are sequences that broke a design or a prototype of the storage.

// What is written while a flush runs is not known to be on the drive when the flush ends.
func TestWritesDuringFlushAreNotProven(t *testing.T) {
	hook := &flushHook{Disk: newDisk(t)}
	s := open(t, hook, plain())
	write(t, s, "before", "1")
	hook.before = func(path string) error {
		hook.before = nil
		write(t, s, "during", "1")
		return nil
	}
	check(t, s.Flush())
	write(t, s, "after", "1")
	numbers := map[string]record.Record{}
	for _, r := range journalRecords(t, hook.Disk) {
		numbers[r.ID] = r
	}
	if before, during, after := numbers["before"], numbers["during"], numbers["after"]; after.Proven != before.Number || during.Number != before.Number+1 {
		t.Errorf("write %d says that %d was flushed, want %d", after.Number, after.Proven, before.Number)
	}
}

// Somebody else can have deleted the document, but that may not be on the drive yet.
func TestSecondDeleteWaitsForTheFirst(t *testing.T) {
	hook := &flushHook{Disk: newDisk(t)}
	s := open(t, hook, flushing())
	write(t, s, "apple", "1")
	var flushed atomic.Bool
	second := make(chan error, 1)
	hook.before = func(string) error {
		hook.before = func(string) error { return nil }
		go func() {
			err := s.Delete("apple")
			if !flushed.Load() {
				err = errors.New("it did not wait")
			}
			second <- err
		}()
		time.Sleep(50 * time.Millisecond) // time to do it wrong
		flushed.Store(true)
		return nil
	}
	check(t, s.Delete("apple"))
	if err := <-second; !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("the second Delete returned %v, want ErrNotFound", err)
	}
}

func TestFailedWriteChangesNothing(t *testing.T) {
	d := newDisk(t)
	var announced int
	settings := plain()
	settings.Changed = func(string) { announced++ }
	s := open(t, d, settings)
	write(t, s, "apple", "1")
	journalPath, dataPath := files(t, d, ".journal")[0], files(t, d, ".data")[0]
	before := [2]int{len(d.Content(journalPath)), len(d.Content(dataPath))}
	large := `"` + strings.Repeat("x", 1000) + `"`
	// There is space for nothing, for a part of the data file, and for the data file but not for the journal.
	for _, space := range []int64{0, 500, 1500} {
		d.SetSpace(int64(before[0]+before[1]) + space)
		if _, err := s.Write("apple", []byte(large)); !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("with %d bytes left, Write returned %v, want ENOSPC", space, err)
		}
		if after := [2]int{len(d.Content(journalPath)), len(d.Content(dataPath))}; after != before {
			t.Errorf("with %d bytes left, the files have %v bytes, want %v", space, after, before)
		}
	}
	d.SetSpace(-1)
	if got := contents(t, s); !maps.Equal(got, map[string]string{"apple": "1"}) || announced != 1 {
		t.Errorf("the collection has %v after %d notices", got, announced)
	}
	write(t, s, "pear", "2")
	check(t, s.Close())
	if got := contents(t, open(t, d, plain())); !maps.Equal(got, map[string]string{"apple": "1", "pear": "2"}) {
		t.Errorf("after opening it again, the collection has %v", got)
	}
}

func TestFailedFlushRefusesChanges(t *testing.T) {
	hook := &flushHook{Disk: newDisk(t)}
	s := open(t, hook, flushing())
	write(t, s, "apple", "1")
	hook.before = func(string) error { return errTest }
	if _, err := s.Write("apple", []byte("2")); !errors.Is(err, errTest) || !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Write returned %v, want the error of the drive and ErrUnavailable", err)
	}
	hook.before = nil // Another flush would succeed, but it proves nothing.
	for name, change := range map[string]func() error{
		"Write":             func() error { _, err := s.Write("pear", []byte("1")); return err },
		"Store":             func() error { _, err := s.Store(shelf.Document{ID: "pear", Data: []byte("1")}); return err },
		"Delete":            func() error { return s.Delete("apple") },
		"Delete of nothing": func() error { return s.Delete("plum") },
		"Flush":             s.Flush,
	} {
		if err := change(); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("%s returned %v, want ErrUnavailable", name, err)
		}
	}
	if _, err := s.Read("apple"); err != nil {
		t.Errorf("Read returned %v", err)
	}
	if err := s.Close(); !errors.Is(err, errTest) {
		t.Errorf("Close returned %v, want the error of the drive", err)
	}
}

// Writing to open files goes on without an error after their folder was removed or another volume took its place.
func TestRemovedFolderConfirmsNothing(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, s *flushHook){
		"moved away": func(t *testing.T, h *flushHook) { check(t, h.Rename(folder, "db/Old")) },
		"replaced": func(t *testing.T, h *flushHook) {
			check(t, h.Rename(folder, "db/Old"))
			check(t, h.CreateFolder(folder))
			check(t, open(t, h, plain()).Close())
		},
	} {
		t.Run(name, func(t *testing.T) {
			hook := &flushHook{Disk: newDisk(t)}
			s := open(t, hook, flushing())
			write(t, s, "apple", "1")
			change(t, hook)
			if _, err := s.Write("apple", []byte("2")); !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("Write returned %v, want ErrUnavailable", err)
			}
		})
	}
}

// expect compares all documents.
func expect(t testing.TB, s *shelf.Shelf, want map[string]string) {
	t.Helper()
	if got := contents(t, s); !maps.Equal(got, want) {
		t.Fatalf("the collection has %v, want %v", got, want)
	}
}

// If the failed write had used up its number, the next one would have a gap before it, and recovery would end there.
func TestFailedWriteUsesNoNumber(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "before", "1")
	d.SetSpace(0)
	if _, err := s.Write("failed", []byte("1")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Write returned %v, want ENOSPC", err)
	}
	d.SetSpace(-1)
	write(t, s, "after", "1")
	d.Restart()
	expect(t, open(t, d, plain()), map[string]string{"before": "1", "after": "1"})
}

// The files are cut back after a failed write. If only the cut got lost, the failed write would be there again.
func TestFailedWriteDoesNotReturnAfterPowerFailure(t *testing.T) {
	for seed := range uint64(1000) {
		d := diskOf(t, seed)
		hook := &flushHook{Disk: d}
		s := open(t, hook, plain())
		write(t, s, "before", "1")
		check(t, s.Flush())
		// Everything is written, but the drive reports an error.
		failing := []string{".data", ".journal"}[seed%2]
		hook.after = func(path string) error {
			if strings.HasSuffix(path, failing) {
				return errTest
			}
			return nil
		}
		if _, err := s.Write("failed", []byte("1")); !errors.Is(err, errTest) || errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("Write returned %v, want only the error of the drive", err)
		}
		hook.after = nil
		write(t, s, "later", "1")
		write(t, s, "last", "1")
		d.FailPower()
		got := contents(t, open(t, d, plain()))
		if got["before"] != "1" || got["failed"] != "" || got["last"] != "" && got["later"] == "" {
			t.Fatalf("seed %d: the collection has %v", seed, got)
		}
	}
}

// A power failure at any time while a collection is created must not leave a journal without the data file that it names.
func TestJournalNeverNamesUnflushedFile(t *testing.T) {
	interruptCreation(t, func(d *simulated.Disk) { d.FailPower() })
}

// Files of an interrupted creation look like a collection that lost something.
func TestInterruptedCreationIsNoDamage(t *testing.T) {
	interruptCreation(t, func(d *simulated.Disk) { d.Restart() })
}

// interruptCreation stops the program at each operation that creates a collection. The next one must be able to use it.
func interruptCreation(t *testing.T, interrupt func(d *simulated.Disk)) {
	for seed := range uint64(20) {
		for operation, isComplete := 0, false; !isComplete; operation++ {
			d := diskOf(t, seed)
			d.StopAfter(operation)
			_, err := shelf.Open(d, folder, plain())
			isComplete = err == nil
			interrupt(d)
			s, err := shelf.Open(d, folder, flushing())
			if err != nil {
				t.Fatalf("seed %d: interrupted at operation %d, the collection does not open: %v", seed, operation, err)
			}
			expect(t, s, map[string]string{})
			if damaged := files(t, d, ".damaged"); len(damaged) > 0 {
				t.Fatalf("seed %d: interrupted at operation %d, there are damaged files: %v", seed, operation, damaged)
			}
			write(t, s, "apple", "1")
			d.FailPower()
			expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
		}
	}
}

// The drive is too full to create a collection, and the power fails during the next attempt. The collection never had a document, so
// nothing can be damaged.
func TestSecondCreationAfterPowerFailure(t *testing.T) {
	t.Parallel()
	for space, isEnough := 0, false; !isEnough; space += 512 {
		first := newDisk(t)
		first.SetSpace(int64(space))
		_, err := shelf.Open(first, folder, plain())
		first.SetSpace(-1)
		first.Restart()
		isEnough = err == nil
		for operation, isComplete := 0, false; !isComplete; operation++ {
			for seed := range uint64(10) {
				d := first.Clone(rand.New(rand.NewPCG(seed, uint64(operation))))
				d.StopAfter(operation)
				_, err := shelf.Open(d, folder, plain())
				isComplete = err == nil
				d.FailPower()
				s := open(t, d, plain())
				if known, err := readAll(s); err != nil || known.isDamaged || len(known.documents) > 0 {
					t.Fatalf("with space for %d bytes at first, and stopped at operation %d with seed %d: damaged %t, documents %v, %v",
						space, operation, seed, known.isDamaged, known.documents, err)
				}
			}
		}
	}
}

// The files, their names, the folder of the collection and its name must all be on the drive.
func TestFirstWriteSurvivesWithItsFolders(t *testing.T) {
	for seed := range uint64(100) {
		d := diskOf(t, seed)
		write(t, open(t, d, flushing()), "apple", "1")
		d.FailPower()
		if _, err := d.Entries(folder); err != nil {
			t.Fatalf("seed %d: the folder of the collection: %v", seed, err)
		}
		expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
	}
}

// failFlush makes a flush of the journal fail.
func failFlush(t *testing.T, d *simulated.Disk, s *shelf.Shelf) {
	t.Helper()
	d.SetFailures(1)
	defer d.SetFailures(0)
	if err := s.Flush(); !errors.Is(err, simulated.ErrFailed) || !errors.Is(err, shelf.ErrUnavailable) {
		t.Fatalf("Flush returned %v, want the error of the drive and ErrUnavailable", err)
	}
}

func TestFailedFlushStopsChanges(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "confirmed", "1")
	check(t, s.Flush())
	write(t, s, "apple", "1")
	failFlush(t, d, s)
	// The drive works again, but another flush would not write what the failed one forgot.
	if _, err := s.Write("pear", []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Write returned %v, want ErrUnavailable", err)
	}
	expect(t, s, map[string]string{"confirmed": "1", "apple": "1"})
	d.Restart()
	expect(t, open(t, d, plain()), map[string]string{"confirmed": "1", "apple": "1"})
}

// The next program can read what the failed flush did not write, so it looks as if it was on the drive.
func TestKilledProgramIsRecovered(t *testing.T) {
	for seed := range uint64(200) {
		d := diskOf(t, seed)
		s := open(t, d, plain())
		write(t, s, "first", "1")
		check(t, s.Flush())
		write(t, s, "second", "1")
		failFlush(t, d, s)
		d.Restart()
		s = open(t, d, flushing())
		write(t, s, "third", "1")
		d.FailPower()
		expect(t, open(t, d, plain()), map[string]string{"first": "1", "second": "1", "third": "1"})
	}
}

// The same with the flushes of Close, after which the journal can look complete.
func TestKilledWhileClosingIsRecovered(t *testing.T) {
	for seed := range uint64(50) {
		for failing, isClosed := 0, false; !isClosed; failing++ {
			d := diskOf(t, seed)
			hook := &flushHook{Disk: d}
			s := open(t, hook, plain())
			write(t, s, "first", "1")
			flushes := 0
			hook.before = func(string) error {
				if flushes++; flushes == failing+1 {
					d.SetFailures(1)
				}
				return nil
			}
			isClosed = s.Close() == nil
			d.SetFailures(0)
			d.Restart()
			s = open(t, d, flushing())
			write(t, s, "second", "1")
			d.FailPower()
			expect(t, open(t, d, plain()), map[string]string{"first": "1", "second": "1"})
		}
	}
}

func TestRecoveryReadsOnlyTheEndOfDataFiles(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	for number := range 100 {
		write(t, s, fmt.Sprint(number), strings.Repeat("1", 1000))
	}
	check(t, s.CloseWithJournal())
	path := files(t, d, ".data")[0]
	flushed := len(d.Content(path))
	s = open(t, d, plain())
	write(t, s, "last", "1")
	d.Restart()
	written := len(d.Content(path)) - flushed
	before := d.BytesRead(path)
	s = open(t, d, plain())
	if read := d.BytesRead(path) - before; read > int64(written+4*record.HeaderSize) { // It is opened four times.
		t.Errorf("recovery read %d bytes of a data file of which %d were not flushed", read, written)
	}
	if got := contents(t, s); len(got) != 101 {
		t.Errorf("the collection has %d documents, want 101", len(got))
	}
}

// Only the journal has a replacement. If a later write into another data file could be confirmed without saying that the replacement was
// on the drive, the journal could be cut before both, and nothing would show that they are missing.
func TestLaterWritesKnowOfTheReplacement(t *testing.T) {
	d, created := manyFiles(t, 1, func(uint64) []record.Record { return nil })
	check(t, created.Close())
	hook := &flushHook{Disk: d}
	s := open(t, hook, plain())
	check(t, s.Flush())
	journalPath := files(t, d, ".journal")[0]
	before := len(d.Content(journalPath))
	id := idsIn(part.Part{Depth: 5, Prefix: 1}, 1)[0] // The first of the 32 files is replaced.
	written := make(chan error, 1)
	hook.before = func(path string) error {
		if path != journalPath {
			return nil
		}
		hook.before = nil
		isDone := make(chan struct{})
		go func() {
			_, err := s.Write(id, []byte("confirmed"))
			close(isDone)
			written <- err
		}()
		select {
		case <-isDone:
		case <-time.After(50 * time.Millisecond): // time to do it wrong
		}
		return nil
	}
	d.SetContent(files(t, d, ".data")[0], nil)
	check(t, s.Follow()())
	check(t, <-written)
	check(t, s.Flush())
	d.Restart()
	d.SetContent(journalPath, d.Content(journalPath)[:before])
	s, err := shelf.Open(d, folder, plain())
	if err != nil {
		if !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("Open returned %v, want ErrUnavailable", err)
		}
		return
	}
	if got := state(t, s, id); got != "confirmed" {
		t.Errorf("the confirmed document is %s", got)
	}
}

// A program can end when it has started a new journal and not removed the old one yet. Recovery makes one of both, so it still needs a file
// that was replaced during the old one.
func TestReplacedFileStaysWithEarlierJournal(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	want := map[string]string{}
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
		want[fmt.Sprint(number)] = "1"
	}
	maintain(t, s)
	check(t, s.CloseWithJournal())
	earlier := files(t, d, ".journal")[0]
	content := d.Content(earlier)
	startJournal(t, d)
	d.SetContent(earlier, content)
	s = open(t, d, splitting())
	expect(t, s, want)
	left := files(t, d, "0000000001.data")
	if len(s.Parts()) != 2 || !slices.Equal(s.ReplacedFiles(), []uint64{1}) || len(left) != 1 || len(files(t, d, ".damaged")) > 0 {
		t.Errorf("the files %v are used, %v are kept, and there are %v", s.Parts(), s.ReplacedFiles(), files(t, d, ""))
	}
}

// afterReplacements returns a killed collection whose first data file was split, and then one of the new files was cleaned. Most of its
// writes are in no current data file, because newer ones or deletions followed them.
func afterReplacements(t testing.TB, d *simulated.Disk) (s *shelf.Shelf, want map[string]string) {
	t.Helper()
	first, second := part.Part{}.Halves()
	ids := append(idsIn(first, 3), idsIn(second, 3)...)
	s = open(t, d, plain())
	want = map[string]string{}
	for _, id := range ids {
		write(t, s, id, "1")
		write(t, s, id, "2")
		want[id] = "2"
	}
	check(t, s.Delete(ids[5]))
	want[ids[5]] = "missing"
	check(t, s.CloseWithJournal())
	s = open(t, d, shelf.Settings{Keys: plain().Keys, Limits: shelf.Limits{Documents: 4, Bytes: 1 << 20, OldBytes: 100}})
	if maintain(t, s); len(s.Parts()) != 2 {
		t.Fatalf("there are the files %v, want 2", s.Parts())
	}
	for number := range 5 {
		write(t, s, ids[1], fmt.Sprint("later ", number))
	}
	want[ids[1]] = "later 4"
	check(t, s.Delete(ids[2]))
	want[ids[2]] = "missing"
	if gone := maintain(t, s); len(gone) != 1 || len(s.Parts()) != 2 {
		t.Fatalf("the files %v were replaced, and there are %v, want one that was cleaned", gone, s.Parts())
	}
	write(t, s, ids[3], "last")
	want[ids[3]] = "last"
	check(t, s.Flush())
	return s, want
}

// interruptedAfterReplacements interrupts recovery at each operation, once or twice in a row.
func interruptedAfterReplacements(
	t *testing.T, rounds int, isTwice bool, visit func(t *testing.T, d *simulated.Disk, s *shelf.Shelf, want map[string]string),
) {
	t.Parallel()
	_, want := afterReplacements(t, newDisk(t))
	interruptions(t, rounds, isTwice, func() *simulated.Disk {
		d := newDisk(t)
		afterReplacements(t, d)
		d.Restart()
		return d
	}, func(t *testing.T, d *simulated.Disk, _ bool) { visit(t, d, open(t, d, plain()), want) })
}

// The list of an interrupted recovery has the new files already. If the replacement put them in again, their writes would be appended
// twice.
func TestReplacingTwiceChangesNothing(t *testing.T) {
	interruptedAfterReplacements(t, 1, true, func(t *testing.T, d *simulated.Disk, s *shelf.Shelf, want map[string]string) {
		expectStates(t, s, want)
		if len(s.DataFiles()) != 2 || len(s.DamagedFiles()) > 0 {
			t.Fatalf("the data files are %v, and %v are damaged", s.DataFiles(), s.DamagedFiles())
		}
		check(t, s.CloseWithJournal())
		list, _ := lastList(t, d)
		expectParts(t, list)
	})
}

func TestInterruptedRecoveryKeepsReplacements(t *testing.T) {
	interruptedAfterReplacements(t, 5, false, func(t *testing.T, d *simulated.Disk, s *shelf.Shelf, want map[string]string) {
		expectStates(t, s, want)
		if replaced := s.ReplacedFiles(); len(replaced) != 2 {
			t.Fatalf("the replaced files are %v, want both that the journal needs", replaced)
		}
	})
}

// A split is interrupted, and the file that it should have replaced is gone. The new files can have what is missing.
func TestLeftoversStayWhileSomethingIsDamaged(t *testing.T) {
	leftovers := 0
	for operation, isComplete := 0, false; !isComplete; operation++ {
		for _, isDamaged := range []bool{false, true} {
			d := newDisk(t)
			s := open(t, d, splitting())
			for number := range 5 {
				write(t, s, fmt.Sprint(number), "1")
			}
			d.StopAfter(operation)
			isComplete = s.Maintain() == nil
			d.Restart()
			isSplit := isComplete || len(s.Parts()) == 2
			before := allFiles(t, d)
			left := slices.DeleteFunc(files(t, d, ".data"), func(path string) bool { return path == folder+"/0000000001.data" })
			if isDamaged {
				d.SetContent(folder+"/0000000001.data", nil)
			}
			s = open(t, d, plain())
			if isSplit || len(s.Parts()) == 2 {
				continue
			}
			for _, path := range left {
				leftovers++
				if d.Content(path) != nil && !slices.Contains(s.DataFiles(), numberOf(t, path)) {
					t.Fatalf("stopped at operation %d, %s is still there", operation, path)
				}
				if set := d.Content(path + ".damaged"); isDamaged && string(set) != before[path] || !isDamaged && set != nil {
					t.Fatalf("stopped at operation %d with damage %t, %s was set aside with %d of %d bytes, want that only after damage",
						operation, isDamaged, path, len(set), len(before[path]))
				}
			}
		}
	}
	if leftovers == 0 {
		t.Error("nothing was ever left over")
	}
}

func numberOf(t testing.TB, path string) (number uint64) {
	t.Helper()
	_, err := fmt.Sscanf(path, folder+"/%d", &number)
	check(t, err)
	return number
}

// The journal has the only other copies of replaced versions and deletions, so the replaced files must stay as long as it is there. That
// is also true after other programs used the collection.
func TestDamagedJournalAfterSplit(t *testing.T) {
	t.Parallel()
	recovered := func(t *testing.T, d *simulated.Disk) { open(t, d, plain()); d.Restart() }
	closed := func(t *testing.T, d *simulated.Disk) { check(t, open(t, d, plain()).CloseWithJournal()) }
	for name, end := range map[string]func(t *testing.T, d *simulated.Disk, s *shelf.Shelf){
		"killed":                    func(_ *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.Restart() },
		"killed, recovered, closed": func(t *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.Restart(); recovered(t, d); closed(t, d) },
		"closed":                    func(t *testing.T, _ *simulated.Disk, s *shelf.Shelf) { check(t, s.CloseWithJournal()) },
		"closed, used, killed": func(t *testing.T, d *simulated.Disk, s *shelf.Shelf) {
			check(t, s.CloseWithJournal())
			open(t, d, plain())
			d.Restart()
		},
		"no power, recovered, killed": func(t *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.FailPower(); recovered(t, d) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			seeds := uint64(1)
			if strings.HasPrefix(name, "no power") {
				seeds = 2 // The journal is flushed, so only the ends of the data files differ.
			}
			for seed := range seeds {
				d := diskOf(t, seed)
				s, want := afterReplacements(t, d)
				end(t, d, s)
				path := files(t, d, ".journal")[0]
				before := allFiles(t, d)
				var previous journalSeen
				opened := 0
				for place := range len(before[path]) {
					changed := []byte(before[path])
					changed[place] ^= 1 << (place % 8)
					seen := seeJournal(t, d, plain().Keys, path, string(changed))
					if reflect.DeepEqual(seen, previous) {
						continue // Open cannot tell it from the one before.
					}
					previous = seen
					opened++
					restoreFiles(t, d, before)
					d.SetContent(path, changed)
					for range 2 {
						s, err := shelf.Open(d, folder, plain())
						if err != nil {
							t.Fatalf("seed %d: with byte %d of %d changed, Open returned %v", seed, place, len(changed), err)
						}
						expectStates(t, s, want)
						if t.Failed() {
							t.Fatalf("seed %d: with byte %d of %d changed", seed, place, len(changed))
						}
						d.Restart()
					}
				}
				if opened < 20 {
					t.Errorf("the collection was opened only for %d places", opened)
				}
			}
		})
	}
}

// damageBody changes a byte in the content of a document that is not encrypted.
func damageBody(t testing.TB, d *simulated.Disk, path, data string) {
	t.Helper()
	content := d.Content(path)
	place := bytes.LastIndex(content, []byte(data))
	if place < 0 {
		t.Fatalf("%s does not have %q", path, data)
	}
	content[place]++
	d.SetContent(path, content)
}

// Whoever leaves out the unreadable document makes it look as if it had been deleted.
func TestCleaningKeepsUnreadableDocuments(t *testing.T) {
	for name, settings := range map[string]shelf.Settings{"cleaned": cleaning(), "split": splitting()} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			s := open(t, d, settings)
			write(t, s, "apple", "some text")
			check(t, s.Close()) // From now on, only the data file has it.
			s = open(t, d, settings)
			want := map[string]string{"apple": "unreadable"}
			for number := range 8 {
				id := fmt.Sprint("pear ", number)
				if name == "cleaned" {
					id = "pear"
				}
				write(t, s, id, fmt.Sprint(number))
				want[id] = fmt.Sprint(number)
			}
			damageBody(t, d, files(t, d, ".data")[0], "some text")
			expectStates(t, s, want)
			if gone := maintain(t, s); len(gone) != 1 {
				t.Fatalf("the files %v were replaced, want one", gone)
			}
			expectStates(t, s, want)
			d.Restart()
			s = open(t, d, settings)
			expectStates(t, s, want)
			check(t, s.CloseWithJournal())
			startJournal(t, d)
			s = open(t, d, settings)
			expectStates(t, s, want)
			// The next replacement knows it only as unreadable.
			for number := range 8 {
				write(t, s, "pear", fmt.Sprint(number))
			}
			want["pear"] = "7"
			if maintain(t, s); name == "cleaned" && len(s.ReplacedFiles()) != 1 {
				t.Errorf("the files %v were replaced, want one", s.ReplacedFiles())
			}
			expectStates(t, s, want)
			write(t, s, "apple", "again")
			want["apple"] = "again"
			expectStates(t, s, want)
			check(t, s.Delete("apple"))
			want["apple"] = "missing"
			expectStates(t, s, want)
		})
	}
}

// The head of a record gets damaged after the index was read. Its number is not known then, but its ID is.
func TestCleaningKeepsDocumentsWithDamagedHead(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, cleaning())
	write(t, s, "apple", "1")
	check(t, s.Close()) // From now on, only the data file has it.
	s = open(t, d, cleaning())
	for number := range 8 {
		write(t, s, "pear", fmt.Sprint(number))
	}
	expectStates(t, s, map[string]string{"apple": "1"}) // This reads the index.
	damageRecord(t, d, files(t, d, ".data")[0], 0)
	want := map[string]string{"apple": "unreadable", "pear": "7", "other": "missing"}
	for range 2 {
		if maintain(t, s); len(s.Parts()) != 1 || len(s.ReplacedFiles()) != 1 {
			t.Fatalf("the files %v were replaced by %v", s.ReplacedFiles(), s.Parts())
		}
		expectStates(t, s, want)
		d.Restart()
		s = open(t, d, plain())
	}
}

// The new file says that a document is unreadable, with the number of the original write, because the journal could not be read just then.
// Later it can be read again, and has that write. Recovery reads the new file as a whole if it does not know yet that the file is in use.
func TestUnreadableRecordIsNoOtherWrite(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, cleaning())
	write(t, s, "pear", "0")
	write(t, s, "apple", "some text")
	for number := range 8 {
		write(t, s, "pear", fmt.Sprint(number))
	}
	damageBody(t, d, files(t, d, ".data")[0], "some text")
	d.FailReads(files(t, d, ".journal")[0], 0, 1<<20)
	if gone := maintain(t, s); len(gone) != 1 {
		t.Fatalf("the files %v were replaced, want one", gone)
	}
	d.FailReads(files(t, d, ".journal")[0], 0, 0)
	write(t, s, "plum", "1")
	d.Restart()
	path := files(t, d, ".journal")[0]
	before := allFiles(t, d)
	for index := range countRecords(d, path) {
		restoreFiles(t, d, before)
		damageRecord(t, d, path, index)
		s, err := shelf.Open(d, folder, plain())
		const start = 2
		if index == start+1 { // Now both copies of the write are damaged.
			if !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("without any copy of a write, Open returned %v, want ErrUnavailable", err)
			}
			continue
		}
		if err != nil {
			t.Errorf("with record %d damaged, Open returned %v", index, err)
			continue
		}
		expectStates(t, s, map[string]string{"apple": "unreadable", "pear": "7", "plum": "1"})
		d.Restart()
	}
}

// A file that follows a damaged one is the only place that knows what was deleted since then.
func TestCleaningKeepsDeletionsAfterDamage(t *testing.T) {
	d := damaged(t)
	s := open(t, d, cleaning())
	check(t, s.Delete("old"))
	for number := range 8 {
		write(t, s, "new", fmt.Sprint(number))
	}
	want := map[string]string{"old": "missing", "older": "unreadable", "new": "7", "other": "unreadable"}
	expectStates(t, s, want)
	for range 2 {
		if gone := maintain(t, s); len(gone) != 1 || len(s.Parts()) != 1 {
			t.Fatalf("the files %v were replaced, and there are %v, want one that was cleaned", gone, s.Parts())
		}
		expectStates(t, s, want)
		check(t, s.CloseWithJournal())
		startJournal(t, d)
		s = open(t, d, cleaning())
		expectStates(t, s, want)
		for number := range 8 {
			write(t, s, "new", fmt.Sprint(number))
		}
	}
}

// A file that follows a damaged one was cleaned. Only the journal and the cleaned file have a version that was not copied. If it is damaged
// in the journal, the other one must be found, because the damaged file cannot show that nothing is missing.
func TestReplacedFollowerHasSecondCopies(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, cleaning())
	write(t, s, "old", "1")
	check(t, s.CloseWithJournal())
	s = open(t, d, cleaning())
	write(t, s, "pear", "superseded")
	write(t, s, "pear", "newer")
	damageRecord(t, d, files(t, d, ".data")[0], 0)
	expectStates(t, s, map[string]string{"pear": "newer"}) // The follower is there now.
	for number := range 8 {
		write(t, s, "pear", fmt.Sprint(number))
	}
	if gone := maintain(t, s); len(gone) != 1 {
		t.Fatalf("the files %v were replaced, want the follower", gone)
	}
	d.Restart()
	damageBody(t, d, files(t, d, ".journal")[0], "superseded")
	expectStates(t, open(t, d, plain()), map[string]string{"old": "1", "pear": "7"})
}

// badFile is a drive that cannot open one file.
type badFile struct {
	disk.Disk
	path   string
	reason error
}

func (b badFile) Open(path string) (disk.File, error) {
	if path == b.path {
		return nil, &fs.PathError{Op: "open", Path: path, Err: b.reason}
	}
	return b.Disk.Open(path)
}

// Nobody needs a file that an interrupted split left over, so it must not stop the collection. What is in it is not known.
func TestLeftoverThatCannotBeOpenedIsSetAside(t *testing.T) {
	for _, reason := range []error{syscall.EIO, fs.ErrNotExist} { // A link that leads to nothing has a name but no file.
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		d.Restart()
		path := createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")})
		before := d.Content(path)
		expectStates(t, open(t, badFile{d, path, reason}, plain()), map[string]string{"apple": "1"})
		if after := d.Content(path + ".damaged"); !bytes.Equal(after, before) || d.Content(path) != nil {
			t.Errorf("%v: %d of %d bytes were set aside, and the file still has %d", reason, len(after), len(before), len(d.Content(path)))
		}
	}
}

// The name that such a file gets can be taken by an earlier one, or by several.
func TestLeftoverReplacesNoFileAside(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	d.Restart()
	path := createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")})
	want := map[string][]byte{".damaged": []byte("first"), ".2.damaged": []byte("second"), ".3.damaged": d.Content(path)}
	d.SetContent(path+".damaged", want[".damaged"])
	d.SetContent(path+".2.damaged", want[".2.damaged"])
	open(t, badFile{d, path, syscall.EIO}, plain())
	for ending, content := range want {
		if after := d.Content(path + ending); !bytes.Equal(after, content) {
			t.Errorf("the file with %s has %d bytes, want %d", ending, len(after), len(content))
		}
	}
}

// One of two journals cannot be opened. If the other one has everything, the collection can be used. A journal that is the only one must
// stay, because the next attempt to open it can succeed.
func TestJournalThatCannotBeOpenedIsDamaged(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	d.Restart()
	leftover := folder + "/" + journal.Name(9)
	d.SetContent(leftover, []byte("x"))
	expectStates(t, open(t, badFile{d, leftover, syscall.EIO}, plain()), map[string]string{"apple": "1"})
	d.Restart()
	only := files(t, d, ".journal")
	if len(only) != 1 || only[0] == leftover {
		t.Fatalf("there are the journals %v, want one without the leftover", only)
	}
	if _, err := shelf.Open(badFile{d, only[0], syscall.EIO}, folder, plain()); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("without a journal, Open returned %v, want ErrUnavailable", err)
	}
	d.Restart()
	expectStates(t, open(t, d, plain()), map[string]string{"apple": "1"})
}

// maintained returns settings with which a shelf does its work after each write that makes some.
func maintained(t *testing.T, s **shelf.Shelf) shelf.Settings {
	settings := plain()
	settings.NeedsWork = func() {
		if err := (*s).Maintain(); err != nil {
			t.Error(err)
		}
	}
	return settings
}

// A few small documents that change often are not worth any work.
func TestSmallFilesAreNotCleaned(t *testing.T) {
	d := newDisk(t)
	var s *shelf.Shelf
	s = open(t, d, maintained(t, &s))
	first := s.DataFiles()
	for number := range 10_000 {
		write(t, s, fmt.Sprint(number%5), strings.Repeat("x", 100))
	}
	if all := s.DataFiles(); !slices.Equal(all, first) || len(s.ReplacedFiles()) > 0 {
		t.Errorf("the data files are %v, and %v were replaced, want no change", all, s.ReplacedFiles())
	}
	for number := range 60 {
		write(t, s, fmt.Sprint(number%5), strings.Repeat("x", 100<<10))
	}
	if all := s.DataFiles(); len(all) != 1 || slices.Equal(all, first) {
		t.Errorf("with more than 4 MB of old content, the data files are %v, want a new one", all)
	}
}

func TestSingleLargeDocumentIsNotSplit(t *testing.T) {
	d := newDisk(t)
	var s *shelf.Shelf
	s = open(t, d, maintained(t, &s))
	first := s.DataFiles()
	for number := range 2 {
		write(t, s, "apple", strings.Repeat(fmt.Sprint(number), 5<<20))
		if all := s.DataFiles(); !slices.Equal(all, first) {
			t.Errorf("after write %d, the data files are %v, want %v", number, all, first)
		}
	}
	write(t, s, "pear", "1")
	write(t, s, "apple", strings.Repeat("2", 5<<20))
	if len(s.Parts()) < 2 {
		t.Error("with another document, the file was not split")
	}
	expect(t, s, map[string]string{"apple": strings.Repeat("2", 5<<20), "pear": "1"})
}

// A new file cannot be removed after a failure, and then the collection is closed. Closing leaves nothing to recover, so without a look
// at the names, the file would stay for ever.
func TestLeftoverOfClosedCollectionIsRemoved(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	want := map[string]string{}
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
		want[fmt.Sprint(number)] = "1"
	}
	check(t, s.CloseWithJournal())
	createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 1, ID: "0", Body: []byte("1")})
	s = open(t, d, plain())
	expect(t, s, want)
	if all := files(t, d, ".data"); !slices.Equal(all, []string{folder + "/0000000001.data"}) {
		t.Errorf("there are the data files %v, want only the first one", all)
	}
}

// The replaced file takes the place of what is missing in the journal, so it must be on the drive. If its flush fails, nobody knows what
// is there, and a later one that succeeds would prove nothing.
func TestFailedFlushOfReplacedFileRefusesChanges(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, splitting())
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	data := files(t, d, ".data")[0]
	hook.before = func(path string) error {
		if path == data {
			return errTest
		}
		return nil
	}
	if err := s.Maintain(); !errors.Is(err, errTest) {
		t.Errorf("Maintain returned %v, want the error of the drive", err)
	}
	hook.before = nil
	if _, err := s.Write("1", []byte("2")); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Write returned %v, want ErrUnavailable", err)
	}
	if all := files(t, d, ".data"); len(all) != 1 {
		t.Errorf("there are the files %v, want only the first one", all)
	}
}

// A follower of a missing data file has only a header until somebody writes, and a journal that is cut near its beginning says nothing.
// That looks like a collection whose creation was interrupted, but it had documents.
func TestCutJournalWithoutWritesIsNoNewCollection(t *testing.T) {
	first, second := part.Part{}.Halves()
	for name, prepare := range map[string]func(t *testing.T, d *simulated.Disk){
		"recovered once":  func(t *testing.T, d *simulated.Disk) { open(t, d, plain()) },
		"recovered twice": func(t *testing.T, d *simulated.Disk) { open(t, d, plain()); d.Restart(); open(t, d, plain()) },
		"closed":          func(t *testing.T, d *simulated.Disk) { check(t, open(t, d, plain()).CloseWithJournal()) },
	} {
		for _, ids := range [][]string{idsIn(first, 5), idsIn(second, 5)} {
			d := newDisk(t)
			s := open(t, d, splitting())
			for _, id := range ids {
				write(t, s, id, "1")
			}
			if maintain(t, s); len(s.Parts()) != 2 { // One of the files is empty.
				t.Fatalf("there are the files %v, want 2", s.Parts())
			}
			check(t, s.CloseWithJournal())
			startJournal(t, d)
			for _, path := range files(t, d, ".data") {
				if len(d.Content(path)) > record.HeaderSize {
					d.SetContent(path, nil)
				}
			}
			prepare(t, d)
			d.Restart()
			eachCut(t, d, func(s *shelf.Shelf, length int) {
				if s == nil {
					return
				}
				if got := state(t, s, ids[0]); got != "unreadable" {
					t.Errorf("%s, cut at %d, the document is %s", name, length, got)
				}
			})
		}
	}
}

// Whoever gets a later number must not be confirmed while an earlier write is not on the drive. Journals change meanwhile, and only one of
// the writers who wait flushes for all.
func TestConfirmedWriteHasNoGapBefore(t *testing.T) {
	t.Parallel()
	const writerCount, writeCount = 16, 30
	most, started := 0, 0
	for seed := range uint64(20) {
		d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, 9)))
		var flushes atomic.Int64
		hook := &flushHook{Disk: d, before: func(path string) error {
			if strings.HasSuffix(path, journal.Suffix) {
				flushes.Add(1)
				time.Sleep(2 * time.Millisecond) // Others come while the drive works.
			}
			return nil
		}}
		settings := flushing()
		settings.Limits.Journal = 5000
		s := open(t, hook, settings)
		var group sync.WaitGroup
		var confirmed [writerCount]int
		d.StopAfter(200 + int(seed)*40)
		for user := range writerCount {
			group.Go(func() {
				for number := range writeCount {
					if _, err := s.Write(fmt.Sprint(user), []byte(fmt.Sprint(number))); err != nil {
						if !errors.Is(err, simulated.ErrStopped) {
							t.Error(err)
						}
						return
					}
					confirmed[user] = number
				}
			})
		}
		group.Wait()
		count := 0
		for _, number := range confirmed {
			count += number
		}
		most = max(most, count/max(1, int(flushes.Load())))
		d.FailPower()
		var newest uint64
		for _, path := range files(t, d, journal.Suffix) {
			var number uint64
			if _, err := fmt.Sscanf(filepath.Base(path), "%d", &number); err != nil {
				t.Fatal(err)
			}
			newest = max(newest, number)
		}
		started += int(newest-2) / 2 // The first journal has the number 2, and each new one leaves one out.
		s = open(t, d, plain())
		for user, wanted := range confirmed {
			var got int
			if document, err := s.Read(fmt.Sprint(user)); err != nil {
				t.Errorf("seed %d: document %d: %v", seed, user, err)
			} else if _, err := fmt.Sscan(string(document.Data), &got); err != nil || got < wanted {
				t.Errorf("seed %d: document %d is %s, and %d was confirmed", seed, user, document.Data, wanted)
			}
		}
	}
	if most < 2 {
		t.Errorf("there was a flush for each write, want fewer for %d writers", writerCount)
	}
	if started < 20 {
		t.Errorf("only %d new journals started meanwhile", started)
	}
}

// A confirmed write in the new journal must never count without the earlier ones, whenever the power fails.
func TestNewJournalWaitsForTheOldOne(t *testing.T) {
	t.Parallel()
	two := 0
	for seed := range uint64(30) {
		eachStop(t, seed, true, func(d *simulated.Disk, operation int, want map[string][]string) {
			if len(files(t, d, ".journal")) == 2 {
				two++
			}
			s, err := shelf.Open(d, folder, plain())
			if err != nil {
				t.Fatalf("seed %d, stopped at operation %d: %v", seed, operation, err)
			}
			for id, possible := range want {
				if got := state(t, s, id); !slices.Contains(possible, got) {
					t.Fatalf("seed %d, stopped at operation %d: document %s is %s, want one of %q", seed, operation, id, got, possible)
				}
			}
		})
	}
	if two == 0 {
		t.Error("there were never two journals")
	}
}

// Nobody knows what a data file has on the drive after a failed flush. It can still be read, and another flush succeeds without writing
// anything, so the earlier journal must stay until recovery has written everything again.
func TestFailedFlushOfDataFileKeepsJournal(t *testing.T) {
	for seed := range uint64(20) {
		d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, 10)))
		hook := &flushHook{Disk: d}
		s, want := twoHalves(t, hook)
		earlier := files(t, d, ".journal")[0]
		hook.before = func(path string) error {
			if strings.HasSuffix(path, ".data") {
				hook.before = nil
				d.SetFailures(1)
			}
			return nil
		}
		if err := s.Maintain(); !errors.Is(err, simulated.ErrFailed) || !errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("Maintain returned %v, want the error of the drive and ErrUnavailable", err)
		}
		d.SetFailures(0)
		for name, change := range map[string]func() error{
			"Write":    func() error { _, err := s.Write("1", []byte("3")); return err },
			"Maintain": s.Maintain,
			"Close":    s.Close,
		} {
			if err := change(); !errors.Is(err, shelf.ErrUnavailable) && !errors.Is(err, shelf.ErrClosed) {
				t.Errorf("%s returned %v, want ErrUnavailable", name, err)
			}
		}
		if d.Content(earlier) == nil {
			t.Fatal("the earlier journal is gone")
		}
		d.FailPower()
		expectStates(t, open(t, d, plain()), want)
	}
}

// A data file is damaged, and nobody notices because it only gets writes. If two new journals start, no journal has the first of these
// writes any more, so another file must follow the damaged one before.
func TestWritesForDamagedFileOutliveTheirJournal(t *testing.T) {
	for _, isLoaded := range []bool{false, true} {
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "old", "1")
		check(t, s.Close())
		settings, count := calls(renewing())
		s = open(t, d, settings)
		if isLoaded { // Then the documents can be found although the file is damaged.
			expectStates(t, s, map[string]string{"old": "1"})
		}
		damageRecord(t, d, folder+"/0000000001.data", 0)
		write(t, s, "confirmed", "1")
		check(t, s.Delete("old"))
		want := map[string]string{"confirmed": "1", "old": "missing", "other": "unreadable"}
		for range 2 {
			before := files(t, d, ".journal")
			maps.Copy(want, fill(t, s, count))
			check(t, s.Maintain())
			if after := files(t, d, ".journal"); len(after) != 1 || slices.Equal(after, before) {
				t.Fatalf("there are the journals %v, want a new one", after)
			}
		}
		for range 2 {
			expectStates(t, s, want)
			d.Restart()
			s = open(t, d, plain())
		}
	}
}

// A program ends while it creates a collection, and the next one while it recovers that. Then the power fails. Nothing was ever written, so
// the collection must open, whatever is left of the journals of both.
func TestInterruptedCreationIsNoLoss(t *testing.T) {
	t.Parallel()
	for seed := range uint64(20) {
		for first, isCreated := 0, false; !isCreated; first++ {
			for second, isOpened := 0, false; !isOpened; second++ {
				d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, uint64(1000*first+second))))
				d.StopAfter(first)
				_, err := shelf.Open(d, folder, plain())
				isCreated = err == nil
				d.Restart()
				d.StopAfter(second)
				_, err = shelf.Open(d, folder, plain())
				isOpened = err == nil
				d.FailPower()
				s, err := shelf.Open(d, folder, plain())
				if err != nil {
					t.Fatalf("seed %d, stopped at operation %d and then at %d: %v", seed, first, second, err)
				}
				write(t, s, "apple", "1")
				d.Restart()
				expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
			}
		}
	}
}

// The earlier journal is deleted after a new one has begun, but a power failure can bring it back. If a data file is damaged too, that
// journal can have the only copy of a document, so the file that follows gets all writes of both.
func TestReturnedJournalHelpsDamagedFile(t *testing.T) {
	t.Parallel()
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	earlier := files(t, d, ".journal")[0]
	content := d.Content(earlier)
	check(t, s.Close()) // This starts a new journal.
	s = open(t, d, plain())
	write(t, s, "pear", "2")
	check(t, s.Flush())
	d.Restart()
	if slices.Contains(files(t, d, ".journal"), earlier) {
		t.Fatal("the earlier journal is still there")
	}
	d.SetContent(earlier, content)
	path := files(t, d, ".data")[0]
	d.SetContent(path, d.Content(path)[:record.HeaderSize])
	s = open(t, d, plain())
	if len(s.DamagedFiles()) != 1 {
		t.Errorf("the files %v are damaged, want one", s.DamagedFiles())
	}
	for id, want := range map[string]string{"apple": "1", "pear": "2"} {
		if found, err := s.Read(id); err != nil || string(found.Data) != want {
			t.Errorf("%s has %q, %v, want %s", id, found.Data, err, want)
		}
	}
}

// A journal comes back that was deleted long ago, so the writes between it and the current one are missing. Recovery must not go on from the
// old one, also if it was interrupted before the new journal has a list of the data files.
func TestOldJournalDoesNotWin(t *testing.T) {
	t.Parallel()
	d := newDisk(t)
	want := map[string]string{}
	var path, content string
	for _, id := range []string{"apple", "pear", "plum"} {
		s := open(t, d, plain())
		want[id] = "1"
		write(t, s, id, "1")
		if path == "" {
			path = files(t, d, ".journal")[0]
			content = string(d.Content(path))
		}
		check(t, s.Close())
	}
	want["apple"] = "2"
	write(t, open(t, d, plain()), "apple", "2")
	d.Restart()
	for operation, isComplete := 0, false; !isComplete; operation++ {
		interrupted := d.Clone(rand.New(rand.NewPCG(1, 1)))
		interrupted.StopAfter(operation)
		_, err := shelf.Open(interrupted, folder, plain())
		isComplete = err == nil
		interrupted.Restart()
		interrupted.SetContent(path, []byte(content))
		s, err := shelf.Open(interrupted, folder, plain())
		if err != nil {
			t.Fatalf("interrupted at operation %d: %v", operation, err)
		}
		expect(t, s, want)
	}
}
