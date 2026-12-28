package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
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
	check(t, s.Close())
	path := files(t, d, ".data")[0]
	flushed := len(d.Content(path))
	s = open(t, d, plain())
	write(t, s, "last", "1")
	d.Restart()
	written := len(d.Content(path)) - flushed
	before := d.BytesRead(path)
	s = open(t, d, plain())
	if read := d.BytesRead(path) - before; read > int64(written+record.HeaderSize) {
		t.Errorf("recovery read %d bytes of a data file of which %d were not flushed", read, written)
	}
	if got := contents(t, s); len(got) != 101 {
		t.Errorf("the collection has %d documents, want 101", len(got))
	}
}
