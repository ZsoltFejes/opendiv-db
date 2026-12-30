package shelf_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file are sequences in which one operation runs in the middle of another one.

// neighbour is a second collection with the same budget, which allows only one open file. Reading a document in one collection makes the
// budget flush the file of the other one, and close it unless somebody uses it.
func neighbour(t testing.TB, d disk.Disk, settings shelf.Settings) *shelf.Shelf {
	t.Helper()
	settings.Limits = shelf.Limits{}
	s, err := shelf.Open(d, "db/Other", settings)
	check(t, err)
	write(t, s, "old", "1")
	return s
}

func sharing(settings shelf.Settings) shelf.Settings {
	settings.FlushWrites, settings.Budget = true, shelf.NewBudget(0, 1)
	return settings
}

// once returns a function that does something only at the first file whose path has an ending.
func once(ending string, do func()) func(path string) {
	isDone := false
	return func(path string) {
		if !isDone && strings.HasPrefix(path, folder) && strings.HasSuffix(path, ending) {
			isDone = true
			do()
		}
	}
}

// A flush of a data file that runs while a write is on its way does not have that write, so closing the collection needs another one.
func TestFlushDuringWrite(t *testing.T) {
	for seed := range uint64(20) {
		d := diskOf(t, seed)
		hook := &flushHook{Disk: d}
		settings := sharing(plain())
		s := open(t, hook, settings)
		write(t, s, "old", "1")
		other := neighbour(t, hook, settings)
		write(t, s, "older", "1")
		hook.writing = once(datafile.Suffix, func() { state(t, other, "old") })
		write(t, s, "confirmed", "1")
		check(t, s.Close())
		d.FailPower()
		if got := state(t, open(t, d, plain()), "confirmed"); got != "1" {
			t.Fatalf("seed %d: the confirmed document is %s", seed, got)
		}
	}
}

// The same with the cut that takes back a failed write. If it never reached the drive, the failed write would be there next to the one that
// got its number.
func TestFlushDuringCut(t *testing.T) {
	first, second := part.Part{}.Halves()
	for seed := range uint64(40) {
		d := diskOf(t, seed)
		hook := &flushHook{Disk: d}
		settings := sharing(splitting())
		s := open(t, hook, settings)
		split(t, s, 2)
		other := neighbour(t, hook, settings)
		write(t, s, idsIn(first, 2)[1], "1")
		hook.after = func(path string) error {
			if strings.HasSuffix(path, journal.Suffix) {
				return errTest
			}
			return nil
		}
		hook.cutting = once(datafile.Suffix, func() { state(t, other, "old") })
		if _, err := s.Write(idsIn(first, 1)[0], []byte("failed")); !errors.Is(err, errTest) || errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("Write returned %v", err)
		}
		hook.after = nil
		write(t, s, idsIn(second, 1)[0], "confirmed")
		d.FailPower()
		if got := state(t, open(t, d, plain()), idsIn(second, 1)[0]); got != "confirmed" {
			t.Fatalf("seed %d: the confirmed document is %s", seed, got)
		}
	}
}

// Somebody else flushes the journal between a write and its own flush, and the drive refuses. It says so only once, so the next flush
// succeeds, and the write is still not on the drive.
func TestFlushAfterFailedOne(t *testing.T) {
	first, second := part.Part{}.Halves()
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	settings := splitting()
	settings.FlushWrites = true
	s := open(t, hook, settings)
	split(t, s, 2)
	isOther := false
	hook.before = func(path string) error {
		if isOther || !strings.HasSuffix(path, journal.Suffix) {
			return nil
		}
		isOther = true
		hook.after = func(path string) error {
			if !strings.HasSuffix(path, journal.Suffix) {
				return nil
			}
			hook.cutting = func(string) { d.SetFailures(1) }
			return errTest
		}
		if _, err := s.Write(idsIn(second, 1)[0], []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("the second write returned %v, want ErrUnavailable", err)
		}
		hook.after, hook.cutting = nil, nil
		d.SetFailures(0)
		return nil
	}
	if _, err := s.Write(idsIn(first, 1)[0], []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("a write that is not on the drive returned %v, want ErrUnavailable", err)
	}
	if !isOther {
		t.Error("nobody else wrote")
	}
}

// The drive refuses a flush that closes a data file. Before the collection knows that, Maintain wants to flush the same file. It must wait
// for the first flush, and must not delete the journal, because only that has the writes.
func TestMaintainDuringFailedFlush(t *testing.T) {
	for seed := range uint64(10) {
		d := diskOf(t, seed)
		hook := &flushHook{Disk: d}
		settings := plain()
		settings.Limits.Journal = 50
		settings = sharing(settings)
		s := open(t, hook, settings)
		write(t, s, "old", "1")
		other := neighbour(t, hook, settings)
		write(t, s, "confirmed", "1")
		maintained := make(chan error, 1)
		hook.before = func(string) error { d.SetFailures(1); return nil }
		hook.failed = once(datafile.Suffix, func() {
			hook.before = nil
			d.SetFailures(0)
			isDone := make(chan struct{})
			go func() {
				defer close(isDone)
				maintained <- s.Maintain()
			}()
			select {
			case <-isDone:
			case <-time.After(5 * time.Millisecond): // It can have to wait for this flush.
			}
		})
		state(t, other, "old")
		if err := <-maintained; !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("seed %d: Maintain returned %v, want ErrUnavailable", seed, err)
		}
		d.FailPower()
		if got := state(t, open(t, d, plain()), "confirmed"); got != "1" {
			t.Fatalf("seed %d: the confirmed document is %s", seed, got)
		}
	}
}

// A write fails and cannot be taken back, so it can count later. Its caller must learn that, also if somebody closes the collection just then.
func TestUncertainWriteWhileClosing(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	settings := sharing(plain())
	s := open(t, hook, settings)
	write(t, s, "apple", "1")
	other := neighbour(t, hook, settings)
	write(t, other, "pear", "1")
	var closing sync.WaitGroup
	hook.after = func(path string) error {
		if !strings.HasSuffix(path, ".journal") {
			return nil
		}
		hook.after = nil
		closing.Go(func() { _ = s.Close() }) // It waits for the write.
		d.SetFailures(1)
		// The budget is used up, so the write closes the file of the other collection before it returns.
		hook.before = func(path string) error {
			if !strings.HasPrefix(path, folder) {
				closing.Wait()
			}
			return nil
		}
		return errTest
	}
	if _, err := s.Write("apple", []byte("2")); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Write returned %v, want ErrUnavailable", err)
	}
}

// Somebody reads a document, which loads the index of its data file. Somebody else writes to that file. Writers of other files must not wait
// for either of them.
func TestWritersDoNotWaitForIndex(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, splitting())
	want := split(t, s, 2)
	check(t, s.Close())
	s = open(t, hook, splitting())
	documents, numbers := inFile(s, want), s.DataFiles()
	first, second := documents[numbers[0]], documents[numbers[1]]
	write(t, s, second, "1") // Its index is not what this is about.
	reading, release := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	hook.reading = func(path string) {
		if strings.HasSuffix(path, datafile.Name(numbers[0])) && reads.Add(1) == 2 { // The first one reads the header.
			close(reading)
			<-release
		}
	}
	var group sync.WaitGroup
	group.Go(func() { _, err := s.Read(first); check(t, err) })
	<-reading
	group.Go(func() { write(t, s, first, "2") })
	for number := range 20 {
		if !isDone(func() { write(t, s, second, fmt.Sprint(number)) }) {
			t.Error("a write waits until the index of another file is loaded")
			break
		}
		time.Sleep(time.Millisecond) // time for the other writer to get to where it waits
	}
	close(release)
	group.Wait()
	expectStates(t, s, map[string]string{first: "2"})
}

// Several users work with two collections that share a budget for next to nothing, and the collections are closed and opened meanwhile.
func TestCollectionsShareABudget(t *testing.T) {
	t.Parallel()
	d := newDisk(t)
	d.SetMeanwhile(takeTurns(d, 0))
	budget := shelf.NewBudget(300, 1)
	settings := splitting()
	settings.Budget, settings.FlushWrites, settings.Limits.Journal = budget, true, 3000
	folders := [2]string{folder, "db/Other"}
	var current [2]atomic.Pointer[shelf.Shelf]
	for index := range current {
		s, err := shelf.Open(d, folders[index], settings)
		check(t, err)
		split(t, s, 8)
		current[index].Store(s)
	}
	var group sync.WaitGroup
	var isOver atomic.Bool
	for user := range 10 {
		group.Go(func() {
			random := rand.New(rand.NewPCG(5, uint64(user)))
			for !isOver.Load() {
				s, id := current[user%2].Load(), fmt.Sprint(random.IntN(30))
				var err error
				switch random.IntN(12) {
				case 0:
					err = s.Maintain()
				case 1:
					err = s.Scan(func() error { return nil }, func(shelf.Document) error { return nil })
				case 2, 3, 4, 5:
					_, err = s.Write(id, []byte("x"))
				default:
					_, err = s.Read(id)
				}
				if err != nil && !errors.Is(err, shelf.ErrClosed) && !errors.Is(err, shelf.ErrNotFound) {
					t.Error(err)
					return
				}
			}
		})
	}
	for opened := range 20 {
		one := &current[opened%2]
		check(t, one.Load().Close())
		s, err := shelf.Open(d, folders[opened%2], settings)
		check(t, err)
		one.Store(s)
		time.Sleep(5 * time.Millisecond)
	}
	isOver.Store(true)
	group.Wait()
	for index := range current {
		check(t, current[index].Load().Close())
	}
	if known := budget.Files(); known != 0 {
		t.Errorf("after closing everything, the budget knows %d files", known)
	}
}
