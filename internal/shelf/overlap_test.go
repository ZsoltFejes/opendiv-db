package shelf_test

import (
	"errors"
	"strings"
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

// The drive refuses a flush that closes a data file. Before the collection knows that, Maintain wants to flush the same file. It must not
// delete the journal, because only that has the writes.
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
