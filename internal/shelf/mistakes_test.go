package shelf_test

import (
	"errors"
	"maps"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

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
