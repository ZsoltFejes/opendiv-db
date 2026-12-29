package shelf_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// panics reports whether a function ends with a panic.
func panics(do func()) (isPanic bool) {
	defer func() { isPanic = recover() != nil }()
	do()
	return false
}

// expectRefusal expects that nothing waits for ever after a panic, that nothing can be changed, and that everything is there for the next
// program.
func expectRefusal(t *testing.T, name string, s *shelf.Shelf) {
	t.Helper()
	for use, do := range map[string]func() error{
		"Write":    func() error { _, err := s.Write("apple", []byte("late")); return err },
		"Delete":   func() error { return s.Delete("apple") },
		"Maintain": s.Maintain,
		"Flush":    s.Flush,
	} {
		if !isDone(func() {
			if err := do(); !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("%s: %s returned %v, want ErrUnavailable", name, use, err)
			}
		}) {
			t.Fatalf("%s: %s waits for ever", name, use)
		}
	}
	if !isDone(func() {
		if err := s.Close(); err != nil && !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("%s: Close returned %v", name, err)
		}
	}) {
		t.Fatalf("%s: Close waits for ever", name)
	}
}

// A mistake in background work must not end the program of the user, and must not stop it either.
func TestPanicInMaintain(t *testing.T) {
	for name, ending := range map[string]string{"new journal": journal.Suffix, "data file": datafile.Suffix} {
		d := newDisk(t)
		hook := &flushHook{Disk: d}
		s, want := twoHalves(t, hook)
		hook.before = func(path string) error {
			if strings.HasSuffix(path, ending) {
				hook.before = nil
				panic("only for this test")
			}
			return nil
		}
		err := s.Maintain()
		if !errors.Is(err, shelf.ErrUnavailable) || !strings.Contains(err.Error(), "only for this test") || !strings.Contains(err.Error(), "hookedFile") {
			t.Errorf("%s: Maintain returned %v, want ErrUnavailable with the reason and the place", name, err)
		}
		if _, err := s.Write("apple", []byte("late")); strings.Contains(fmt.Sprint(err), "hookedFile") {
			t.Errorf("%s: each later error has the place too: %v", name, err)
		}
		expectRefusal(t, name, s)
		expectStates(t, open(t, d, plain()), want)
	}
}

// The caller of the library catches a panic, as a web server does, and goes on. The files can have a part of the write then.
func TestPanicInWrite(t *testing.T) {
	for name, ending := range map[string]string{"journal": journal.Suffix, "data file": datafile.Suffix} {
		d := newDisk(t)
		hook := &flushHook{Disk: d}
		s := open(t, hook, plain())
		write(t, s, "apple", "1")
		hook.after = func(path string) error {
			if strings.HasSuffix(path, ending) {
				hook.after = nil
				panic("only for this test")
			}
			return nil
		}
		if !panics(func() { _, _ = s.Write("pear", []byte("1")) }) {
			t.Fatalf("%s: there was no panic", name)
		}
		expectRefusal(t, name, s)
		s = open(t, d, plain())
		expectStates(t, s, map[string]string{"apple": "1"})
		write(t, s, "plum", "1")
		d.Restart()
		expectStates(t, open(t, d, plain()), map[string]string{"apple": "1", "plum": "1"})
	}
}

// A panic while a data file is read for a change says nothing about the files, so only that change ends.
func TestPanicBeforeWrite(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, plain())
	document := shelf.Document{ID: "apple", Data: []byte("1")}
	_, err := s.Store(document)
	check(t, err)
	hook.reading = func(string) {
		hook.reading = nil
		panic("only for this test")
	}
	if !panics(func() { _, _ = s.Store(document) }) {
		t.Fatal("there was no panic")
	}
	if !isDone(func() { write(t, s, "apple", "2") }) {
		t.Fatal("the next write waits for ever")
	}
	expect(t, s, map[string]string{"apple": "2"})
	check(t, s.Close())
}

// After a panic in the middle of a flush, nobody knows what is on the drive, also if somebody else flushes later. The last case is a read that
// finds a damaged data file and lets another one follow it.
func TestPanicInFlush(t *testing.T) {
	for name, test := range map[string]struct {
		settings shelf.Settings
		ending   string
		use      func(s *shelf.Shelf)
	}{
		"Write":       {flushing(), journal.Suffix, func(s *shelf.Shelf) { _, _ = s.Write("apple", []byte("2")) }},
		"Flush":       {plain(), journal.Suffix, func(s *shelf.Shelf) { _ = s.Flush() }},
		"new journal": {renewing(), datafile.Suffix, func(s *shelf.Shelf) { _, _ = s.Write("apple", []byte("2")) }},
		"follower":    {plain(), datafile.Suffix, func(s *shelf.Shelf) { _, _ = s.Read("apple") }},
	} {
		d := newDisk(t)
		hook := &flushHook{Disk: d}
		s := open(t, hook, test.settings)
		write(t, s, "apple", "1")
		if name == "follower" {
			check(t, s.Close())
			s = open(t, hook, test.settings)
			write(t, s, "apple", "1")
			damageRecord(t, d, files(t, d, datafile.Suffix)[0], 0)
		}
		for number := 0; name == "new journal" && !s.IsJournalFull(); number++ {
			write(t, s, "pear", "1")
		}
		hook.before = func(path string) error {
			if strings.HasSuffix(path, test.ending) {
				hook.before = nil
				panic("only for this test")
			}
			return nil
		}
		if !panics(func() { test.use(s) }) {
			t.Fatalf("%s: there was no panic", name)
		}
		expectRefusal(t, name, s)
		if got := state(t, open(t, d, plain()), "apple"); got != "1" && got != "2" {
			t.Errorf("%s: the document is %s, want one of the versions that were written", name, got)
		}
	}
}

// Otherwise nobody could open the collection again before the program ends.
func TestPanicLeavesNoLock(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	panicOnce := func(string) error {
		hook.before = nil
		panic("only for this test")
	}
	s := open(t, hook, plain())
	write(t, s, "apple", "1")
	hook.before = panicOnce
	if !panics(func() { _ = s.Close() }) {
		t.Fatal("Close did not panic")
	}
	hook.before = panicOnce
	if !panics(func() { _, _ = shelf.Open(hook, folder, plain()) }) {
		t.Fatal("Open did not panic")
	}
	expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
}

// To open a collection, the budget can have to close a file of another one, or of this one, and that can panic too.
func TestPanicInBudgetLeavesNoLock(t *testing.T) {
	hook := &flushHook{Disk: newDisk(t)}
	settings := plain()
	settings.Budget = shelf.NewBudget(0, 1)
	first, err := shelf.Open(hook, "db/First", settings)
	check(t, err)
	write(t, first, "apple", "1")
	hook.before = func(path string) error {
		if strings.HasPrefix(path, "db/First") {
			hook.before = nil
			panic("only for this test")
		}
		return nil
	}
	if !panics(func() { _, _ = shelf.Open(hook, "db/Second", settings) }) {
		t.Fatal("Open did not panic")
	}
	second, err := shelf.Open(hook, "db/Second", settings)
	if err != nil {
		t.Fatalf("after a panic, Open returned %v", err)
	}
	check(t, second.Close())
}
