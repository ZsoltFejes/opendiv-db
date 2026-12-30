package register_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func isClosed(changed <-chan struct{}) bool {
	select {
	case <-changed:
		return true
	default:
		return false
	}
}

// What a backup has to know is every change of what happened to a collection. Everything else changes often, or is only about this folder.
func TestMarksRevision(t *testing.T) {
	list := load(t, newDisk(t, 1))
	for _, step := range []struct {
		name  string
		entry register.Entry
		isNew bool
	}{
		{"a creation has begun", register.Entry{State: register.Live, IsNew: true}, false},
		{"a new collection", register.Entry{State: register.Live, ID: [16]byte{1}}, false},
		{"other files", register.Entry{State: register.Live, ID: [16]byte{2}}, false},
		{"deleted", register.Entry{State: register.Deleted, DeletedAt: deletedAt, ID: [16]byte{2}}, true},
		{"time", register.Entry{State: register.Deleted, DeletedAt: deletedAt, Passed: time.Hour, ID: [16]byte{2}}, false},
		{"restored", register.Entry{State: register.Live, ID: [16]byte{2}}, true},
		{"deleted again", register.Entry{State: register.Deleted, DeletedAt: deletedAt, Documents: 1, IsCounted: true}, true},
		{"deleted at another time", register.Entry{State: register.Deleted, DeletedAt: deletedAt.Add(time.Hour)}, true},
		{"removing", register.Entry{State: register.Removing, DeletedAt: deletedAt, FinalDeletedAt: deletedAt}, true},
		{"gone", register.Entry{State: register.Gone, DeletedAt: deletedAt, FinalDeletedAt: deletedAt}, true},
		{"a new collection with the name", register.Entry{State: register.Live, FinalDeletedAt: deletedAt}, true},
		{"another final deletion", register.Entry{State: register.Live, FinalDeletedAt: deletedAt.Add(time.Hour)}, true},
	} {
		before, changed := list.Revision()
		set(t, list, "Fruits", step.entry)
		entries, after := list.Marks()
		if entries["Fruits"] != step.entry {
			t.Errorf("%s: Marks returned %+v, want %+v", step.name, entries["Fruits"], step.entry)
		}
		if after != before && !step.isNew || after <= before && step.isNew || isClosed(changed) != step.isNew {
			t.Errorf("%s: the revision was %d and is %d, and the channel is closed: %t", step.name, before, after, isClosed(changed))
		}
	}
}

// Whoever has the marks of a revision must learn for each collection whether there is something newer.
func TestRevisionOfMark(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	expect := func(when string, want map[string]uint64) {
		t.Helper()
		for name, revision := range want {
			if entry, got := list.Mark(name); got != revision || entry != list.Entry(name) {
				t.Errorf("%s: Mark(%q) returned %+v, %d, want the revision %d", when, name, entry, got, revision)
			}
		}
	}
	expect("without anything", map[string]uint64{"Fruits": 1})
	set(t, list, "Fruits", register.Entry{State: register.Live})
	set(t, list, "Orders", register.Entry{State: register.Live})
	expect("without any mark", map[string]uint64{"Fruits": 1, "Orders": 1})
	deleted := register.Entry{State: register.Deleted, DeletedAt: deletedAt}
	set(t, list, "Fruits", deleted)
	set(t, list, "Orders", deleted)
	expect("deleted one after the other", map[string]uint64{"Fruits": 2, "Orders": 3, "Another": 1})
	check(t, list.Change(func(entries map[string]register.Entry) {
		entries["Fruits"], entries["Another"] = register.Entry{State: register.Live}, deleted
	}))
	expect("changed together", map[string]uint64{"Fruits": 4, "Another": 4, "Orders": 3})
	check(t, list.Change(func(entries map[string]register.Entry) { delete(entries, "Orders") }))
	expect("without an entry", map[string]uint64{"Orders": 5})
	check(t, list.Close())
	list = load(t, d)
	expect("loaded again", map[string]uint64{"Fruits": 1, "Another": 1})
}

// Nobody may hear of a change that did not reach the drive.
func TestMarksAfterFailure(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	set(t, list, "Fruits", register.Entry{State: register.Live})
	before, changed := list.Revision()
	d.SetFailures(1)
	if err := list.Change(func(entries map[string]register.Entry) { entries["Fruits"] = register.Entry{State: register.Deleted} }); err == nil {
		t.Fatal("the change succeeded")
	}
	if entries, after := list.Marks(); after != before || isClosed(changed) || entries["Fruits"].State != register.Live {
		t.Errorf("after a failure, the revision was %d and is %d, and the entry is %+v", before, after, entries["Fruits"])
	}
}

func TestMarksBelongToTheCaller(t *testing.T) {
	list := load(t, newDisk(t, 1))
	set(t, list, "Fruits", register.Entry{State: register.Live})
	entries, revision := list.Marks()
	if revision == 0 {
		t.Error("the first revision is 0, which stands for nobody has told anything")
	}
	delete(entries, "Fruits")
	if entries, _ := list.Marks(); len(entries) != 1 {
		t.Error("the list was changed from outside")
	}
}

// Whoever only reads can do so while somebody else has the list, and repairs nothing.
func TestRead(t *testing.T) {
	d := newDisk(t, 1)
	if entries, isThere, err := register.Read(d, folder); err != nil || isThere || len(entries) != 0 {
		t.Errorf("without a list, Read returned %v, %t, %v", entries, isThere, err)
	}
	want := register.Entry{State: register.Gone, DeletedAt: deletedAt, FinalDeletedAt: deletedAt}
	set(t, load(t, d), "Fruits", want)
	d.SetContent(path(0), []byte("damaged"))
	entries, isThere, err := register.Read(d, folder)
	check(t, err)
	if !isThere || len(entries) != 1 || entries["Fruits"] != want {
		t.Errorf("Read returned %v, %t", entries, isThere)
	}
	if string(d.Content(path(0))) != "damaged" {
		t.Error("Read changed the list")
	}
	d.SetContent(path(1), []byte("damaged"))
	if entries, _, err := register.Read(d, folder); !errors.Is(err, register.ErrUnreadable) {
		t.Errorf("Read returned %v, %v, want ErrUnreadable", entries, err)
	}
}
