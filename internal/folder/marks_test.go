package folder_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func expectMark(t testing.TB, when string, f *folder.Folder, name string, want register.Entry) {
	t.Helper()
	marks, revision := f.Marks()
	got := marks[name]
	if single, itsRevision := f.Mark(name); single.State != got.State || single.FinalDeletedAt != got.FinalDeletedAt || itsRevision > revision {
		t.Errorf("%s: Mark(%q) returned %+v with revision %d, and Marks %+v with %d", when, name, single, itsRevision, got, revision)
	}
	if want.State == register.Live != got.DeletedAt.IsZero() {
		t.Errorf("%s: %s was deleted at %v", when, name, got.DeletedAt)
	}
	if got.State != want.State || !got.FinalDeletedAt.Equal(want.FinalDeletedAt) || want.Passed != 0 && got.Passed != want.Passed {
		t.Errorf("%s: the mark of %s is %+v, want %+v", when, name, got, want)
	}
}

// Whoever took over a deletion can tell whether it became final, whatever happened to the name since.
func TestFinalDeletionIsKept(t *testing.T) {
	path, copied := t.TempDir(), filepath.Join(t.TempDir(), "copied")
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	var final time.Time
	for round := range 3 {
		for _, when := range []string{"new", "opened again"} {
			expectMark(t, when, f, "Fruits", register.Entry{State: register.Live, FinalDeletedAt: final})
			f = reopen(t, disk.System{}, f, path)
		}
		check(t, f.Delete("Fruits"))
		check(t, f.Restore("Fruits"))
		expectMark(t, "restored", f, "Fruits", register.Entry{State: register.Live, FinalDeletedAt: final})
		check(t, f.Delete("Fruits"))
		f = reopen(t, disk.System{}, f, path)
		expectMark(t, "deleted", f, "Fruits", register.Entry{State: register.Deleted, FinalDeletedAt: final})
		check(t, os.RemoveAll(copied))
		copyTo(t, copied, filepath.Join(path, "Fruits"))
		final = deletionOf(t, f, "Fruits").DeletedAt
		check(t, f.Remove("Fruits", always))
		for range 2 {
			expectMark(t, "gone", f, "Fruits", register.Entry{State: register.Gone, FinalDeletedAt: final})
			f = reopen(t, disk.System{}, f, path)
		}
		if round%2 == 0 {
			check(t, f.Close())
			copyTo(t, filepath.Join(path, "Fruits"), copied)
			f = open(t, disk.System{}, path, plain)
		} else {
			create(t, f, "Fruits")
		}
	}
}

func TestFinalDeletionAfterEveryInterruption(t *testing.T) {
	for operations := 0; ; operations++ {
		d := newDisk(1)
		f := open(t, d, "db", flushing)
		create(t, f, "Fruits")
		check(t, f.Delete("Fruits"))
		deletedAt := deletionOf(t, f, "Fruits").DeletedAt
		d.StopAfter(operations)
		err := f.Remove("Fruits", always)
		_ = f.Close()
		d.FailPower()
		f = open(t, d, "db", flushing)
		if mark, _ := f.Mark("Fruits"); (mark.State == register.Deleted) != mark.FinalDeletedAt.IsZero() {
			t.Fatalf("stopped after %d operations, the mark is %+v", operations, mark)
		}
		check(t, f.Remove("Fruits", always))
		create(t, f, "Fruits")
		expectMark(t, "a new one", f, "Fruits", register.Entry{State: register.Live, FinalDeletedAt: deletedAt})
		check(t, f.Close())
		if err == nil {
			if operations < 10 {
				t.Errorf("the removal had only %d operations", operations)
			}
			return
		}
	}
}

// The time is that of now, although the list has only what was written down last.
func TestMarkHasTheTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		f := open(t, d, "db", plain)
		create(t, f, "Fruits")
		check(t, f.Delete("Fruits"))
		revision, changed := f.MarksRevision()
		time.Sleep(time.Hour)
		expectMark(t, "an hour later", f, "Fruits", register.Entry{State: register.Deleted, Passed: time.Hour})
		check(t, f.NoteTime())
		if now, _ := f.MarksRevision(); now != revision {
			t.Error("writing down the time changed the revision")
		}
		check(t, f.Restore("Fruits"))
		<-changed
	})
}

func deletionOf(t testing.TB, f *folder.Folder, name string) folder.Deletion {
	t.Helper()
	for _, deleted := range f.Deletions() {
		if deleted.Name == name {
			return deleted
		}
	}
	t.Fatalf("%s is not deleted", name)
	return folder.Deletion{}
}

func TestDeletionHasNumberOfDocuments(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	for _, id := range []string{"pear", "plum"} {
		_, err := create(t, f, "Fruits").Write(id, []byte("1"))
		check(t, err)
	}
	create(t, f, "Moved")
	create(t, f, "Away")
	create(t, f, "Damaged")
	f = reopen(t, disk.System{}, f, path)
	check(t, os.RemoveAll(filepath.Join(path, "Moved")))
	check(t, f.Delete("Moved"))
	check(t, f.Close())
	check(t, os.RemoveAll(filepath.Join(path, "Away")))
	files, err := filepath.Glob(filepath.Join(path, "Damaged", "*.data"))
	check(t, err)
	content, err := os.ReadFile(files[0])
	check(t, err)
	for index := 100; index < len(content); index++ { // Behind the header, so that the collection can be opened.
		content[index] ^= 0x55
	}
	check(t, os.WriteFile(files[0], content, 0o644))
	f = open(t, disk.System{}, path, plain)
	if opened, err := f.Collection("Damaged"); err == nil {
		_, _ = opened.Read("apple")
		if _, err := opened.Count(func() error { return nil }); err == nil {
			t.Fatal("the damage was not noticed")
		}
	}
	for _, name := range []string{"Fruits", "Away", "Damaged"} {
		check(t, f.Delete(name))
	}
	for range 2 {
		for name, want := range map[string]folder.Deletion{
			"Fruits": {Documents: 3, IsCounted: true}, "Moved": {IsAbsent: true}, "Away": {IsAbsent: true}, "Damaged": {},
		} {
			got := deletionOf(t, f, name)
			if got.Documents != want.Documents || got.IsCounted != want.IsCounted || got.IsAbsent != want.IsAbsent {
				t.Errorf("the deletion of %s is %+v, want %+v", name, got, want)
			}
		}
		f = reopen(t, disk.System{}, f, path)
	}
}

// If the list could not be written, it can still say that a collection is gone that is in use again.
func TestMarkOfCollectionInUse(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	copied := filepath.Join(t.TempDir(), "copied")
	copyTo(t, copied, filepath.Join(path, "Fruits"))
	deletedAt := deletionOf(t, f, "Fruits").DeletedAt
	check(t, f.Remove("Fruits", always))
	check(t, f.Close())
	copyTo(t, filepath.Join(path, "Fruits"), copied)
	f = open(t, hookedDisk{disk.System{}, func(operation, created string) error {
		if operation == "create" && strings.HasSuffix(created, ".new") {
			return os.ErrPermission
		}
		return nil
	}}, path, plain)
	if _, err := f.Collection("Fruits"); err != nil {
		t.Fatal(err)
	}
	expectMark(t, "in use", f, "Fruits", register.Entry{State: register.Live, FinalDeletedAt: deletedAt})
}
