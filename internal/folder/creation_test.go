package folder_test

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// begun is what the list has of a collection while it is created.
var begun = register.Entry{State: register.Live, IsNew: true}

// setListed changes the list of a database that nobody uses.
func setListed(t testing.TB, d disk.Disk, path, name string, entry register.Entry) {
	t.Helper()
	list, err := register.Load(d, path)
	check(t, err)
	check(t, list.Change(func(entries map[string]register.Entry) { entries[name] = entry }))
	check(t, list.Close())
}

// readListed returns what the files of the list have, also while somebody uses the database.
func readListed(t testing.TB, d disk.Disk, path, name string) register.Entry {
	t.Helper()
	entries, _, err := register.Read(d, path)
	check(t, err)
	return entries[name]
}

// Without the entry, nobody would know after a crash that the files are from this database.
func TestCreationIsListedFirst(t *testing.T) {
	gone := register.Entry{State: register.Gone, DeletedAt: first, FinalDeletedAt: first}
	for name, one := range map[string]struct {
		before      register.Entry
		hasLockFile bool
	}{"a new name": {}, "a name that was deleted": {before: gone}, "a removal without its last step": {gone, true}} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(1)
			check(t, open(t, d, "db", plain).Close())
			if one.before != (register.Entry{}) {
				setListed(t, d, "db", "Fruits", one.before)
			}
			want := register.Entry{State: register.Live, IsNew: true, FinalDeletedAt: one.before.FinalDeletedAt}
			isCreating, files := false, 0
			f := open(t, hookedDisk{d, func(operation, path string) error {
				if (operation == "create" || operation == "lock") && isCreating && strings.HasPrefix(path, "db/Fruits/") {
					files++
					if entry := readListed(t, d, "db", "Fruits"); entry != want {
						t.Errorf("before %s is created, the list has %+v, want %+v", path, entry, want)
					}
				}
				return nil
			}}, "db", plain)
			if one.hasLockFile { // The next start would remove it.
				check(t, d.CreateFolder("db/Fruits"))
				d.SetContent("db/Fruits/"+shelf.LockName, []byte{})
			}
			isCreating = true
			created, err := f.CreateCollection("Fruits")
			check(t, err)
			if files < 3 {
				t.Errorf("%d files were created, want at least three", files)
			}
			want.IsNew, want.ID = false, created.ID()
			if entry := readListed(t, d, "db", "Fruits"); entry != want {
				t.Errorf("after the creation, the list has %+v, want %+v", entry, want)
			}
		})
	}
}

// The program is stopped twice: while it creates a collection, and while the next one opens the database, creates the collection again and
// writes to it.
func TestCreationAfterEveryInterruption(t *testing.T) {
	for how, interrupt := range map[string]func(d *simulated.Disk){"killed": (*simulated.Disk).Restart, "power failure": (*simulated.Disk).FailPower} {
		for _, others := range [][]string{nil, {"Orders"}} {
			for creating, isCreated := 0, false; !isCreated; creating++ {
				d := newDisk(uint64(creating))
				f := open(t, d, "db", flushing)
				for _, name := range others {
					create(t, f, name)
				}
				d.StopAfter(creating)
				_, err := f.CreateCollection("Fruits")
				isCreated = err == nil
				interrupt(d)
				for repeating, isWritten := 0, false; !isWritten; repeating++ {
					again := d.Clone(rand.New(rand.NewPCG(uint64(creating), uint64(repeating))))
					again.StopAfter(repeating)
					isWritten = createAgain(again)
					interrupt(again)
					expectAfterCreation(t, again, isWritten)
					if t.Failed() {
						t.Fatalf("%s after %d and %d operations, with the other collections %q", how, creating, repeating, others)
					}
				}
			}
		}
	}
}

// createAgain reports whether a write to the collection was confirmed.
func createAgain(d disk.Disk) (isWritten bool) {
	f, err := folder.Lock(d, "db")
	if err != nil {
		return false
	}
	if err := f.OpenCollections(flushing); err != nil {
		return false
	}
	created, err := f.CreateCollection("Fruits")
	if err != nil {
		return false
	}
	_, err = created.Write("apple", []byte("Fruits"))
	return err == nil
}

func expectAfterCreation(t *testing.T, d *simulated.Disk, isWritten bool) {
	t.Helper()
	f := open(t, d, "db", flushing)
	for _, state := range f.States() {
		if state.Err != nil {
			t.Errorf("the state is %v", state)
		}
	}
	if isWritten {
		expectCollection(t, f, "Fruits")
	} else {
		create(t, f, "Fruits")
	}
	check(t, f.Close())
	files, err := d.Entries("db/Fruits")
	check(t, err)
	for _, file := range files {
		check(t, d.Remove("db/Fruits/"+file.Name))
	}
	check(t, d.RemoveFolder("db/Fruits"))
	f = open(t, d, "db", flushing)
	expectError(t, f, "Fruits", folder.ErrMissing)
	check(t, f.Close())
}

// Nobody could write to it, so nothing is missing.
func TestUnfinishedCreationIsNotMissing(t *testing.T) {
	for name, hasFolder := range map[string]bool{"no folder": false, "an empty folder": true} {
		for role, openIt := range map[string]func(testing.TB, disk.Disk, string) *folder.Folder{
			"main copy": func(t testing.TB, d disk.Disk, path string) *folder.Folder { return open(t, d, path, plain) },
			"replica":   openReplica,
		} {
			t.Run(name+" in a "+role, func(t *testing.T) {
				path := t.TempDir()
				newDatabase(t, path)
				setListed(t, disk.System{}, path, "Fruits", begun)
				if hasFolder {
					check(t, os.Mkdir(filepath.Join(path, "Fruits"), 0o755))
				}
				expectAbsent(t, path)
				f := openIt(t, disk.System{}, path)
				expectStates(t, f)
				expectMissing(t, f, "Fruits")
				if err := f.Delete("Fruits"); !errors.Is(err, shelf.ErrNotFound) {
					t.Errorf("Delete returned %v, want ErrNotFound", err)
				}
				if hasFolder {
					create(t, f, "Fruits")
				} else {
					create(t, f, "fruits") // Nothing can come back, so the name is not taken.
				}
			})
		}
	}
}

// The creation was interrupted when all files were there. If the list says nothing else before somebody writes, documents could go missing
// later without anybody noticing.
func TestFinishedCreationMustBeListed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		f := open(t, d, "db", plain)
		created, err := f.CreateCollection("Fruits")
		check(t, err)
		id := created.ID()
		create(t, f, "Orders")
		check(t, f.Close())
		setListed(t, d, "db", "Fruits", begun)
		setListed(t, d, "db", "Orders", register.Entry{State: register.Live, ID: [16]byte{1}})
		isFull, attempts := true, 0
		f = open(t, hookedDisk{d, func(operation, path string) error {
			if isFull && operation == "create" && strings.Contains(path, register.FileNames[0]) {
				attempts++
				return syscall.ENOSPC
			}
			return nil
		}}, "db", plain)
		for attempt := range 2 {
			before := attempts
			expectError(t, f, "Fruits", shelf.ErrUnavailable, syscall.ENOSPC)
			expectStates(t, f, "!Fruits", "Orders") // The list knows already that Orders must be there.
			if (attempts > before) != (attempt > 0) {
				t.Errorf("there were %d attempts to write the list, want none in the first second", attempts-before)
			}
			time.Sleep(time.Second)
		}
		isFull = false
		create(t, f, "Fruits")
		if entry := readListed(t, d, "db", "Fruits"); entry != (register.Entry{State: register.Live, ID: id}) {
			t.Errorf("the list has %+v, want the ID %x", entry, id)
		}
	})
}

// Nobody could write to the collection, so neither deleting it nor what an attempt removed makes it one that has lost its files.
func TestFailedCreationCanGoOn(t *testing.T) {
	for name, between := range map[string]func(t *testing.T, f *folder.Folder, d *simulated.Disk){
		"at once": func(*testing.T, *folder.Folder, *simulated.Disk) {},
		"after deleting and restoring": func(t *testing.T, f *folder.Folder, _ *simulated.Disk) {
			check(t, errors.Join(f.Delete("Fruits"), f.Restore("Fruits")))
		},
		"without its folder": func(t *testing.T, _ *folder.Folder, d *simulated.Disk) {
			check(t, errors.Join(d.Remove("db/Fruits/"+shelf.LockName), d.RemoveFolder("db/Fruits")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newDisk(1)
				refused := ".journal"
				f := open(t, hookedDisk{d, func(operation, path string) error {
					if refused != "" && operation == "create" && strings.HasPrefix(path, "db/Fruits/") && strings.HasSuffix(path, refused) {
						return syscall.ENOSPC
					}
					return nil
				}}, "db", plain)
				if _, err := f.CreateCollection("Fruits"); !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("CreateCollection returned %v, want ENOSPC", err)
				}
				for _, refused = range []string{".journal", ".data"} { // The second attempt removes the data file of the first.
					time.Sleep(time.Second)
					expectError(t, f, "Fruits", shelf.ErrUnavailable, syscall.ENOSPC)
				}
				if files := contentsOf(t, d, "db/Fruits"); len(files) != 1 {
					t.Fatalf("the folder has %d files, want only the lock file", len(files))
				}
				between(t, f, d)
				refused = ""
				time.Sleep(time.Second)
				create(t, f, "Fruits")
				expectCollection(t, reopen(t, d, f, "db"), "Fruits")
			})
		})
	}
}

// If files were there that no creation of this database made, nobody may create a collection in their place.
func TestFilesOfOthersAreGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		check(t, open(t, d, "db", plain).Close())
		check(t, d.CreateFolder("db/Fruits"))
		d.SetContent("db/Fruits/old.json", []byte("{}"))
		f := open(t, d, "db", plain)
		expectStates(t, f, "!Fruits")
		check(t, d.Remove("db/Fruits/old.json"))
		time.Sleep(time.Second)
		expectError(t, f, "Fruits", shelf.ErrUnavailable)
		if files := contentsOf(t, d, "db/Fruits"); len(files) > 0 {
			t.Errorf("the folder has %d files, want none", len(files))
		}
	})
}

// A folder that has data files, but no journal, can be a damaged collection with documents. If it is not in the list, nobody knows whether
// anybody wrote to it.
func TestUnlistedFilesAreNoNewCreation(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	for path := range contentsOf(t, d, "db/Fruits") {
		if strings.HasSuffix(path, ".journal") {
			check(t, d.Remove(path))
		}
	}
	check(t, register.Remove(d, "db"))
	check(t, register.Create(d, "db", nil))
	f = open(t, hookedDisk{d, func(operation, path string) error {
		if operation == "create" && strings.Contains(path, register.FileNames[0]) && readListed(t, d, "db", "Fruits").IsNew {
			t.Error("the list says that nobody could write to the collection")
		}
		return nil
	}}, "db", plain)
	check(t, f.Close())
	if entry := readListed(t, d, "db", "Fruits"); !entry.IsExpected() {
		t.Errorf("the list has %+v, want a collection in use", entry)
	}
}

// Whatever is in the folder, nobody could write to it through this database.
func TestUnusableCreationIsNotMissing(t *testing.T) {
	path, settings := t.TempDir(), withKeys(newKeys(t, "a"))
	f := open(t, disk.System{}, path, settings)
	create(t, f, "Orders")
	check(t, f.Close())
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, "b"))))
	setListed(t, disk.System{}, path, "Fruits", begun)
	f = open(t, disk.System{}, path, settings)
	expectStates(t, f, "!Fruits", "Orders")
	check(t, f.Close())
	if entry := readListed(t, disk.System{}, path, "Fruits"); entry != begun {
		t.Errorf("the list has %+v, want %+v", entry, begun)
	}
	check(t, os.RemoveAll(filepath.Join(path, "Fruits")))
	f = open(t, disk.System{}, path, settings)
	expectMissing(t, f, "Fruits")
	create(t, f, "Fruits")
}

// A creation that was interrupted says nothing about the key, so it must not hide that the key does not fit the deleted collection.
func TestUnfinishedCreationHidesNoWrongKey(t *testing.T) {
	for name, prepare := range map[string]func(path string) error{
		"no folder":       func(string) error { return nil },
		"an empty folder": func(path string) error { return os.Mkdir(path, 0o755) },
		"the lock file": func(path string) error {
			return errors.Join(os.Mkdir(path, 0o755), os.WriteFile(filepath.Join(path, shelf.LockName), nil, 0o644))
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			f := open(t, disk.System{}, path, withKeys(newKeys(t, "a")))
			create(t, f, "Orders")
			check(t, f.Delete("Orders"))
			check(t, f.Close())
			setListed(t, disk.System{}, path, "Fruits", begun)
			check(t, prepare(filepath.Join(path, "Fruits")))
			f = lock(t, disk.System{}, path)
			if err := f.OpenCollections(withKeys(newKeys(t, "b"))); !errors.Is(err, record.ErrWrongKey) {
				t.Errorf("OpenCollections returned %v, want ErrWrongKey", err)
			}
			check(t, f.Close())
			create(t, open(t, disk.System{}, path, withKeys(newKeys(t, "a"))), "Fruits")
		})
	}
}

// The main copy deletes a collection that this replica was just about to create.
func TestDeletionAfterUnfinishedCreation(t *testing.T) {
	path := t.TempDir()
	newDatabase(t, path)
	setListed(t, disk.System{}, path, "Fruits", begun)
	f := openReplica(t, disk.System{}, path)
	takeOver(t, f, fruits(deletedFirst))
	if entry := listed(t, f)["Fruits"]; entry != (register.Entry{State: register.Deleted, DeletedAt: first, IsAbsent: true}) {
		t.Errorf("the list has %+v, want a deleted collection without files", entry)
	}
	takeOver(t, f, fruits(live))
	expectError(t, f, "Fruits", folder.ErrMissing)
}
