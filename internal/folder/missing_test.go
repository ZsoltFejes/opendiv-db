package folder_test

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// absences has all ways in which a collection can be missing. The functions return what brings it back.
var absences = map[string]func(t *testing.T, path string) (bringBack func()){
	"no folder": func(t *testing.T, path string) func() {
		check(t, os.Rename(path, path+".away"))
		return func() { check(t, os.Rename(path+".away", path)) }
	},
	"empty folder": func(t *testing.T, path string) func() {
		check(t, errors.Join(os.Rename(path, path+".away"), os.Mkdir(path, 0o755)))
		return func() { check(t, errors.Join(os.Remove(path), os.Rename(path+".away", path))) }
	},
	"only the lock": func(t *testing.T, path string) func() {
		check(t, os.Rename(path, path+".away"))
		writeFile(t, "", path, shelf.LockName)
		return func() { check(t, errors.Join(os.RemoveAll(path), os.Rename(path+".away", path))) }
	},
	"only files of others": func(t *testing.T, path string) func() {
		check(t, os.Rename(path, path+".away"))
		writeFile(t, "other", path, "notes.txt")
		return func() { check(t, errors.Join(os.RemoveAll(path), os.Rename(path+".away", path))) }
	},
	"link that leads nowhere": func(t *testing.T, path string) func() {
		check(t, errors.Join(os.Rename(path, path+".away"), os.Symlink(path+".nowhere", path)))
		return func() { check(t, errors.Join(os.Remove(path), os.Rename(path+".away", path))) }
	},
	"a file": func(t *testing.T, path string) func() {
		check(t, os.Rename(path, path+".away"))
		writeFile(t, "other", path)
		return func() { check(t, errors.Join(os.Remove(path), os.Rename(path+".away", path))) }
	},
}

// If nobody deleted a collection, an empty mount point must not become a new one, and nobody must take it for a deleted one.
func TestMissingCollection(t *testing.T) {
	for name, takeAway := range absences {
		for _, collection := range []string{"Fruits", ".fruits"} { // A hidden one is reported too, because it was one for certain.
			t.Run(name+", "+collection, func(t *testing.T) {
				path := t.TempDir()
				f := open(t, disk.System{}, path, plain)
				create(t, f, collection)
				check(t, f.Close())
				bringBack := takeAway(t, filepath.Join(path, collection))
				check(t, os.Rename(filepath.Join(path, collection+".away"), filepath.Join(path+".away")))
				for range 2 {
					f = open(t, disk.System{}, path, plain)
					before := everythingIn(t, path)
					expectError(t, f, collection, folder.ErrMissing, shelf.ErrUnavailable)
					f.LookAgain()
					f.LookNow()
					expectStates(t, f, "!"+collection)
					expectUnchanged(t, path, before)
					check(t, f.Close())
				}
				f = open(t, disk.System{}, path, plain)
				check(t, os.Rename(path+".away", filepath.Join(path, collection+".away")))
				bringBack()
				f.LookNow()
				expectCollection(t, f, collection)
				expectStates(t, f, collection)
			})
		}
	}
}

func TestDeleteMissingCollection(t *testing.T) {
	for name, takeAway := range absences {
		t.Run(name, func(t *testing.T) {
			top := t.TempDir()
			path := filepath.Join(top, "db")
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Close())
			_ = takeAway(t, filepath.Join(path, "Fruits"))
			check(t, os.RemoveAll(filepath.Join(path, "Fruits.away")))
			f = open(t, disk.System{}, path, plain)
			check(t, f.Delete("Fruits"))
			expectDeleted(t, f, "Fruits")
			check(t, f.Restore("Fruits"))
			expectError(t, f, "Fruits", folder.ErrMissing)
			check(t, f.Delete("Fruits"))
			f = reopen(t, disk.System{}, f, path)
			expectDeleted(t, f, "Fruits")
			expectStates(t, f)
			before := everythingIn(t, filepath.Join(path))
			err := f.Remove("Fruits", always)
			// Only if there is certainly no folder, nothing is left to be removed.
			if isGone := name == "no folder" || name == "only the lock"; isGone != (err == nil) {
				t.Errorf("Remove returned %v", err)
			}
			if err != nil {
				for path, content := range before {
					if filepath.Dir(path) != filepath.Join(top, "db") { // The list changed.
						if got, err := os.ReadFile(path); err == nil && string(got) != content {
							t.Errorf("%s has changed", path)
						}
					}
				}
				expectDeletions(t, f, "!Fruits")
			}
		})
	}
}

// LookAgain is what lists of collections use, so whoever only asks for these finds out when the folder is back.
func TestMissingCollectionIsBack(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	check(t, os.Rename(filepath.Join(path, "Fruits"), path+".away"))
	f = lock(t, disk.System{}, path)
	var arrived []string
	f.NotifyArrivals(func(name string) { arrived = append(arrived, name) })
	check(t, f.OpenCollections(plain))
	expectStates(t, f, "!Fruits")
	check(t, os.Rename(path+".away", filepath.Join(path, "Fruits")))
	time.Sleep(1100 * time.Millisecond)
	f.LookAgain()
	expectStates(t, f, "Fruits")
	if len(arrived) != 1 {
		t.Errorf("%q were announced, want Fruits", arrived)
	}
}

func TestMissingOnSimulatedDisk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		f := open(t, d, "db", plain)
		create(t, f, "Fruits")
		check(t, f.Close())
		entries, err := d.Entries("db/Fruits")
		check(t, err)
		for _, entry := range entries {
			check(t, d.Remove("db/Fruits/"+entry.Name))
		}
		f = open(t, d, "db", plain)
		expectError(t, f, "Fruits", folder.ErrMissing)
		check(t, d.RemoveFolder("db/Fruits"))
		time.Sleep(time.Hour)
		expectError(t, f, "Fruits", folder.ErrMissing)
		expectOccupied(t, f, "fruits", "Fruits")
		if _, err := d.Entries("db/Fruits"); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the folder was created again: %v", err)
		}
		check(t, f.Close())
	})
}

// A collection that somebody copied into the database is known as soon as it is open, also if the program ends in a crash.
func TestCopiedCollectionIsKnownAtOnce(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	for _, name := range register.FileNames {
		check(t, d.Remove("db/"+name))
	}
	check(t, register.Create(d, "db", nil))
	open(t, d, "db", plain)
	d.Restart()
	entries, err := d.Entries("db/Fruits")
	check(t, err)
	for _, entry := range entries {
		check(t, d.Remove("db/Fruits/"+entry.Name))
	}
	expectError(t, open(t, d, "db", plain), "Fruits", folder.ErrMissing)
}

// Without the list, deleted collections would be in use again, and nobody would hear of missing ones. So every database has one from the start,
// and nobody may take a lost list for a new database.
func TestMissingList(t *testing.T) {
	const (
		isLost    = "the list of the collections is missing. \"opendivdb rebuild-list\" or RebuildList writes it again"
		isUnknown = "the list of the collections is missing, and nobody can say whether \"Volume\" is a collection. " +
			"Bring its folder back, for example by mounting its volume, or move it away if it is none: "
	)
	withCollection := func(t *testing.T, path string) {
		copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", plain))
	}
	withUnreadable := func(names ...string) func(t *testing.T, path string) {
		return func(t *testing.T, path string) {
			for _, name := range names {
				check(t, os.Symlink("nowhere", filepath.Join(path, name)))
			}
		}
	}
	for name, test := range map[string]struct {
		prepare func(t *testing.T, path string)
		// problem is the beginning of the error, and empty if the database can be opened.
		problem string
	}{
		"a collection": {withCollection, isLost},
		"a collection without a journal": {func(t *testing.T, path string) {
			withCollection(t, path)
			for _, file := range filesOf(t, filepath.Join(path, "Fruits"), journal.Suffix) {
				check(t, os.Remove(file))
			}
		}, isLost},
		"a folder that cannot be read": {withUnreadable("Volume"), isUnknown},
		"a collection and a folder that cannot be read": {func(t *testing.T, path string) {
			withCollection(t, path)
			withUnreadable("Another", "Volume")(t, path)
		}, isLost},
		"folders of other programs that cannot be read": {withUnreadable(".Volume", "Volume.tmp", folder.LostAndFound), ""},
		"nothing": {func(*testing.T, string) {}, ""},
		"files of others": {func(t *testing.T, path string) {
			writeFile(t, "other", path, "notes.txt")
			writeFile(t, "other", path, "Notes", "notes.txt")
		}, ""},
		"an empty folder":  {func(t *testing.T, path string) { check(t, os.Mkdir(filepath.Join(path, "Fruits"), 0o755)) }, ""},
		"only a lock file": {func(t *testing.T, path string) { writeFile(t, "", path, "Fruits", shelf.LockName) }, ""},
		"a name that no collection has": {func(t *testing.T, path string) {
			copyTo(t, filepath.Join(path, folder.LostAndFound), elsewhere(t, "Fruits", plain))
		}, ""},
	} {
		for _, isReplica := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, replica %t", name, isReplica), func(t *testing.T) {
				path := t.TempDir()
				test.prepare(t, path)
				f := lock(t, disk.System{}, path)
				if isReplica {
					f.SetReplica()
				}
				before := everythingIn(t, path)
				err := f.OpenCollections(plain)
				if test.problem != "" {
					if errors.Is(err, folder.ErrListMissing) != (test.problem == isLost) || !errors.Is(err, shelf.ErrUnavailable) || !strings.HasPrefix(err.Error(), test.problem) {
						t.Errorf("OpenCollections returned %v, want ErrUnavailable with the text %s", err, test.problem)
					}
					expectUnchanged(t, path, before)
					return
				}
				check(t, err)
				if _, isThere, err := register.Read(disk.System{}, path); err != nil || !isThere {
					t.Errorf("there is a list: %t, %v", isThere, err)
				}
			})
		}
	}
}

// No collection can have a name that is not UTF-8, so the files in such a folder do not say that a list was lost.
func TestMissingListNextToInvalidName(t *testing.T) {
	d := newDisk(1)
	check(t, errors.Join(d.CreateFolder("db"), d.CreateFolder("db/caf\xe9")))
	d.SetContent("db/caf\xe9/0000000001"+journal.Suffix, []byte{})
	create(t, open(t, d, "db", plain), "Fruits")
}

// A database without a list could not be opened any more as soon as it has a collection.
func TestFirstListCannotBeWritten(t *testing.T) {
	path := t.TempDir()
	isFull := true
	d := hookedDisk{disk.System{}, func(operation, path string) error {
		if isFull && operation == "create" && strings.Contains(path, register.FileNames[0]) {
			return syscall.ENOSPC
		}
		return nil
	}}
	f := lock(t, d, path)
	if err := f.OpenCollections(plain); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("OpenCollections returned %v, want ENOSPC", err)
	}
	check(t, f.Close())
	isFull = false
	create(t, open(t, d, path, plain), "Fruits")
}

// What is in another folder in the place of the database does not show that this one has lost its list.
func TestMissingListInReplacedFolder(t *testing.T) {
	for name, fill := range map[string]func(path string){
		"a collection": func(path string) { copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", plain)) },
		"a folder that cannot be read": func(path string) {
			check(t, errors.Join(os.Mkdir(path, 0o755), os.Symlink("nowhere", filepath.Join(path, "Fruits"))))
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			f := lock(t, disk.System{}, path)
			check(t, os.Rename(path, path+".away"))
			fill(path)
			before := everythingIn(t, path)
			if err := f.OpenCollections(plain); !errors.Is(err, folder.ErrReplaced) || errors.Is(err, folder.ErrListMissing) {
				t.Errorf("OpenCollections returned %v, want ErrReplaced", err)
			}
			expectUnchanged(t, path, before)
		})
	}
}

// A disk that does not tell letter case apart leads to a similar folder, which is not the missing one.
func TestMissingCollectionWithSimilarFolder(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Close())
			check(t, os.Rename(filepath.Join(path, "Fruits"), filepath.Join(path, "fruits")))
			testdamage.List(t, disk.System{}, path, "fruits", testdamage.InUse)
			expectAbsent(t, path, "Fruits")
			f = open(t, disk.System{}, path, plain)
			f.LookNow()
			expectStates(t, f, "!Fruits", "fruits")
			expectError(t, f, "Fruits", folder.ErrMissing)
			check(t, f.Delete("fruits")) // Now nobody has the files open.
			f.LookNow()
			expectStates(t, f, "!Fruits")
			expectError(t, f, "Fruits", folder.ErrMissing)
			check(t, f.Restore("fruits"))
			check(t, f.Delete("Fruits"))
			expectStates(t, f, "fruits")
		})
	}
}

// In a replica, a collection that is copied again into the place of its volume would hide that something is missing.
func TestMissingInReplica(t *testing.T) {
	for name, takeAway := range absences {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			f := openReplica(t, disk.System{}, path)
			for _, name := range []string{"Orders", "Nuts", "Herbs", "Fruits"} {
				create(t, f, name)
			}
			takeOver(t, f, map[string]register.Entry{"Herbs": deletedFirst})
			check(t, f.Close())
			for _, name := range []string{"Nuts", "Herbs", "Fruits"} {
				_ = takeAway(t, filepath.Join(path, name))
				check(t, os.RemoveAll(filepath.Join(path, name+".away")))
			}
			testdamage.List(t, disk.System{}, path, folder.LostAndFound, live) // No collection has this name.
			before := everythingIn(t, path)
			expectAbsent(t, path, "Fruits", "Nuts")
			expectUnchanged(t, path, before)
			f = openReplica(t, disk.System{}, path)
			before = everythingIn(t, path)
			expectStates(t, f, "!Fruits", "!Nuts", "Orders")
			expectError(t, f, "Fruits", folder.ErrMissing, shelf.ErrUnavailable)
			expectOccupied(t, f, "fruits", "Fruits")
			expectUnchanged(t, path, before)
		})
	}
}

// Whoever has no permission to read the folder does not know what is in it.
func TestUnreadableIsNotMissing(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	check(t, os.Chmod(filepath.Join(path, "Fruits"), 0))
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(path, "Fruits"), 0o755) })
	if _, err := os.ReadDir(filepath.Join(path, "Fruits")); err == nil {
		t.Skip("this user can read everything")
	}
	expectAbsent(t, path)
	f = open(t, disk.System{}, path, plain)
	expectError(t, f, "Fruits", shelf.ErrUnavailable, fs.ErrPermission)
	if _, err := f.Collection("Fruits"); errors.Is(err, folder.ErrMissing) {
		t.Errorf("the error is %v, but the collection is not missing", err)
	}
}

// expectAbsent checks what Absent returns for a database that nobody uses.
func expectAbsent(t *testing.T, path string, want ...string) {
	t.Helper()
	f := lock(t, disk.System{}, path)
	if absent, err := f.Absent(); err != nil || !slices.Equal(absent, want) {
		t.Errorf("Absent returned %q, %v, want %q", absent, err, want)
	}
	check(t, f.Close())
}

// Another folder in the place of the database says nothing about the collections.
func TestAbsentInReplacedFolder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	f = lock(t, disk.System{}, path)
	check(t, errors.Join(os.Rename(path, path+".away"), os.Mkdir(path, 0o755)))
	if absent, err := f.Absent(); !errors.Is(err, folder.ErrReplaced) {
		t.Errorf("Absent returned %q, %v, want ErrReplaced", absent, err)
	}
}
