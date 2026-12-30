package folder_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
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
	open(t, d, "db", plain)
	d.Restart()
	entries, err := d.Entries("db/Fruits")
	check(t, err)
	for _, entry := range entries {
		check(t, d.Remove("db/Fruits/"+entry.Name))
	}
	expectError(t, open(t, d, "db", plain), "Fruits", folder.ErrMissing)
}

// A disk that does not tell letter case apart leads to a similar folder, which is not the missing one.
func TestMissingCollectionWithSimilarFolder(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Close())
			check(t, os.Rename(filepath.Join(path, "Fruits"), filepath.Join(path, "fruits")))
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
			list, err := register.Load(disk.System{}, path)
			check(t, err)
			check(t, list.Change(func(entries map[string]register.Entry) { entries[folder.LostAndFound] = live })) // No collection has this name.
			check(t, list.Close())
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
