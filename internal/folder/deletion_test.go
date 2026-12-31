package folder_test

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func always(folder.Deletion) bool { return true }

func never(folder.Deletion) bool { return false }

// expectDeleted expects that a collection can neither be read nor written, and that nobody takes that for something else.
func expectDeleted(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	expectError(t, f, name, folder.ErrDeleted)
	if _, err := f.Collection(name); errors.Is(err, shelf.ErrNotFound) || errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, shelf.ErrClosed) {
		t.Errorf("the error of the deleted collection %q is %v, which is another one too", name, err)
	}
	for _, state := range f.States() {
		if state.Name == name {
			t.Errorf("States has the deleted collection %q", name)
		}
	}
}

// expectDeletions expects these names in Deletions. A name that begins with ! stands for a collection whose files are being removed.
func expectDeletions(t testing.TB, f *folder.Folder, wanted ...string) {
	t.Helper()
	var found []string
	for _, deleted := range f.Deletions() {
		if deleted.IsRemoving {
			found = append(found, "!"+deleted.Name)
		} else {
			found = append(found, deleted.Name)
		}
	}
	if !slices.Equal(found, wanted) {
		t.Errorf("Deletions returned %q, want %q", found, wanted)
	}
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

// plainFor returns settings without encryption for one collection, and with it for all others.
func plainFor(name string, keys record.Keys) func(string) shelf.Settings {
	return func(collection string) shelf.Settings {
		if collection == name {
			return plain(name)
		}
		return shelf.Settings{Keys: keys}
	}
}

func reopen(t testing.TB, d disk.Disk, before *folder.Folder, path string) *folder.Folder {
	t.Helper()
	check(t, before.Close())
	return open(t, d, path, plain)
}

func TestDeleteAndRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		f := open(t, d, "db", plain)
		used := create(t, f, "Fruits")
		create(t, f, "Orders")
		for round := range 3 {
			check(t, f.Delete("Fruits"))
			check(t, f.Delete("Fruits"))
			if _, err := used.Write("pear", []byte("1")); !errors.Is(err, shelf.ErrClosed) {
				t.Errorf("a write after the deletion returned %v, want ErrClosed", err)
			}
			for range 2 {
				expectDeleted(t, f, "Fruits")
				expectDeletions(t, f, "Fruits")
				expectStates(t, f, "Orders")
				expectCollection(t, f, "Orders")
				time.Sleep(time.Second)
				f.LookAgain()
				if round > 0 {
					f = reopen(t, d, f, "db")
				}
			}
			check(t, f.Restore("Fruits"))
			check(t, f.Restore("Fruits"))
			expectCollection(t, f, "Fruits")
			expectDeletions(t, f)
			expectStates(t, f, "Fruits", "Orders")
			f = reopen(t, d, f, "db")
			expectCollection(t, f, "Fruits")
			used, _ = f.Collection("Fruits")
		}
	})
}

func TestDeleteWhatIsNotThere(t *testing.T) {
	path := t.TempDir()
	writeFile(t, "other", path, ".cache", "file")
	check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	before := everythingIn(t, path)
	for _, name := range []string{"Fruits", "Orders", "Empty", ".cache"} {
		for operation, err := range map[string]error{"Delete": f.Delete(name), "Restore": f.Restore(name)} {
			if !errors.Is(err, shelf.ErrNotFound) {
				t.Errorf("%s(%q) returned %v, want ErrNotFound", operation, name, err)
			}
		}
	}
	for _, name := range []string{"", "a/b", ".opendivdb-1", "\xff"} {
		for operation, err := range map[string]error{"Delete": f.Delete(name), "Restore": f.Restore(name)} {
			if !errors.Is(err, folder.ErrInvalidName) {
				t.Errorf("%s(%q) returned %v, want ErrInvalidName", operation, name, err)
			}
		}
	}
	expectUnchanged(t, path, before)
	expectDeletions(t, f)
}

// A collection that is there but cannot be opened can be deleted, and comes back as it was.
func TestDeleteUnusable(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plainFor("Orders", newKeys(t, "a")))
	create(t, f, "Fruits")
	create(t, f, "Orders")
	check(t, f.Close())
	f = open(t, disk.System{}, path, plainFor("Orders", newKeys(t, "b")))
	expectStates(t, f, "!Fruits", "Orders")
	check(t, f.Delete("Fruits"))
	expectDeleted(t, f, "Fruits")
	if deleted := deletionOf(t, f, "Fruits"); deleted.IsAbsent || deleted.IsCounted {
		t.Errorf("the deletion is %+v, but there are files, and nobody can count the documents", deleted)
	}
	check(t, f.Restore("Fruits"))
	expectStates(t, f, "!Fruits", "Orders")
	expectError(t, f, "Fruits", shelf.ErrUnavailable)
}

// The name of a deleted collection stays its own, and a similar one can be the same folder.
func TestDeletedCollectionOccupiesItsName(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Delete("Fruits"))
			for range 2 {
				expectOccupied(t, f, "fruits", "Fruits")
				check(t, os.RemoveAll(filepath.Join(path, "Fruits")))
				f = reopen(t, disk.System{}, f, path)
				expectDeleted(t, f, "Fruits")
			}
			expectOccupied(t, f, "FRUITS", "Fruits")
			check(t, f.Remove("Fruits", always))
			create(t, f, "fruits")
			expectMissing(t, f, "Fruits")
		})
	}
}

func TestRemove(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	create(t, f, "Orders")
	writeFile(t, "damaged", path, "Fruits", datafile.Name(1)+".damaged")
	check(t, f.Remove("Fruits", always)) // It is not deleted.
	expectCollection(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", never))
	expectDeletions(t, f, "Fruits")
	check(t, f.Remove("Fruits", func(deleted folder.Deletion) bool {
		return deleted.Name == "Fruits" && !deleted.IsRemoving && time.Since(deleted.DeletedAt) < time.Minute
	}))
	if _, err := os.Lstat(filepath.Join(path, "Fruits")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder is still there: %v", err)
	}
	expectDeletions(t, f)
	expectMissing(t, f, "Fruits")
	f = reopen(t, disk.System{}, f, path)
	expectMissing(t, f, "Fruits")
	expectStates(t, f, "Orders")
	expectCollection(t, f, "Orders")
	// The name is free, and everything begins again.
	again, err := f.CreateCollection("Fruits")
	check(t, err)
	if _, err := again.Read("apple"); !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("a document of the removed collection is there: %v", err)
	}
	f = reopen(t, disk.System{}, f, path)
	expectStates(t, f, "Fruits", "Orders")
}

func TestRemoveLeavesWhatBelongsToOthers(t *testing.T) {
	path, volume := t.TempDir(), t.TempDir()
	check(t, os.Symlink(volume, filepath.Join(path, "Linked")))
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	create(t, f, "Linked")
	writeFile(t, "other", path, "Fruits", "notes.txt")
	writeFile(t, "other", path, "Fruits", "folder", "0000000001.data")
	for _, name := range []string{"Fruits", "Linked"} {
		check(t, f.Delete(name))
		check(t, f.Remove(name, always))
		expectMissing(t, f, name)
	}
	if _, err := f.CreateCollection("Fruits"); !strings.Contains(fmt.Sprint(err), "notes.txt") {
		t.Errorf("CreateCollection returned %v, want an error with the name of the file that is in the way", err)
	}
	expectMissing(t, f, "Fruits")
	expectStates(t, f)
	if left := everythingIn(t, filepath.Join(path, "Fruits")); len(left) != 4 {
		t.Errorf("the folder has %q, want what belongs to others", left)
	}
	if left := everythingIn(t, volume); len(left) != 1 {
		t.Errorf("the folder of the link has %q", left)
	}
	if _, err := os.Lstat(filepath.Join(path, "Linked")); err != nil {
		t.Errorf("the link is gone: %v", err)
	}
	create(t, f, "Linked")
	f = reopen(t, disk.System{}, f, path)
	expectCollection(t, f, "Linked")
	expectStates(t, f, "Linked")
	check(t, os.Remove(filepath.Join(path, "Fruits", "notes.txt")))
	create(t, f, "Fruits")
}

// If the files cannot be removed, the collection stays as it is, and can be removed later. Nobody can restore it, because files can be missing.
func TestRemovalFails(t *testing.T) {
	for name, obstacle := range map[string]func(t *testing.T, path string) (remove func()){
		"volume away": func(t *testing.T, path string) func() {
			away := filepath.Join(t.TempDir(), "away")
			check(t, errors.Join(os.Rename(path, away), os.Mkdir(path, 0o755)))
			return func() { check(t, errors.Join(os.Remove(path), os.Rename(away, path))) }
		},
		"link leads nowhere": func(t *testing.T, path string) func() {
			away := filepath.Join(t.TempDir(), "away")
			check(t, errors.Join(os.Rename(path, away), os.Symlink(away+" gone", path)))
			return func() { check(t, errors.Join(os.Remove(path), os.Rename(away, path))) }
		},
		"used by another program": func(t *testing.T, path string) func() {
			held, err := disk.System{}.Lock(filepath.Join(path, shelf.LockName))
			check(t, err)
			return func() { check(t, held.Close()) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Delete("Fruits"))
			goAway := obstacle(t, filepath.Join(path, "Fruits"))
			for range 2 {
				before := everythingIn(t, filepath.Join(path, "Fruits"))
				if err := f.Remove("Fruits", always); err == nil {
					t.Error("Remove returned no error")
				}
				expectUnchanged(t, filepath.Join(path, "Fruits"), before)
				expectDeletions(t, f, "!Fruits")
				expectDeleted(t, f, "Fruits")
				if err := f.Restore("Fruits"); !errors.Is(err, shelf.ErrNotFound) {
					t.Errorf("Restore returned %v, want ErrNotFound", err)
				}
				check(t, f.Delete("Fruits"))
				f = reopen(t, disk.System{}, f, path)
			}
			goAway()
			check(t, f.Remove("Fruits", never)) // Whether the time is over was decided before.
			expectMissing(t, f, "Fruits")
			expectDeletions(t, f)
		})
	}
}

// What is in the place of the database now belongs to somebody else.
func TestNothingIsRemovedInReplacedDatabase(t *testing.T) {
	top := t.TempDir()
	path, other := filepath.Join(top, "db"), filepath.Join(top, "other")
	for _, one := range []string{path, other} {
		f := open(t, disk.System{}, one, plain)
		create(t, f, "Fruits")
		check(t, f.Close())
	}
	f := open(t, disk.System{}, path, plain)
	check(t, f.Delete("Fruits"))
	check(t, errors.Join(os.Rename(path, path+" moved"), os.Rename(other, path)))
	before := everythingIn(t, top)
	for operation, err := range map[string]error{
		"Remove": f.Remove("Fruits", always), "Restore": f.Restore("Fruits"),
	} {
		if !errors.Is(err, folder.ErrReplaced) {
			t.Errorf("%s returned %v, want ErrReplaced", operation, err)
		}
	}
	_ = f.Close()
	expectUnchanged(t, top, before)
}

// The removal can have begun before. Then the list is not written again, and only the removal itself looks where it is.
func TestRemovalGoesOnInReplacedDatabase(t *testing.T) {
	top := t.TempDir()
	path, other := filepath.Join(top, "db"), filepath.Join(top, "other")
	for _, one := range []string{path, other} {
		f := open(t, disk.System{}, one, plain)
		create(t, f, "Fruits")
		check(t, f.Close())
	}
	f := open(t, disk.System{}, path, plain)
	check(t, f.Delete("Fruits"))
	held, err := disk.System{}.Lock(filepath.Join(path, "Fruits", shelf.LockName))
	check(t, err)
	if err := f.Remove("Fruits", always); !errors.Is(err, disk.ErrInUse) {
		t.Fatalf("Remove returned %v, want ErrInUse", err)
	}
	check(t, held.Close())
	check(t, errors.Join(os.Rename(path, path+" moved"), os.Rename(other, path)))
	before := everythingIn(t, top)
	if err := f.Remove("Fruits", always); !errors.Is(err, folder.ErrReplaced) {
		t.Errorf("Remove returned %v, want ErrReplaced", err)
	}
	expectUnchanged(t, top, before)
}

// Files can be missing as soon as the removal has begun, so nobody can restore the collection, and nobody waits to learn that.
func TestRestoreDuringRemoval(t *testing.T) {
	d := newDisk(1)
	var f *folder.Folder
	isRemoving, isTried := false, false
	waiting := make(chan error, 1)
	hooked := hookedDisk{d, func(operation, path string) error {
		switch {
		case !isRemoving:
		case operation == "create" && strings.Contains(path, register.FileNames[0]) && !isTried:
			isTried = true
			// This one finds the collection as it was before, and has to wait for the lock.
			go func() { waiting <- f.Restore("Fruits") }()
			time.Sleep(50 * time.Millisecond)
		case operation == "remove" && strings.HasPrefix(path, "db/Fruits/"):
			if err := f.Restore("Fruits"); !errors.Is(err, shelf.ErrNotFound) {
				t.Errorf("Restore during the removal returned %v, want ErrNotFound", err)
			}
			return errors.New("only for this test")
		}
		return nil
	}}
	f = open(t, hooked, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	isRemoving = true
	if err := f.Remove("Fruits", always); err == nil {
		t.Error("Remove returned no error")
	}
	if err := <-waiting; !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Restore that waited returned %v, want ErrNotFound", err)
	}
	expectDeletions(t, f, "!Fruits")
}

// A deleted collection could show whether the key is right, but nobody opens it, so waiting for it would never end.
func TestUnfinishedCollectionNextToDeleted(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Close())
	check(t, d.CreateFolder("db/Herbs"))
	d.SetContent("db/Herbs/"+shelf.LockName, []byte{})
	testdamage.List(t, d, "db", "Herbs", testdamage.Begun)
	expectStates(t, open(t, d, "db", plain), "Herbs")
}

// A letter case that the disk does not tell apart must not lead to the files of another collection.
func TestRemoveSimilarName(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Delete("Fruits"))
			check(t, f.Close())
			check(t, os.Rename(filepath.Join(path, "Fruits"), filepath.Join(path, "fruits")))
			testdamage.List(t, disk.System{}, path, "fruits", testdamage.InUse)
			f = open(t, disk.System{}, path, plain)
			check(t, f.Remove("Fruits", always))
			expectMissing(t, f, "Fruits")
			expectStates(t, f, "fruits")
			f = reopen(t, disk.System{}, f, path)
			found, err := f.Collection("fruits")
			check(t, err)
			if _, err := found.Read("apple"); err != nil {
				t.Error(err)
			}
		})
	}
}

// Somebody can put the files of a removed collection back, for example from a copy.
func TestRemovedCollectionIsPutBack(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, os.CopyFS(filepath.Join(path, "Copy"), os.DirFS(filepath.Join(path, "Fruits"))))
	check(t, f.Remove("Fruits", always))
	check(t, f.Close())
	check(t, os.Rename(filepath.Join(path, "Copy"), filepath.Join(path, "Fruits")))
	for range 2 {
		f = open(t, disk.System{}, path, plain)
		expectCollection(t, f, "Fruits")
		expectDeletions(t, f)
		check(t, f.Close())
	}
}

// A collection that somebody put back is never a leftover, also if it cannot be opened.
func TestRemovedCollectionIsPutBackWithAnotherKey(t *testing.T) {
	path, copied := t.TempDir(), filepath.Join(t.TempDir(), "copy")
	f := open(t, disk.System{}, path, withKeys(newKeys(t, "a")))
	create(t, f, "Fruits")
	create(t, f, "Orders")
	check(t, f.Delete("Fruits"))
	check(t, os.CopyFS(copied, os.DirFS(filepath.Join(path, "Fruits"))))
	check(t, f.Remove("Fruits", always))
	check(t, f.Close())
	check(t, os.Rename(copied, filepath.Join(path, "Fruits")))
	before := everythingIn(t, filepath.Join(path, "Fruits"))
	f = open(t, disk.System{}, path, func(collection string) shelf.Settings {
		if collection == "Fruits" {
			return shelf.Settings{Keys: newKeys(t, "b")}
		}
		return shelf.Settings{Keys: newKeys(t, "a")}
	})
	expectStates(t, f, "!Fruits", "Orders")
	check(t, f.Close())
	expectUnchanged(t, filepath.Join(path, "Fruits"), before)
}

// The file that is locked can be left when a removal is interrupted at its very end. That is no new collection.
func TestLeftoverOfRemovedCollection(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	check(t, f.Close())
	check(t, d.CreateFolder("db/Fruits"))
	d.SetContent("db/Fruits/"+shelf.LockName, []byte{})
	f = open(t, d, "db", plain)
	expectStates(t, f)
	expectMissing(t, f, "Fruits")
	if _, err := d.Entries("db/Fruits"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder is still there: %v", err)
	}
}

// removedWithLeftover makes a database whose removed collection still has the file that is locked, and returns a copy of all its files.
func removedWithLeftover(t testing.TB, path string) (copied map[string]string) {
	t.Helper()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	copied = map[string]string{}
	for file, content := range everythingIn(t, filepath.Join(path, "Fruits")) {
		if name := filepath.Base(file); name != "Fruits" && name != shelf.LockName {
			copied[name] = content
		}
	}
	f = open(t, disk.System{}, path, plain)
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	check(t, f.Close())
	writeFile(t, "", path, "Fruits", shelf.LockName)
	return copied
}

// Somebody can put the files of a removed collection back at any moment while the database is opened.
func TestRemovedCollectionIsPutBackDuringOpening(t *testing.T) {
	for at := 1; ; at++ {
		path := filepath.Join(t.TempDir(), "db")
		copied := removedWithLeftover(t, path)
		looks := 0
		f := open(t, hookedDisk{disk.System{}, func(operation, listed string) error {
			if operation != "list" || listed != filepath.Join(path, "Fruits") {
				return nil
			}
			if looks++; looks == at {
				for name, content := range copied {
					writeFile(t, content, listed, name)
				}
			}
			return nil
		}}, path, plain)
		check(t, f.Close())
		if looks < at {
			if at < 3 {
				t.Errorf("the folder was listed only %d times", looks)
			}
			return
		}
		expectCollection(t, open(t, disk.System{}, path, plain), "Fruits")
	}
}

// What an interrupted removal left is only removed in the database that has the lock.
func TestLeftoverInReplacedDatabase(t *testing.T) {
	for at := 1; ; at++ {
		top := t.TempDir()
		path, other := filepath.Join(top, "db"), filepath.Join(top, "other")
		removedWithLeftover(t, path)
		removedWithLeftover(t, other)
		looks := 0
		f := lock(t, hookedDisk{disk.System{}, func(operation, listed string) error {
			if operation != "list" || listed != filepath.Join(path, "Fruits") {
				return nil
			}
			if looks++; looks == at {
				return errors.Join(os.Rename(path, path+" moved"), os.Rename(other, path))
			}
			return nil
		}}, path)
		_ = f.OpenCollections(plain) // It can notice what happened.
		if looks < at {
			if at < 3 {
				t.Errorf("the folder was listed only %d times", looks)
			}
			return
		}
		if _, err := os.Stat(filepath.Join(path, "Fruits", shelf.LockName)); err != nil {
			t.Errorf("replaced before look %d, a file of the other database was removed: %v", at, err)
		}
	}
}

// The database can be replaced after the list was written and before that gets its name.
func TestListOfReplacedDatabaseStays(t *testing.T) {
	top := t.TempDir()
	path, other := filepath.Join(top, "db"), filepath.Join(top, "other")
	f := open(t, disk.System{}, other, plain)
	create(t, f, "Orders")
	check(t, f.Close())
	writeFile(t, "interrupted", other, register.FileNames[0]+".new")
	want := everythingIn(t, filepath.Join(other))
	isReplaced := false
	f = open(t, hookedDisk{disk.System{}, func(operation, created string) error {
		if isReplaced && operation == "create" && strings.HasSuffix(created, register.FileNames[1]+".new") {
			isReplaced = false
			return errors.Join(os.Rename(path, path+" moved"), os.Rename(other, path))
		}
		return nil
	}}, path, plain)
	create(t, f, "Fruits")
	isReplaced = true
	if err := f.Delete("Fruits"); !errors.Is(err, folder.ErrReplaced) {
		t.Errorf("Delete returned %v, want ErrReplaced", err)
	}
	for _, name := range register.FileNames {
		if got, err := os.ReadFile(filepath.Join(path, name)); err != nil || string(got) != want[filepath.Join(other, name)] {
			t.Errorf("%s of the other database is %q, %v", name, got, err)
		}
	}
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

func TestPassedTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		f := open(t, d, "db", plain)
		create(t, f, "Fruits")
		create(t, f, "Orders")
		expectPassed := func(when string, want ...time.Duration) {
			t.Helper()
			var got []time.Duration
			for _, deleted := range f.Deletions() {
				got = append(got, deleted.Passed)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s, %v has passed, want %v", when, got, want)
			}
		}
		started := time.Now()
		check(t, f.Delete("Fruits"))
		time.Sleep(3 * time.Hour)
		check(t, f.Delete("Orders"))
		check(t, f.Delete("Fruits"))
		expectPassed("after 3 hours", 3*time.Hour, 0)
		time.Sleep(time.Hour)
		for range 3 {
			check(t, f.NoteTime()) // Nothing counts twice.
		}
		expectPassed("after 4 hours", 4*time.Hour, time.Hour)
		check(t, f.Close())
		time.Sleep(100 * time.Hour) // It only counts while the database is open.
		f = open(t, d, "db", plain)
		expectPassed("after opening again", 4*time.Hour, time.Hour)
		time.Sleep(time.Hour)
		expectPassed("one hour later", 5*time.Hour, 2*time.Hour)
		if deletedAt := f.Deletions()[0].DeletedAt; !deletedAt.Equal(started) {
			t.Errorf("the deletion was at %v, want %v", deletedAt, started)
		}
		check(t, f.NoteTime())
		time.Sleep(time.Hour)
		d.Restart() // Only what was noted counts after a crash.
		f = open(t, d, "db", plain)
		expectPassed("after a crash", 5*time.Hour, 2*time.Hour)
		check(t, f.Restore("Fruits"))
		time.Sleep(time.Hour)
		check(t, f.Delete("Fruits"))
		expectPassed("after another deletion", 0, 3*time.Hour)
		check(t, f.Close())
	})
}

func TestUnreadableList(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Close())
	for _, name := range register.FileNames {
		writeFile(t, "damaged", path, name)
	}
	before := everythingIn(t, path)
	f = lock(t, disk.System{}, path)
	if err := f.OpenCollections(plain); !errors.Is(err, register.ErrUnreadable) || !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("OpenCollections returned %v, want ErrUnreadable and ErrUnavailable", err)
	}
	check(t, f.Close())
	expectUnchanged(t, path, before)
	rebuildList(t, path)
	expectCollection(t, open(t, disk.System{}, path, plain), "Fruits")
}

// A list from a newer version is not lost, so nobody may be told to write it again.
func TestNewerList(t *testing.T) {
	path := t.TempDir()
	check(t, register.Create(disk.System{}, path, map[string]register.Entry{"Fruits": {State: "a state of a newer version"}}))
	f := lock(t, disk.System{}, path)
	before := everythingIn(t, path)
	if err := f.OpenCollections(plain); !errors.Is(err, register.ErrNewerVersion) || errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("OpenCollections returned %v, want ErrNewerVersion and not ErrUnavailable", err)
	}
	check(t, f.Close())
	expectUnchanged(t, path, before)
}

// Everybody who waits for a change learns about it, but only when the new state can be seen.
func TestChangesAreAnnounced(t *testing.T) {
	d := newDisk(1)
	f := lock(t, d, "db")
	var told []string
	f.NotifyChanges(func(name string) {
		_, err := f.Collection(name)
		switch {
		case err == nil:
			told = append(told, "usable "+name)
		case errors.Is(err, folder.ErrDeleted):
			told = append(told, "deleted "+name)
		default:
			told = append(told, "missing "+name)
		}
	})
	expectTold := func(when string, want ...string) {
		t.Helper()
		if !slices.Equal(told, want) {
			t.Errorf("%s, these were announced: %q, want %q", when, told, want)
		}
		told = nil
	}
	check(t, f.OpenCollections(plain))
	create(t, f, "Fruits")
	told = nil
	check(t, f.Delete("Fruits"))
	expectTold("after the deletion", "deleted Fruits")
	check(t, f.Delete("Fruits"))
	expectTold("after another one")
	check(t, f.Restore("Fruits"))
	expectTold("after the restoration", "usable Fruits")
	check(t, f.Restore("Fruits"))
	expectTold("after another one")
	check(t, f.Delete("Fruits"))
	told = nil
	check(t, f.Remove("Fruits", never))
	expectTold("before the time is over")
	check(t, f.Remove("Fruits", always))
	expectTold("after the removal", "missing Fruits")
}

func TestDeleteOnFullDrive(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	used := create(t, f, "Fruits")
	d.SetSpace(0)
	if err := f.Delete("Fruits"); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Delete returned %v, want ENOSPC", err)
	}
	expectCollection(t, f, "Fruits")
	expectDeletions(t, f)
	d.SetSpace(-1)
	if _, err := used.Write("pear", []byte("1")); err != nil {
		t.Errorf("the collection cannot be used after a deletion that failed: %v", err)
	}
	check(t, f.Delete("Fruits"))
	d.SetSpace(0)
	if err := f.Remove("Fruits", always); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Remove returned %v, want ENOSPC", err)
	}
	expectDeletions(t, f, "Fruits")
	d.SetSpace(-1)
	f = reopen(t, d, f, "db")
	expectDeletions(t, f, "Fruits")
	d.SetSpace(0)
	if err := f.Restore("Fruits"); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Restore returned %v, want ENOSPC", err)
	}
	expectDeleted(t, f, "Fruits")
	expectDeletions(t, f, "Fruits")
	d.SetSpace(-1)
	check(t, f.Restore("Fruits"))
	expectCollection(t, f, "Fruits")
}

// A new collection that is not in the list must not be used, or nobody would notice when it is missing.
func TestNewCollectionCannotBeListed(t *testing.T) {
	for name, one := range map[string]struct {
		failing  int // which change of the list fails
		hasFiles bool
	}{"before its first file": {1, false}, "before it can be used": {2, true}} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(1)
			isCreating, changes := false, 0
			f := open(t, hookedDisk{d, func(operation, path string) error {
				if isCreating && operation == "create" && strings.Contains(path, register.FileNames[0]) {
					if changes++; changes == one.failing {
						return syscall.ENOSPC
					}
				}
				return nil
			}}, "db", plain)
			isCreating = true
			if _, err := f.CreateCollection("Fruits"); !errors.Is(err, syscall.ENOSPC) || !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("CreateCollection returned %v, want ENOSPC", err)
			}
			if files := contentsOf(t, d, "db/Fruits"); len(files) > 0 != one.hasFiles {
				t.Errorf("the folder has %d files, want some: %t", len(files), one.hasFiles)
			}
			expectStates(t, f)
			create(t, f, "Fruits")
			expectCollection(t, f, "Fruits")
		})
	}
}

func TestDeletionDuringClose(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	for operation, err := range map[string]error{
		"Delete": f.Delete("Fruits"), "Restore": f.Restore("Fruits"), "Remove": f.Remove("Fruits", always),
	} {
		if !errors.Is(err, shelf.ErrClosed) {
			t.Errorf("%s after Close returned %v, want ErrClosed", operation, err)
		}
	}
}

// Removing many files can take long, and Close must not wait for all of them.
func TestCloseStopsRemoval(t *testing.T) {
	d := newDisk(1)
	var f *folder.Folder
	var closing sync.WaitGroup
	removed, isRemoving := 0, false
	hooked := hookedDisk{d, func(operation, path string) error {
		if isRemoving && operation == "remove" && strings.HasPrefix(path, "db/Fruits/") {
			if removed++; removed == 1 {
				closing.Go(func() { check(t, f.Close()) })
				for !isClosed(f) {
					time.Sleep(time.Millisecond)
				}
			}
		}
		return nil
	}}
	f = lock(t, hooked, "db")
	var told []register.State
	f.NotifyDeletions(func(_ string, state register.State, _ error) { told = append(told, state) })
	check(t, f.OpenCollections(plain))
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	isRemoving = true
	if err := f.Remove("Fruits", always); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("Remove returned %v, want ErrClosed", err)
	}
	if !slices.Equal(told, []register.State{register.Deleted}) {
		t.Errorf("the changes are %v, want only the deletion, because the next program goes on with the removal", told)
	}
	closing.Wait()
	if removed != 1 {
		t.Errorf("%d files were removed after Close was called", removed-1)
	}
	f = open(t, d, "db", plain)
	expectDeletions(t, f, "!Fruits")
	check(t, f.Remove("Fruits", never))
	expectMissing(t, f, "Fruits")
}

// Each step is interrupted after every operation, several times in a row. The collection is as before or as after then, and the other one
// has not changed.
func TestEveryInterruptionOfDeletion(t *testing.T) {
	const live, empty, deleted, removing, gone = "live", "empty", "deleted", "removing", "gone"
	stateOf := func(t *testing.T, f *folder.Folder) string {
		t.Helper()
		found, err := f.Collection("Fruits")
		switch {
		case err == nil:
			document, err := found.Read("apple")
			if errors.Is(err, shelf.ErrNotFound) {
				return empty
			}
			if err != nil || string(document.Data) != "Fruits" {
				t.Fatalf("the document is %q, %v", document.Data, err)
			}
			return live
		case errors.Is(err, shelf.ErrNotFound):
			return gone
		case errors.Is(err, folder.ErrDeleted) && len(f.Deletions()) == 1:
			if f.Deletions()[0].IsRemoving {
				return removing
			}
			return deleted
		}
		t.Fatalf("Collection returned %v", err)
		return ""
	}
	deleteIt := func(f *folder.Folder) error { return f.Delete("Fruits") }
	removeIt := func(f *folder.Folder) error { return errors.Join(f.Delete("Fruits"), f.Remove("Fruits", always)) }
	createIt := func(f *folder.Folder) error {
		created, err := f.CreateCollection("Fruits")
		if err == nil {
			_, err = created.Write("apple", []byte("Fruits"))
		}
		return err
	}
	for name, step := range map[string]struct {
		prepare func(f *folder.Folder) error
		do      func(f *folder.Folder) error
		// possible has the state before, those between and the one after.
		possible []string
	}{
		"delete":  {func(*folder.Folder) error { return nil }, deleteIt, []string{live, deleted}},
		"restore": {deleteIt, func(f *folder.Folder) error { return f.Restore("Fruits") }, []string{deleted, live}},
		// The list must never have a collection that nobody finished creating, or it would be reported as missing.
		"create": {removeIt, createIt, []string{gone, empty, live}},
		"remove": {deleteIt, func(f *folder.Folder) error { return f.Remove("Fruits", always) }, []string{deleted, removing, gone}},
	} {
		for _, isPowerFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, power failure %t", name, isPowerFailure), func(t *testing.T) {
				rounds := uint64(1)
				if isPowerFailure {
					rounds = 15
				}
				for seed := range rounds {
					for operations, isDone := 0, false; !isDone; operations++ {
						d := newDisk(seed)
						f := open(t, d, "db", flushing)
						create(t, f, "Fruits")
						create(t, f, "Orders")
						check(t, step.prepare(f))
						check(t, f.Close())
						reached := 0
						for attempt := range 3 {
							d.StopAfter(operations + 5*attempt)
							f, err := folder.Lock(d, "db")
							if err == nil {
								if err = f.OpenCollections(flushing); err == nil {
									err = step.do(f)
								}
								_ = f.Close()
							}
							_, stopped := d.Entries("db")
							isDone = isDone || attempt == 0 && stopped == nil
							if isPowerFailure {
								d.FailPower()
							} else {
								d.Restart()
							}
							f = open(t, d.Clone(rand.New(rand.NewPCG(seed, 2))), "db", flushing)
							now := slices.Index(step.possible, stateOf(t, f))
							if now < reached || err == nil && now != len(step.possible)-1 {
								t.Fatalf("stopped after %d operations with %v, the state is %d of %q, and was %d", operations, err, now, step.possible, reached)
							}
							for _, state := range f.States() {
								if state.Err != nil {
									t.Fatalf("stopped after %d operations, %s has %v", operations, state.Name, state.Err)
								}
							}
							reached = now
							expectCollection(t, f, "Orders")
							if name == "remove" && now > 0 { // It can always be finished.
								if step.possible[now] == removing {
									check(t, f.Remove("Fruits", never))
								}
								expectMissing(t, f, "Fruits")
								create(t, f, "Fruits")
							}
							check(t, f.Close())
						}
					}
				}
			})
		}
	}
}

func TestDeletionsAtOnce(t *testing.T) {
	d := newDisk(1)
	f := open(t, d, "db", plain)
	create(t, f, "Orders")
	var group sync.WaitGroup
	for number := range 8 {
		group.Go(func() {
			for round := range 60 {
				var err error
				switch (number + round) % 6 {
				case 0, 1:
					err = f.Delete("Fruits")
				case 2:
					err = f.Restore("Fruits")
				case 3:
					err = f.Remove("Fruits", func(folder.Deletion) bool { return round%2 == 0 })
				case 4:
					err = f.NoteTime()
					f.Deletions()
					f.States()
				default:
					var used *shelf.Shelf
					if used, err = f.CreateCollection("Fruits"); err == nil {
						_, err = used.Write("apple", []byte("Fruits"))
					}
				}
				if err != nil && !errors.Is(err, shelf.ErrNotFound) && !errors.Is(err, folder.ErrDeleted) && !errors.Is(err, shelf.ErrClosed) {
					t.Errorf("an operation returned %v", err)
				}
			}
		})
	}
	group.Wait()
	expectCollection(t, f, "Orders")
	if err := f.Restore("Fruits"); err != nil && !errors.Is(err, shelf.ErrNotFound) {
		t.Error(err)
	}
	create(t, f, "Fruits")
	f = reopen(t, d, f, "db")
	expectCollection(t, f, "Fruits")
}
