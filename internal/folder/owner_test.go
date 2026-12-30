package folder_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// expectNotRemoved expects that Remove changes nothing in a folder, and that whoever uses the collection learns why.
func expectNotRemoved(t testing.TB, f *folder.Folder, name, path string, want error) {
	t.Helper()
	before := everythingIn(t, path)
	if err := f.Remove(name, always); !errors.Is(err, want) {
		t.Errorf("Remove(%q) returned %v, want %v", name, err, want)
	}
	expectUnchanged(t, path, before)
	_, err := f.Collection(name)
	if !errors.Is(err, folder.ErrDeleted) {
		t.Errorf("the error of %q is %v, want ErrDeleted", name, err)
	}
	advice := map[error]string{
		shelf.ErrUncertain: "Look at the folder",
		shelf.ErrNoFiles:   "if its volume is not away, remove the folder",
		folder.ErrShared:   "do not remove them",
		disk.ErrInUse:      "do not remove them",
	}[want]
	if !strings.Contains(fmt.Sprint(err), advice) {
		t.Errorf("the error of %q is %v, which does not say what to do: %q", name, err, advice)
	}
}

// elsewhere creates a collection in another database, and returns its folder. Nobody uses it any more.
func elsewhere(t testing.TB, name string, settings func(string) shelf.Settings) (path string) {
	t.Helper()
	top := t.TempDir()
	f := open(t, disk.System{}, top, settings)
	create(t, f, name)
	check(t, f.Close())
	return filepath.Join(top, name)
}

func copyTo(t testing.TB, target, source string) {
	t.Helper()
	check(t, os.CopyFS(target, os.DirFS(source)))
}

// When the time is over, there can be another collection in the place of the deleted one, for example because somebody exchanged a link.
func TestRemoveExchangedCollection(t *testing.T) {
	for name, exchange := range map[string]func(t *testing.T, path string) (other string){
		"another link": func(t *testing.T, path string) string {
			other := elsewhere(t, "Orders", plain)
			check(t, errors.Join(os.Rename(path, path+".away"), os.Symlink(other, path)))
			return other
		},
		"another folder": func(t *testing.T, path string) string {
			check(t, os.RemoveAll(path))
			copyTo(t, path, elsewhere(t, "Fruits", plain))
			return path
		},
		"a file that is a link to nothing": func(t *testing.T, path string) string {
			check(t, os.Symlink("nothing", filepath.Join(path, "0000000099.data")))
			return path
		},
		"with another key": func(t *testing.T, path string) string {
			check(t, os.RemoveAll(path))
			copyTo(t, path, elsewhere(t, "Fruits", withKeys(newKeys(t, "a"))))
			return path
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Delete("Fruits"))
			other := exchange(t, filepath.Join(path, "Fruits"))
			for range 2 {
				expectNotRemoved(t, f, "Fruits", other, shelf.ErrUncertain)
				expectDeletions(t, f, "!Fruits")
				f = reopen(t, disk.System{}, f, path)
			}
			// The owner does what the error says.
			check(t, os.RemoveAll(filepath.Join(path, "Fruits")))
			check(t, f.Remove("Fruits", never))
			create(t, f, "Fruits")
		})
	}
}

// The folder can be empty when the time is over, for example because its volume is away. Another collection that comes there stays.
func TestAnotherCollectionComesDuringRemoval(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	fruits := filepath.Join(path, "Fruits")
	check(t, errors.Join(os.RemoveAll(fruits), os.Mkdir(fruits, 0o755)))
	expectNotRemoved(t, f, "Fruits", fruits, shelf.ErrNoFiles)
	copyTo(t, fruits, elsewhere(t, "Fruits", plain))
	expectNotRemoved(t, f, "Fruits", fruits, shelf.ErrUncertain)
}

// An earlier copy of the list calls a collection deleted whose place another one has by now.
func TestEarlierListAndNewCollection(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Close())
	earlier, err := os.ReadFile(filepath.Join(path, register.FileNames[0]))
	check(t, err)
	f = open(t, disk.System{}, path, plain)
	check(t, f.Remove("Fruits", always))
	create(t, f, "Fruits")
	check(t, f.Close())
	for _, name := range register.FileNames {
		writeFile(t, string(earlier), path, name)
	}
	f = open(t, disk.System{}, path, plain)
	expectNotRemoved(t, f, "Fruits", filepath.Join(path, "Fruits"), shelf.ErrUncertain)
	removeList(t, path)
	check(t, f.Close())
	rebuildList(t, path)
	expectCollection(t, open(t, disk.System{}, path, plain), "Fruits")
}

// linked returns a database in which two names lead to the same folder, and which of them can be used.
func linked(t testing.TB) (path string, f *folder.Folder, usable, alias string) {
	t.Helper()
	path = t.TempDir()
	f = open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	check(t, os.Symlink("Fruits", filepath.Join(path, "Obst")))
	testdamage.List(t, disk.System{}, path, "Obst", testdamage.InUse)
	f = open(t, disk.System{}, path, plain)
	usable, alias = "Fruits", "Obst"
	if _, err := f.Collection(usable); err != nil {
		usable, alias = alias, usable
	}
	return path, f, usable, alias
}

func expectApple(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	found, err := f.Collection(name)
	if err != nil {
		t.Fatalf("Collection(%q) returned %v", name, err)
	}
	if _, err := found.Read("apple"); err != nil {
		t.Errorf("the document in %q: %v", name, err)
	}
}

// The files stay as long as somebody can use them through another name.
func TestRemoveThroughSecondLink(t *testing.T) {
	path, f, usable, alias := linked(t)
	files := filepath.Join(path, "Fruits")
	check(t, f.Delete(alias))
	expectNotRemoved(t, f, alias, files, disk.ErrInUse)
	check(t, f.Delete(usable))
	expectNotRemoved(t, f, alias, files, folder.ErrShared)
	check(t, f.Restore(usable))
	expectApple(t, f, usable)
	check(t, f.Delete(usable))
	f = reopen(t, disk.System{}, f, path)
	expectNotRemoved(t, f, alias, files, folder.ErrShared)
	// Now nobody can restore one of them any more.
	check(t, f.Remove(usable, always))
	if left, err := os.ReadDir(files); err == nil && len(left) > 0 {
		t.Errorf("%q are left", left)
	}
	expectMissing(t, f, usable)
}

// It makes no difference whether the other name can be used, or whether anybody has heard of it.
func TestRemoveWithUnknownLink(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	create(t, f, "Orders")
	check(t, f.Delete("Fruits"))
	check(t, os.Symlink("Fruits", filepath.Join(path, "Obst")))
	expectNotRemoved(t, f, "Fruits", filepath.Join(path, "Fruits"), folder.ErrShared)
	check(t, f.Close())
	testdamage.List(t, disk.System{}, path, "Obst", testdamage.InUse)
	f = open(t, disk.System{}, path, plain)
	expectApple(t, f, "Obst")
	expectNotRemoved(t, f, "Fruits", filepath.Join(path, "Fruits"), disk.ErrInUse)
	check(t, f.Close())
	// With another key, nobody can open it, but it is there.
	f = open(t, disk.System{}, path, func(name string) shelf.Settings {
		if name == "Obst" {
			return shelf.Settings{Keys: newKeys(t, "a")}
		}
		return plain(name)
	})
	expectStates(t, f, "!Obst", "Orders")
	expectNotRemoved(t, f, "Fruits", filepath.Join(path, "Fruits"), folder.ErrShared)
}

// Whoever does what the error says keeps the documents, whichever of the two names is the link.
func TestAdviceForSecondLink(t *testing.T) {
	for _, deleted := range []string{"Fruits", "Obst"} {
		t.Run(deleted, func(t *testing.T) {
			path := t.TempDir()
			fruits, obst := filepath.Join(path, "Fruits"), filepath.Join(path, "Obst")
			f := open(t, disk.System{}, path, plain)
			create(t, f, "Fruits")
			check(t, f.Close())
			check(t, os.Symlink("Fruits", obst))
			testdamage.List(t, disk.System{}, path, "Obst", testdamage.InUse)
			f = open(t, disk.System{}, path, plain)
			check(t, f.Delete(deleted))
			f = reopen(t, disk.System{}, f, path) // Now the other one can be used.
			expectNotRemoved(t, f, deleted, fruits, disk.ErrInUse)
			other := "Obst"
			if deleted == "Obst" {
				other = "Fruits"
				check(t, os.Remove(obst))
			} else {
				check(t, errors.Join(os.Remove(obst), os.Rename(fruits, obst)))
			}
			check(t, f.Remove(deleted, never))
			expectMissing(t, f, deleted)
			expectApple(t, f, other)
			f = reopen(t, disk.System{}, f, path)
			expectApple(t, f, other)
		})
	}
}

// When a collection is gone, its name can get a link to the folder of another one.
func TestRemoveWithLinkOfRemovedCollection(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Obst")
	check(t, f.Delete("Obst"))
	check(t, f.Remove("Obst", always))
	create(t, f, "Fruits")
	check(t, os.Symlink("Fruits", filepath.Join(path, "Obst")))
	check(t, f.Delete("Fruits"))
	expectNotRemoved(t, f, "Fruits", filepath.Join(path, "Fruits"), folder.ErrShared)
	f = reopen(t, disk.System{}, f, path)
	expectApple(t, f, "Obst")
}

// On a volume, there can be folders of the operating system that nobody else can read. They must not keep the files for ever.
func TestRemoveNextToUnreadableFolder(t *testing.T) {
	path := t.TempDir()
	newDatabase(t, path)
	for _, name := range []string{".Trashes", "lost+found", "Unreadable"} {
		check(t, os.Mkdir(filepath.Join(path, name), 0))
	}
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	expectMissing(t, f, "Fruits")
}

// As long as nobody knows whether another collection has the same folder, nothing is removed.
func TestRemoveWithoutKnowingTheOthers(t *testing.T) {
	d := newDisk(1)
	isBroken := false
	f := open(t, hookedDisk{d, func(operation, path string) error {
		if isBroken && operation == "in place" && path == "db/Orders/"+shelf.LockName {
			return syscall.EIO
		}
		return nil
	}}, "db", plain)
	create(t, f, "Fruits")
	create(t, f, "Orders")
	check(t, f.Delete("Fruits"))
	isBroken = true
	before, err := d.Entries("db/Fruits")
	check(t, err)
	if err := f.Remove("Fruits", always); !errors.Is(err, syscall.EIO) {
		t.Errorf("Remove returned %v, want the error of the disk", err)
	}
	if after, err := d.Entries("db/Fruits"); err != nil || len(after) != len(before) {
		t.Errorf("the folder has %v, %v, and had %v", after, err, before)
	}
	isBroken = false
	check(t, f.Remove("Fruits", never))
}

// Other files can take the place of a missing collection while the list cannot be changed. They can be used, and deleting them notes which ones
// they are.
func TestReplacedCollectionCannotBeListed(t *testing.T) {
	path := t.TempDir()
	fruits := filepath.Join(path, "Fruits")
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Close())
	check(t, os.RemoveAll(fruits))
	isFull := false
	f = open(t, hookedDisk{disk.System{}, func(operation, path string) error {
		if isFull && operation == "create" && strings.Contains(path, register.FileNames[0]) {
			return syscall.ENOSPC
		}
		return nil
	}}, path, plain)
	copyTo(t, fruits, elsewhere(t, "Fruits", plain))
	isFull = true
	f.LookNow()
	expectCollection(t, f, "Fruits")
	isFull = false
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	expectMissing(t, f, "Fruits")
}

// If no header can be read, nobody knows the ID, and that of a similar name would be wrong.
func TestUnknownIDNextToSimilarName(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Orders")
	fruits := filepath.Join(path, "Fruits")
	check(t, f.Close())
	copyTo(t, fruits, elsewhere(t, "Fruits", plain))
	entries, err := os.ReadDir(fruits)
	check(t, err)
	for _, entry := range entries {
		writeFile(t, "damaged", fruits, entry.Name())
	}
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.InUse)
	f = open(t, disk.System{}, path, plain)
	expectStates(t, f, "!Fruits", "Orders")
	check(t, f.Close())
	check(t, os.RemoveAll(fruits))
	copyTo(t, filepath.Join(path, "fruits"), elsewhere(t, "fruits", plain))
	testdamage.List(t, disk.System{}, path, "fruits", testdamage.InUse)
	f = open(t, disk.System{}, path, plain)
	check(t, f.Delete("Fruits"))
	if entry := listOf(t, path)["Fruits"]; entry.State != register.Deleted || entry.ID != ([16]byte{}) {
		t.Errorf("the list has %+v, want no ID", entry)
	}
	expectCollection(t, f, "fruits")
}

func listOf(t testing.TB, path string) map[string]register.Entry {
	t.Helper()
	list, err := register.Load(disk.System{}, path)
	check(t, err)
	return list.Entries()
}

// The list must know the ID before anybody deletes a collection, because its files can be away then.
func TestListHasIDs(t *testing.T) {
	path := t.TempDir()
	fruits := filepath.Join(path, "Fruits")
	expectID := func(when string, state register.State, from string) {
		t.Helper()
		want, err := shelf.IDOf(disk.System{}, from)
		check(t, err)
		if got := listOf(t, path)["Fruits"]; got.State != state || got.ID != want {
			t.Errorf("%s, the list has %s with the ID %x, want %s with %x", when, got.State, got.ID, state, want)
		}
	}
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	expectID("after creating", register.Live, fruits)
	check(t, f.Close())
	// If the list has no ID, the one of the files is found.
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.InUse)
	f = open(t, disk.System{}, path, plain)
	expectID("after finding", register.Live, fruits)
	check(t, f.Close())
	// The owner puts another one there.
	check(t, os.Rename(fruits, path+" earlier"))
	replacement := elsewhere(t, "Fruits", plain)
	copyTo(t, fruits, replacement)
	f = open(t, disk.System{}, path, plain)
	expectID("after replacing", register.Live, replacement)
	// Without its files, only the list knows it.
	check(t, f.Close())
	check(t, os.RemoveAll(fruits))
	f = open(t, disk.System{}, path, plain)
	expectError(t, f, "Fruits", folder.ErrMissing)
	check(t, f.Delete("Fruits"))
	expectID("after deleting a missing one", register.Deleted, replacement)
	check(t, f.Restore("Fruits"))
	expectID("after restoring a missing one", register.Live, replacement)
	check(t, f.Delete("Fruits"))
	// They come back while the database is open, but they are others.
	copyTo(t, fruits, path+" earlier")
	check(t, f.Restore("Fruits"))
	expectCollection(t, f, "Fruits")
	expectID("after restoring others", register.Live, path+" earlier")
	check(t, f.Delete("Fruits"))
	expectID("after deleting", register.Deleted, fruits)
	want := listOf(t, path)["Fruits"].ID
	held, err := disk.System{}.Lock(filepath.Join(fruits, shelf.LockName))
	check(t, err)
	if err := f.Remove("Fruits", always); !errors.Is(err, disk.ErrInUse) {
		t.Errorf("Remove returned %v, want ErrInUse", err)
	}
	check(t, held.Close())
	if got := listOf(t, path)["Fruits"]; got.State != register.Removing || got.ID != want {
		t.Errorf("during the removal, the list has %+v", got)
	}
	check(t, f.Remove("Fruits", always))
}

// A collection that nobody can open has an ID too.
func TestDeleteAndRemoveUnusable(t *testing.T) {
	path := t.TempDir()
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, "a"))))
	copyTo(t, filepath.Join(path, "Orders"), elsewhere(t, "Orders", plain))
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.InUse)
	testdamage.List(t, disk.System{}, path, "Orders", testdamage.InUse)
	f := open(t, disk.System{}, path, plain)
	expectStates(t, f, "!Fruits", "Orders")
	check(t, f.Delete("Fruits"))
	check(t, f.Remove("Fruits", always))
	expectMissing(t, f, "Fruits")
	if _, err := os.Stat(filepath.Join(path, "Fruits")); !os.IsNotExist(err) {
		t.Errorf("the folder is still there: %v", err)
	}
}

// If only deleted collections are left, they still say which key is right. Otherwise, a new collection would get another one.
func TestWrongKeyForDeletedCollections(t *testing.T) {
	for name, test := range map[string]struct {
		before, after record.Keys
		change        func(path string) error
		isWrong       bool
	}{
		"same key":                 {newKeys(t, "a"), newKeys(t, "a"), nil, false},
		"another key":              {newKeys(t, "a"), newKeys(t, "b"), nil, true},
		"no key":                   {newKeys(t, "a"), encryption.Plain{}, nil, true},
		"a key for no key":         {encryption.Plain{}, newKeys(t, "b"), nil, true},
		"another key, folder away": {newKeys(t, "a"), newKeys(t, "b"), func(path string) error { return os.Rename(path, path+" away") }, false},
		"another key, empty": {newKeys(t, "a"), newKeys(t, "b"), func(path string) error {
			return errors.Join(os.RemoveAll(path), os.Mkdir(path, 0o755))
		}, false},
		"another key, headers damaged": {newKeys(t, "a"), newKeys(t, "b"), func(path string) error {
			entries, err := os.ReadDir(path)
			for _, entry := range entries {
				err = errors.Join(err, os.WriteFile(filepath.Join(path, entry.Name()), []byte("damaged"), 0o600))
			}
			return err
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			f := open(t, disk.System{}, path, withKeys(test.before))
			create(t, f, "Fruits")
			check(t, f.Delete("Fruits"))
			check(t, f.Close())
			// An unfinished collection would get its files as soon as it is opened.
			check(t, os.Mkdir(filepath.Join(path, "New"), 0o755))
			writeFile(t, "", path, "New", shelf.LockName)
			testdamage.List(t, disk.System{}, path, "New", testdamage.Begun)
			if test.change != nil {
				// Outside of the database, or the folder would be another collection of it.
				check(t, test.change(filepath.Join(path, "Fruits")))
				if err := os.Rename(filepath.Join(path, "Fruits away"), path+" away"); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
			}
			before := everythingIn(t, path)
			f = lock(t, disk.System{}, path)
			err := f.OpenCollections(withKeys(test.after))
			if errors.Is(err, record.ErrWrongKey) != test.isWrong || err != nil && !test.isWrong {
				t.Errorf("OpenCollections returned %v, want ErrWrongKey: %t", err, test.isWrong)
			}
			check(t, f.Close())
			if test.isWrong {
				expectUnchanged(t, path, before)
			}
		})
	}
	// One that can be used says more.
	path := t.TempDir()
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, "a"))))
	copyTo(t, filepath.Join(path, "Orders"), elsewhere(t, "Orders", plain))
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.InUse)
	testdamage.List(t, disk.System{}, path, "Orders", testdamage.InUse)
	f := open(t, disk.System{}, path, plain)
	check(t, f.Delete("Fruits"))
	f = reopen(t, disk.System{}, f, path)
	expectCollection(t, f, "Orders")
}

// A deleted collection can be from another database and have its key. That must not keep anybody from using the right one.
func TestDeletedCollectionWithAnotherKey(t *testing.T) {
	right, other := newKeys(t, "a"), newKeys(t, "b")
	damage := func(t *testing.T, path string, isDamaged func(name string) bool) {
		entries, err := os.ReadDir(path)
		check(t, err)
		for _, entry := range entries {
			if isDamaged(entry.Name()) {
				writeFile(t, "damaged", path, entry.Name())
			}
		}
	}
	use := func(t *testing.T, path string) {
		held, err := disk.System{}.Lock(filepath.Join(path, shelf.LockName))
		check(t, err)
		t.Cleanup(func() { check(t, held.Close()) })
	}
	isJournal := func(name string) bool { return strings.HasSuffix(name, ".journal") }
	for name, test := range map[string]struct {
		change  func(t *testing.T, path string)
		keys    record.Keys
		isWrong bool
	}{
		"usable":                  {func(*testing.T, string) {}, right, false},
		"usable, and a third key": {func(*testing.T, string) {}, newKeys(t, "c"), true},
		"away":                    {func(t *testing.T, path string) { check(t, os.RemoveAll(path)) }, right, false},
		"empty": {func(t *testing.T, path string) {
			check(t, errors.Join(os.RemoveAll(path), os.Mkdir(path, 0o755)))
		}, right, false},
		"in use":                  {use, right, false},
		"in use, and a third key": {use, newKeys(t, "c"), true},
		"new and damaged": {func(t *testing.T, path string) {
			check(t, os.Rename(path, filepath.Join(filepath.Dir(path), "Copied")))
			damage(t, filepath.Join(filepath.Dir(path), "Copied"), func(string) bool { return true })
			for _, name := range register.FileNames { // Only Orders stays in the list.
				check(t, os.Remove(filepath.Join(filepath.Dir(path), name)))
			}
			list, err := register.Load(disk.System{}, filepath.Dir(path))
			check(t, err)
			id, err := shelf.IDOf(disk.System{}, filepath.Join(filepath.Dir(path), "Orders"))
			check(t, err)
			check(t, list.Change(func(entries map[string]register.Entry) {
				entries["Orders"] = register.Entry{State: register.Deleted, DeletedAt: time.Now().Round(0).UTC(), ID: id}
			}))
			check(t, list.Close())
		}, right, false},
		"journal damaged": {func(t *testing.T, path string) { damage(t, path, isJournal) }, right, false},
		"all damaged": {func(t *testing.T, path string) {
			damage(t, path, func(string) bool { return true })
		}, right, false},
		"without a journal": {func(t *testing.T, path string) {
			entries, err := os.ReadDir(path)
			check(t, err)
			for _, entry := range entries {
				if isJournal(entry.Name()) {
					check(t, os.Remove(filepath.Join(path, entry.Name())))
				}
			}
		}, right, false},
	} {
		for _, isReplica := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, replica %t", name, isReplica), func(t *testing.T) {
				path := t.TempDir()
				f := open(t, disk.System{}, path, withKeys(right))
				create(t, f, "Fruits")
				check(t, f.Close())
				copyTo(t, filepath.Join(path, "Orders"), elsewhere(t, "Orders", withKeys(other)))
				testdamage.List(t, disk.System{}, path, "Orders", testdamage.InUse)
				f = open(t, disk.System{}, path, withKeys(right))
				check(t, f.Delete("Orders"))
				check(t, f.Close())
				test.change(t, filepath.Join(path, "Fruits"))
				f = lock(t, disk.System{}, path)
				if isReplica {
					f.SetReplica()
				}
				if err := f.OpenCollections(withKeys(test.keys)); errors.Is(err, record.ErrWrongKey) != test.isWrong || err != nil && !test.isWrong {
					t.Errorf("OpenCollections returned %v, want ErrWrongKey: %t", err, test.isWrong)
				}
			})
		}
	}
}

// The settings come from the program, and a mistake there must not end it.
func TestPanicInSettingsOfDeletedCollection(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Close())
	f = lock(t, disk.System{}, path)
	check(t, f.OpenCollections(func(string) shelf.Settings { panic("only for this test") }))
	expectDeletions(t, f, "Fruits")
}

// Nobody ever used a collection whose creation was interrupted, so it does not speak for a key. With a wrong one, its creation must not go on.
func TestWrongKeyAndInterruptedCreation(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, withKeys(newKeys(t, "a")))
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	check(t, f.Close())
	writeFile(t, "", path, "New", shelf.LockName)
	writeFile(t, "", path, "New", "0000000001.data")
	testdamage.List(t, disk.System{}, path, "New", testdamage.Begun)
	before := everythingIn(t, path)
	f = lock(t, disk.System{}, path)
	if err := f.OpenCollections(withKeys(newKeys(t, "b"))); !errors.Is(err, record.ErrWrongKey) {
		t.Errorf("OpenCollections returned %v, want ErrWrongKey", err)
	}
	check(t, f.Close())
	expectUnchanged(t, path, before)
}

// A removal can take long, and nobody needs to wait to learn that the collection is deleted.
func TestDeleteDuringRemoval(t *testing.T) {
	d := newDisk(1)
	var f *folder.Folder
	isRemoving := false
	f = open(t, hookedDisk{d, func(operation, path string) error {
		if isRemoving && operation == "remove" && strings.HasPrefix(path, "db/Fruits/") {
			isRemoving = false
			done := make(chan error, 1)
			go func() { done <- f.Delete("Fruits") }()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Delete during the removal returned %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("Delete waits for the removal")
			}
		}
		return nil
	}}, "db", plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	isRemoving = true
	check(t, f.Remove("Fruits", always))
	if isRemoving {
		t.Error("no file was removed")
	}
}

// Whoever writes to a deleted collection wants to know how to go on.
func TestErrorsOfDeletedCollection(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, f.Delete("Fruits"))
	if _, err := f.CreateCollection("Fruits"); !errors.Is(err, folder.ErrDeleted) || !strings.Contains(err.Error(), "restore") {
		t.Errorf("CreateCollection returned %v, want how the name can be used again", err)
	}
	fruits := filepath.Join(path, "Fruits")
	check(t, errors.Join(os.RemoveAll(fruits), os.Mkdir(fruits, 0o755)))
	if err := f.Remove("Fruits", always); !errors.Is(err, shelf.ErrNoFiles) {
		t.Errorf("Remove returned %v, want ErrNoFiles", err)
	}
	const advice = "if its volume is not away, remove the folder"
	if _, err := f.CreateCollection("Fruits"); !strings.Contains(fmt.Sprint(err), advice) {
		t.Errorf("with an empty folder, CreateCollection returned %v, want %q", err, advice)
	}
}

// A deletion that failed must not come back after a crash, because everybody goes on using the collection.
func TestFailedDeletionAndCrash(t *testing.T) {
	d := newDisk(1)
	failures, told := 0, 0
	f := lock(t, hookedDisk{d, func(operation, path string) error {
		if operation == "flush folder" && path == "db" && failures > 0 {
			failures--
			return errors.New("only for this test")
		}
		return nil
	}}, "db")
	f.NotifyUnsettled(func() { told++ })
	check(t, f.OpenCollections(flushing))
	used := create(t, f, "Fruits")
	for _, count := range []int{1, 2} {
		failures, told = count, 0
		if err := f.Delete("Fruits"); err == nil {
			t.Fatal("Delete returned no error")
		}
		if isTold := told > 0; isTold != (count == 2) {
			t.Errorf("after %d failures, somebody was told that the list is not settled: %t", count, isTold)
		}
		check(t, f.SettleList())
		_, err := used.Write("pear", []byte("1"))
		check(t, err)
		crashed := d.Clone(rand.New(rand.NewPCG(1, 1)))
		crashed.FailPower()
		expectCollection(t, open(t, crashed, "db", flushing), "Fruits")
	}
}
