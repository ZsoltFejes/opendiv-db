package folder_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// expectNoCollection expects that nobody can delete or restore a folder.
func expectNoCollection(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	for operation, err := range map[string]error{"Delete": f.Delete(name), "Restore": f.Restore(name)} {
		if !errors.Is(err, shelf.ErrNotFound) {
			t.Errorf("%s(%q) returned %v, want ErrNotFound", operation, name, err)
		}
	}
}

// expectUnlisted expects that nobody can use a folder because it is not in the list, also if the calls follow each other directly.
func expectUnlisted(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	const reason = "its folder was not created by this database, so it is not used. Move the folder away, or use another name"
	for range 2 {
		_, writeErr := f.CreateCollection(name)
		_, readErr := f.Collection(name)
		for _, err := range []error{writeErr, readErr} {
			if !errors.Is(err, shelf.ErrUnavailable) || !strings.Contains(err.Error(), reason) {
				t.Errorf("the error of %q is %v, want ErrUnavailable with the reason", name, err)
			}
		}
		expectNoCollection(t, f, name)
	}
}

func expectNamedUnlisted(t testing.TB, f *folder.Folder, wanted ...string) {
	t.Helper()
	if found := f.Unlisted(); !slices.Equal(found, wanted) {
		t.Errorf("Unlisted returned %+q, want %+q", found, wanted)
	}
}

// Only the database creates collections, so whatever else is in its folder is reported and left alone.
func TestUnlistedFolder(t *testing.T) {
	for name, test := range map[string]struct {
		folder string
		create func(t *testing.T, path string)
		// isFree is true if the folder has nothing that keeps a collection from being created there.
		isFree, isNamed bool
	}{
		"collection": {"Fruits", func(t *testing.T, path string) { copyTo(t, path, elsewhere(t, "Fruits", plain)) }, false, true},
		"collection without a journal": {"Fruits", func(t *testing.T, path string) {
			copyTo(t, path, elsewhere(t, "Fruits", plain))
			for _, journal := range filesOf(t, path, ".journal") {
				check(t, os.Remove(journal))
			}
		}, false, true},
		"version 3":               {"Fruits", func(t *testing.T, path string) { writeFile(t, "{}", path, "apple") }, false, true},
		"only the lock":           {"Fruits", func(t *testing.T, path string) { writeFile(t, "", path, shelf.LockName) }, false, true},
		"link that leads nowhere": {"Fruits", func(t *testing.T, path string) { check(t, os.Symlink("nowhere", path)) }, false, true},
		"empty":                   {"Fruits", func(t *testing.T, path string) { check(t, os.Mkdir(path, 0o755)) }, true, true},
		"link to an empty folder": {"Fruits", func(t *testing.T, path string) { check(t, os.Symlink(t.TempDir(), path)) }, true, true},
		"hidden and empty":        {".hidden", func(t *testing.T, path string) { check(t, os.Mkdir(path, 0o755)) }, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			newDatabase(t, path)
			test.create(t, filepath.Join(path, test.folder))
			before := everythingIn(t, filepath.Join(path, test.folder))
			var named []string
			if test.isNamed {
				named = []string{test.folder}
			}
			for range 2 {
				f := open(t, disk.System{}, path, plain)
				if test.isFree {
					expectMissing(t, f, test.folder)
					expectNoCollection(t, f, test.folder)
				} else {
					expectUnlisted(t, f, test.folder)
				}
				expectStates(t, f)
				expectNamedUnlisted(t, f, named...)
				check(t, f.Close())
				expectUnchanged(t, filepath.Join(path, test.folder), before)
				if entries := listOf(t, path); len(entries) > 0 {
					t.Errorf("the list has %+v", entries)
				}
			}
			if test.isFree {
				f := open(t, disk.System{}, path, plain)
				create(t, f, test.folder)
				expectNamedUnlisted(t, f)
				expectStates(t, f, test.folder)
				check(t, errors.Join(f.Delete(test.folder), f.Remove(test.folder, always)))
				expectNamedUnlisted(t, f)
			}
		})
	}
}

// The owner does what the error says, while the database is open.
func TestUnlistedFolderIsMovedAway(t *testing.T) {
	for name, prepare := range map[string]func(path string) error{
		"files": func(path string) error { return os.CopyFS(path, os.DirFS(elsewhere(t, "Fruits", plain))) },
		"link":  func(path string) error { return os.Symlink("nowhere", path) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := t.TempDir()
				newDatabase(t, path)
				check(t, prepare(filepath.Join(path, "Fruits")))
				f := open(t, disk.System{}, path, plain)
				expectUnlisted(t, f, "Fruits")
				check(t, os.Rename(filepath.Join(path, "Fruits"), filepath.Join(t.TempDir(), "away")))
				time.Sleep(time.Second)
				expectMissing(t, f, "Fruits")
				create(t, f, "Fruits")
			})
		})
	}
}

// Unlisted names only what was there when the database was opened, but what arrives later is not used either.
func TestUnlistedFolderArrives(t *testing.T) {
	path := t.TempDir()
	newDatabase(t, path)
	check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
	f := open(t, disk.System{}, path, plain)
	writeFile(t, "", path, "Only the lock", shelf.LockName)
	for _, name := range []string{"Empty", "Fruits"} {
		copyTo(t, filepath.Join(path, name), elsewhere(t, name, plain))
	}
	for _, name := range []string{"Empty", "Fruits", "Only the lock"} {
		before := everythingIn(t, filepath.Join(path, name))
		expectUnlisted(t, f, name)
		expectUnchanged(t, filepath.Join(path, name), before)
	}
	expectNamedUnlisted(t, f, "Empty")
	expectStates(t, f)
}

// A name in the list is that of a collection, also if it looks like one of another program.
func TestListedHiddenFolder(t *testing.T) {
	path := t.TempDir()
	newDatabase(t, path)
	testdamage.List(t, disk.System{}, path, ".hidden", testdamage.Begun)
	writeFile(t, "{}", path, ".hidden", "file")
	f := open(t, disk.System{}, path, plain)
	expectStates(t, f, "!.hidden")
	expectNamedUnlisted(t, f)
	check(t, f.Delete(".hidden"))
}

func TestStatesWhileCreating(t *testing.T) {
	for range 200 {
		f := open(t, newDisk(1), "db", plain)
		var group sync.WaitGroup
		var isCreated atomic.Bool
		for range 4 {
			group.Go(func() {
				for !isCreated.Load() {
					for _, state := range f.States() {
						if errors.Is(state.Err, shelf.ErrNotFound) {
							t.Errorf("States returned a collection with %v", state.Err)
						}
					}
				}
			})
		}
		_, err := f.CreateCollection("Fruits")
		isCreated.Store(true)
		group.Wait()
		check(t, errors.Join(err, f.Close()))
	}
}

// When a collection is gone for good, somebody can put its files back, for example from a copy.
func TestDeletedStaysDeletedWithFolderPutBack(t *testing.T) {
	for _, hasJournal := range []bool{false, true} {
		t.Run(fmt.Sprintf("journal %t", hasJournal), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path, copied := t.TempDir(), filepath.Join(t.TempDir(), "copied")
				f := open(t, disk.System{}, path, plain)
				create(t, f, "Fruits")
				check(t, f.Delete("Fruits"))
				copyTo(t, copied, filepath.Join(path, "Fruits"))
				if !hasJournal {
					check(t, os.Remove(filesOf(t, copied, ".journal")[0]))
				}
				check(t, f.Remove("Fruits", always))
				check(t, f.Close())
				copyTo(t, filepath.Join(path, "Fruits"), copied)
				before := everythingIn(t, filepath.Join(path, "Fruits"))
				for range 2 {
					f = open(t, disk.System{}, path, plain)
					expectUnlisted(t, f, "Fruits")
					expectNamedUnlisted(t, f, "Fruits")
					expectStates(t, f)
					expectDeletions(t, f)
					check(t, f.Close())
					if state := listOf(t, path)["Fruits"].State; state != register.Gone {
						t.Errorf("the list says that the collection is %q", state)
					}
				}
				expectUnchanged(t, filepath.Join(path, "Fruits"), before)
				f = open(t, disk.System{}, path, plain)
				check(t, os.RemoveAll(filepath.Join(path, "Fruits")))
				time.Sleep(time.Second)
				create(t, f, "Fruits")
				check(t, errors.Join(f.Delete("Fruits"), f.Remove("Fruits", always)))
				expectNamedUnlisted(t, f) // It is gone again, but that folder was from this database.
			})
		})
	}
}

// The name of a collection that is gone can have a folder again that nobody can look into.
func TestUnreadableFolderInPlaceOfRemovedCollection(t *testing.T) {
	path := t.TempDir()
	f := open(t, disk.System{}, path, plain)
	create(t, f, "Fruits")
	check(t, errors.Join(f.Delete("Fruits"), f.Remove("Fruits", always), f.Close()))
	check(t, os.Symlink("nowhere", filepath.Join(path, "Fruits")))
	f = open(t, disk.System{}, path, plain)
	expectUnlisted(t, f, "Fruits")
	expectNamedUnlisted(t, f, "Fruits")
	expectStates(t, f)
}

// Nobody knows the ID of a collection if its files could not be read when the list was rebuilt. Its volume can come back.
func TestRestoredWithoutIDIsUsed(t *testing.T) {
	path := t.TempDir()
	newDatabase(t, path)
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.InUse)
	f := open(t, disk.System{}, path, plain)
	check(t, errors.Join(f.Delete("Fruits"), f.Restore("Fruits"), f.Close()))
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", plain))
	expectCollection(t, open(t, disk.System{}, path, plain), "Fruits")
}

// What nobody uses shows neither that the key is right nor that it is wrong, and does not make it uncertain.
func TestUnlistedHidesNoWrongKey(t *testing.T) {
	right, other := withKeys(newKeys(t, "a")), withKeys(newKeys(t, "b"))
	for name, prepare := range map[string]func(path string) error{
		"collection": func(path string) error { return os.CopyFS(path, os.DirFS(elsewhere(t, "Fruits", other))) },
		"damaged": func(path string) error {
			return errors.Join(os.Mkdir(path, 0o755), os.WriteFile(filepath.Join(path, "0000000001.journal"), nil, 0o644))
		},
		"link that leads nowhere": func(path string) error { return os.Symlink("nowhere", path) },
	} {
		for _, listedAs := range []register.State{"", register.Live, register.Deleted, register.Gone} {
			t.Run(fmt.Sprintf("%s next to %q", name, listedAs), func(t *testing.T) {
				path := t.TempDir()
				f := open(t, disk.System{}, path, right)
				if listedAs != "" {
					create(t, f, "Orders")
				}
				if listedAs == register.Deleted || listedAs == register.Gone {
					check(t, f.Delete("Orders"))
				}
				if listedAs == register.Gone {
					check(t, f.Remove("Orders", always))
				}
				check(t, f.Close())
				check(t, prepare(filepath.Join(path, "Fruits")))
				if isDecided := listedAs == register.Live || listedAs == register.Deleted; isDecided {
					f = lock(t, disk.System{}, path)
					if err := f.OpenCollections(other); !errors.Is(err, record.ErrWrongKey) {
						t.Errorf("OpenCollections returned %v, want ErrWrongKey", err)
					}
					check(t, f.Close())
				}
				// A creation that was interrupted needs a key that is certain, so it shows whether another folder is in its way.
				testdamage.List(t, disk.System{}, path, "New", testdamage.Begun)
				writeFile(t, "", path, "New", shelf.LockName)
				f = open(t, disk.System{}, path, right)
				create(t, f, "New")
				expectNamedUnlisted(t, f, "Fruits")
			})
		}
	}
}
