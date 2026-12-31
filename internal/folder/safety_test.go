package folder_test

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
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
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// It would look like an empty database otherwise, and new documents would be written between the old ones.
func TestFolderOfVersion3IsLeftAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := t.TempDir()
		const document = `{
	"ID": "apple",
	"Collection": "Fruits",
	"UpdatedAt": "2020-02-29T12:30:15.123456789Z",
	"Data": {"Color": "red"}
}`
		writeFile(t, document, path, "Fruits", "apple")
		writeFile(t, document, path, "Fruits", "pear")
		writeFile(t, "half a document", path, "Fruits", ".opendivdb", "SXKJ3BQ7")
		writeFile(t, "ODIVDB\x00\x01 and encrypted content", path, "Orders", "2020-0001")
		writeFile(t, document, path, "Hidden documents", ".apple")
		writeFile(t, document, path, "With a lock", "apple")
		writeFile(t, "", path, "With a lock", shelf.LockName)
		writeFile(t, document, path, "Hidden with a lock", ".apple")
		writeFile(t, "", path, "Hidden with a lock", shelf.LockName)
		writeFile(t, `{"ID":"SXKJ3BQ7","Role":"main"}`, path, ".opendivdb-identity")
		check(t, os.MkdirAll(filepath.Join(path, "Deleted", ".opendivdb"), 0o755)) // All its documents were deleted.
		before := everythingIn(t, path)

		opened := open(t, disk.System{}, path, flushing)
		for range 2 {
			expectStates(t, opened)
			expectNamedUnlisted(t, opened, "Deleted", "Fruits", "Hidden documents", "Hidden with a lock", "Orders", "With a lock")
			for _, name := range []string{"Fruits", "Hidden documents", "Hidden with a lock", "Orders", "With a lock"} {
				expectError(t, opened, name, shelf.ErrUnavailable)
				if _, err := opened.Collection(name); err == nil || !strings.Contains(err.Error(), "none of version 4") {
					t.Errorf("Collection(%s) returned %v, which does not say why", name, err)
				}
			}
			expectMissing(t, opened, "Deleted")
			time.Sleep(time.Second)
		}
		if _, err := opened.Collection("Orders"); err == nil || !strings.Contains(err.Error(), "2020-0001") {
			t.Errorf("Collection returned %v, which does not name a file", err)
		}
		check(t, opened.Close())
		before[filepath.Join(path, folder.LockName)] = ""
		removeList(t, path)
		expectUnchanged(t, path, before)
	})
}

func TestFoldersOfOthersAreIgnored(t *testing.T) {
	path := t.TempDir()
	writeFile(t, "ref: refs/heads/main", path, ".git", "HEAD")
	writeFile(t, "a file", path, "upload.tmp", "part")
	writeFile(t, "a file", path, folder.LostAndFound, "#12")
	writeFile(t, "a file", path, "notes.txt")
	check(t, os.Symlink("nobody@nowhere", filepath.Join(path, ".#notes.txt")))
	check(t, os.Mkdir(filepath.Join(path, ".Trashes"), 0))
	before := everythingInWithout(t, path, ".Trashes")
	opened := open(t, disk.System{}, path, plain)
	expectStates(t, opened)
	expectError(t, opened, ".git", shelf.ErrUnavailable) // Whoever asks for it learns why it cannot be a collection.
	expectStates(t, opened)
	expectNamedUnlisted(t, opened)
	create(t, opened, "Fruits")
	check(t, opened.Close())
	after := everythingInWithout(t, path, ".Trashes")
	for one, content := range before {
		if after[one] != content {
			t.Errorf("%s was changed", one)
		}
	}
	for one := range after {
		isOurs := filepath.Base(one) == folder.LockName || slices.Contains(register.FileNames[:], filepath.Base(one))
		if _, isKnown := before[one]; !isKnown && !isOurs && !strings.Contains(one, "Fruits") {
			t.Errorf("%s was created", one)
		}
	}
}

// Its name alone is no reason not to report a collection that cannot be used.
func TestHiddenCollectionIsReported(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, ".hidden")
	check(t, opened.Close())
	other, err := d.Lock("db/.hidden/" + shelf.LockName)
	check(t, err)
	expectStates(t, open(t, d, "db", plain), "!.hidden")
	check(t, other.Close())
}

// Version 3 could have such collections on Linux.
func TestNameThatIsNotUTF8IsReported(t *testing.T) {
	d := newDisk(1)
	check(t, d.CreateFolder("db"))
	for _, name := range []string{"caf\xe9", "empty\xe9", ".hidden\xe9", ".journal\xe9"} {
		check(t, d.CreateFolder("db/"+name))
	}
	d.SetContent("db/caf\xe9/apple", []byte("{}"))
	d.SetContent("db/.hidden\xe9/file", []byte("{}"))
	d.SetContent("db/.journal\xe9/0000000001.journal", []byte{})
	opened := open(t, d, "db", plain)
	expectStates(t, opened)
	expectNamedUnlisted(t, opened, ".journal\xe9", "caf\xe9", "empty\xe9")
	expectError(t, opened, "caf\xe9", folder.ErrInvalidName)
	if found := contentsOf(t, d, "db/caf\xe9"); len(found) != 1 {
		t.Errorf("the folder has %q, want only the document", found)
	}
	check(t, opened.Close())
}

// Somebody opens the folder above by mistake.
func TestDatabaseInsideDatabaseIsLeftAlone(t *testing.T) {
	path := t.TempDir()
	inner := open(t, disk.System{}, filepath.Join(path, "db"), withKeys(newKeys(t, "a")))
	create(t, inner, "Fruits")
	check(t, inner.Close())
	check(t, lock(t, disk.System{}, filepath.Join(path, "new")).Close()) // It has no collections yet.
	before := everythingIn(t, path)
	outer := open(t, disk.System{}, path, plain)
	expectStates(t, outer)
	expectNamedUnlisted(t, outer, "db", "new")
	expectError(t, outer, "db", shelf.ErrUnavailable)
	check(t, outer.Close())
	before[filepath.Join(path, folder.LockName)] = ""
	removeList(t, path)
	expectUnchanged(t, path, before)
}

// everythingInWithout is for a folder with one that nobody can read.
func everythingInWithout(t *testing.T, path, unreadable string) map[string]string {
	t.Helper()
	check(t, os.Chmod(filepath.Join(path, unreadable), 0o755))
	defer func() { check(t, os.Chmod(filepath.Join(path, unreadable), 0)) }()
	return everythingIn(t, path)
}

// stopCreation returns a disk on which the creation of a collection was interrupted after a number of operations.
func stopCreation(t *testing.T, operations int, settings func(string) shelf.Settings, others ...string) (d *simulated.Disk, isComplete bool) {
	t.Helper()
	d = newDisk(uint64(operations))
	opened := open(t, d, "db", settings)
	for _, name := range others {
		create(t, opened, name)
	}
	d.StopAfter(operations)
	_, err := opened.CreateCollection("Fruits")
	d.Restart()
	return d, err == nil
}

func TestInterruptedCreationIsNoProblem(t *testing.T) {
	for operations, isComplete := 0, false; !isComplete; operations++ {
		var d *simulated.Disk
		d, isComplete = stopCreation(t, operations, plain)
		opened := open(t, d, "db", plain)
		for _, state := range opened.States() {
			if state.Err != nil {
				t.Errorf("stopped after %d operations, the state is %v", operations, state)
			}
		}
		create(t, opened, "Fruits")
		check(t, opened.Close())
		expectCollection(t, open(t, d, "db", plain), "Fruits")
	}
}

func contentsOf(t *testing.T, d *simulated.Disk, folders ...string) map[string]string {
	t.Helper()
	found := map[string]string{}
	for _, one := range folders {
		entries, err := d.Entries(one)
		if err != nil {
			continue // It was not created yet.
		}
		for _, entry := range entries {
			found[one+"/"+entry.Name] = string(d.Content(one + "/" + entry.Name))
		}
	}
	return found
}

func TestKeyThatFitsNoCollection(t *testing.T) {
	right, wrong := newKeys(t, "a"), newKeys(t, "b")
	// A collection whose creation was interrupted must not get the wrong key, or that key would fit from then on.
	for operations, isComplete := 0, false; !isComplete; operations++ {
		var d *simulated.Disk
		d, isComplete = stopCreation(t, operations, withKeys(right), "Orders", "Users")
		before := contentsOf(t, d, "db/Orders", "db/Users", "db/Fruits")
		for range 2 {
			locked := lock(t, d, "db")
			if err := locked.OpenCollections(withKeys(wrong)); !errors.Is(err, record.ErrWrongKey) {
				t.Fatalf("stopped after %d operations, OpenCollections returned %v, want ErrWrongKey", operations, err)
			}
			if _, err := locked.CreateCollection("Pears"); err == nil {
				t.Error("CreateCollection returned no error after a wrong key")
			}
			if states := locked.States(); len(states) > 0 {
				t.Errorf("States returned %v after a wrong key, want nothing", states)
			}
			check(t, locked.Close())
		}
		if after := contentsOf(t, d, "db/Orders", "db/Users", "db/Fruits"); !maps.Equal(after, before) {
			t.Errorf("stopped after %d operations, the wrong key changed files", operations)
		}
		opened := open(t, d, "db", withKeys(right))
		expectCollection(t, opened, "Orders")
		create(t, opened, "Fruits")
	}
}

// Nobody knows whether the key is right while the only other collection cannot be opened.
func TestUnfinishedCollectionWaitsForTheKey(t *testing.T) {
	for name, takeJournal := range map[string]bool{"only a lock": false, "without journal": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newDisk(1)
				right, wrong := newKeys(t, "a"), newKeys(t, "b")
				opened := open(t, d, "db", withKeys(right))
				create(t, opened, "Orders")
				check(t, opened.Close())
				check(t, d.CreateFolder("db/Fruits"))
				d.SetContent("db/Fruits/"+shelf.LockName, []byte{})
				if takeJournal {
					d.SetContent("db/Fruits/0000000001.data", []byte{}) // The program ended before it wrote the header.
				}
				testdamage.List(t, d, "db", "Fruits", testdamage.Begun)
				held, err := d.Lock("db/Orders/" + shelf.LockName)
				check(t, err)
				before := contentsOf(t, d, "db/Fruits")
				opened = open(t, d, "db", withKeys(wrong))
				for range 2 {
					expectStates(t, opened, "!Fruits", "!Orders")
					expectError(t, opened, "Fruits", shelf.ErrUnavailable)
					time.Sleep(time.Second)
				}
				if _, err := opened.Collection("Fruits"); err == nil || !strings.Contains(err.Error(), "key") {
					t.Errorf("Collection returned %v, which does not say why", err)
				}
				if after := contentsOf(t, d, "db/Fruits"); !maps.Equal(after, before) {
					t.Errorf("the files are %d, and were %d", len(after), len(before))
				}
				check(t, opened.Close())
				opened = open(t, d, "db", withKeys(right))
				expectError(t, opened, "Fruits", shelf.ErrUnavailable)
				check(t, held.Close())
				time.Sleep(time.Second)
				expectCollection(t, opened, "Orders")
				_, err = opened.Collection("Fruits")
				check(t, err)
				expectStates(t, opened, "Fruits", "Orders")
			})
		})
	}
}

// A folder that belongs to somebody else says nothing about the key.
func TestUnfinishedCollectionNextToOtherFolders(t *testing.T) {
	path := t.TempDir()
	writeFile(t, "", path, "Fruits", shelf.LockName)
	writeFile(t, "ref: refs/heads/main", path, ".git", "HEAD")
	check(t, os.Symlink("nobody@nowhere", filepath.Join(path, ".#notes.txt")))
	check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
	expectStates(t, open(t, disk.System{}, path, plain), "Fruits")
}

// The data file of Fruits shows that the key is wrong, so Pears must not get it.
func TestWrongKeyWithTwoUnfinishedCollections(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", withKeys(newKeys(t, "a")))
	create(t, opened, "Fruits")
	check(t, opened.Close())
	for path := range contentsOf(t, d, "db/Fruits") {
		if strings.HasSuffix(path, ".journal") {
			d.SetContent(path, nil)
		}
	}
	check(t, d.CreateFolder("db/Pears"))
	d.SetContent("db/Pears/"+shelf.LockName, []byte{})
	testdamage.List(t, d, "db", "Pears", testdamage.Begun)
	if err := lock(t, d, "db").OpenCollections(withKeys(newKeys(t, "b"))); !errors.Is(err, record.ErrWrongKey) {
		t.Errorf("OpenCollections returned %v, want ErrWrongKey", err)
	}
	if found := contentsOf(t, d, "db/Pears"); len(found) != 1 {
		t.Errorf("Pears has %d files, want only its lock", len(found))
	}
}

// Those that wait must not wait for each other when nothing else is left.
func TestUnfinishedCollectionsDoNotWaitForEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := t.TempDir()
		link := filepath.Join(path, "Link")
		check(t, os.Symlink(filepath.Join(path, "nowhere"), link))
		for _, name := range []string{"Data 1", "Data 2"} {
			writeFile(t, "", path, name, "0000000001.data")
		}
		for _, name := range []string{"Lock 1", "Lock 2"} {
			writeFile(t, "", path, name, shelf.LockName)
		}
		for _, name := range []string{"Data 1", "Data 2", "Link", "Lock 1", "Lock 2"} {
			testdamage.List(t, disk.System{}, path, name, testdamage.Begun)
		}
		opened := open(t, disk.System{}, path, plain)
		expectStates(t, opened, "!Data 1", "!Data 2", "!Link", "!Lock 1", "!Lock 2")
		check(t, os.Remove(link))
		time.Sleep(time.Second)
		expectMissing(t, opened, "Link")
		for _, name := range []string{"Data 1", "Data 2", "Lock 1", "Lock 2"} {
			_, err := opened.Collection(name)
			check(t, err)
		}
	})
}

// There was no way to know what it is while its volume was away, but it is no other collection.
func TestUnfinishedCollectionArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		path := filepath.Join(top, "db")
		check(t, errors.Join(os.Mkdir(path, 0o755), os.Symlink(filepath.Join(top, "volume"), filepath.Join(path, "Fruits"))))
		testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
		opened := open(t, disk.System{}, path, plain)
		expectStates(t, opened, "!Fruits")
		writeFile(t, "", top, "volume", shelf.LockName)
		time.Sleep(time.Second)
		create(t, opened, "Fruits")
	})
}

func TestWrongKeyNamesOnlyWhatIsKnown(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", withKeys(newKeys(t, "a")))
	create(t, opened, "Fruits")
	create(t, opened, "Orders")
	check(t, opened.Close())
	held, err := d.Lock("db/Orders/" + shelf.LockName)
	check(t, err)
	err = lock(t, d, "db").OpenCollections(withKeys(newKeys(t, "b")))
	if !errors.Is(err, record.ErrWrongKey) || strings.Contains(err.Error(), "none of the collections") || !strings.Contains(err.Error(), "Fruits") {
		t.Errorf("OpenCollections returned %v, want ErrWrongKey for Fruits, because nobody could look at Orders", err)
	}
	check(t, held.Close())
}

func TestKeyThatFitsSomeCollections(t *testing.T) {
	d := newDisk(1)
	first, second := newKeys(t, "a"), newKeys(t, "b")
	opened := open(t, d, "db", func(collection string) shelf.Settings {
		if collection == "Orders" {
			return shelf.Settings{Keys: second}
		}
		return shelf.Settings{Keys: first}
	})
	create(t, opened, "Fruits")
	create(t, opened, "Orders")
	check(t, opened.Close())
	opened = open(t, d, "db", withKeys(first))
	expectStates(t, opened, "Fruits", "!Orders")
	expectCollection(t, opened, "Fruits")
	expectError(t, opened, "Orders", shelf.ErrUnavailable, record.ErrWrongKey)
}

// There is a key, but none for the only collection that can be looked at.
func TestOtherProblemsAreNoWrongKey(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	check(t, opened.Close())
	other, err := d.Lock("db/Fruits/" + shelf.LockName)
	check(t, err)
	opened = open(t, d, "db", withKeys(newKeys(t, "a")))
	expectError(t, opened, "Fruits", shelf.ErrUnavailable, disk.ErrInUse)
	check(t, other.Close())
}

// A collection that had files cannot become an empty one, because its volume can be away. ErrNotFound would say that somebody deleted
// its documents.
func TestCollectionWithoutItsFilesIsUnavailable(t *testing.T) {
	for name, hasJournal := range map[string]bool{"with journal": true, "without journal": false} {
		t.Run(name, func(t *testing.T) { synctest.Test(t, func(t *testing.T) { testMissingFiles(t, hasJournal) }) })
	}
}

func testMissingFiles(t *testing.T, hasJournal bool) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	check(t, opened.Close())
	files := contentsOf(t, d, "db/Fruits")
	for path := range files {
		if strings.HasSuffix(path, ".journal") && !hasJournal {
			d.SetContent(path, nil)
		}
	}
	other, err := d.Lock("db/Fruits/" + shelf.LockName)
	check(t, err)
	opened = open(t, d, "db", plain)
	expectError(t, opened, "Fruits", disk.ErrInUse)
	check(t, other.Close())
	for path := range contentsOf(t, d, "db/Fruits") {
		d.SetContent(path, nil)
	}
	time.Sleep(time.Second)
	expectError(t, opened, "Fruits", shelf.ErrUnavailable)
	expectStates(t, opened, "!Fruits")
	if left := contentsOf(t, d, "db/Fruits"); len(left) > 0 {
		t.Errorf("%d files were created", len(left))
	}
	check(t, d.Remove("db/Fruits"))
	time.Sleep(time.Second)
	expectError(t, opened, "Fruits", shelf.ErrUnavailable)
	check(t, d.CreateFolder("db/Fruits"))
	for path, content := range files {
		d.SetContent(path, []byte(content))
	}
	time.Sleep(time.Second)
	expectCollection(t, opened, "Fruits")
}

// The volume goes away after its files were seen, and before the collection is locked.
func TestFilesGoAwayWhileOpening(t *testing.T) {
	for name, takeAway := range map[string]func(d *simulated.Disk) error{
		"empty folder": func(d *simulated.Disk) error {
			for path := range contentsOf(t, d, "db/Fruits") {
				d.SetContent(path, nil)
			}
			return nil
		},
		"no folder": func(d *simulated.Disk) error { return d.Rename("db/Fruits", "db/Moved") },
	} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(1)
			opened := open(t, d, "db", plain)
			create(t, opened, "Fruits")
			check(t, opened.Close())
			isAway := false
			opened = open(t, hookedDisk{d, func(operation, path string) error {
				if operation == "lock" && path == "db/Fruits/"+shelf.LockName && !isAway {
					isAway = true
					return takeAway(d)
				}
				return nil
			}}, "db", plain)
			if _, err := opened.Collection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("Collection returned %v, want ErrUnavailable", err)
			}
			if _, err := d.Entries("db/Fruits"); name == "no folder" && !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("listing the folder returned %v, want that nobody created it", err)
			}
			for path := range contentsOf(t, d, "db/Fruits") {
				if filepath.Base(path) != shelf.LockName {
					t.Errorf("%s was created", path)
				}
			}
		})
	}
}

// A volume with documents of version 3 is mounted after CreateCollection looked at the empty folder, and before it has the lock.
func TestVersion3ArrivesWhileCreating(t *testing.T) {
	d := newDisk(1)
	check(t, d.CreateFolder("db"))
	check(t, d.CreateFolder("db/Fruits"))
	opened := open(t, hookedDisk{d, func(operation, path string) error {
		if operation == "lock" && path == "db/Fruits/"+shelf.LockName {
			d.SetContent("db/Fruits/apple", []byte("{}"))
		}
		return nil
	}}, "db", plain)
	if _, err := opened.CreateCollection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || !strings.Contains(err.Error(), "apple") {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable because of apple", err)
	}
	for path := range contentsOf(t, d, "db/Fruits") {
		if name := filepath.Base(path); name != shelf.LockName && name != "apple" {
			t.Errorf("%s was created", path)
		}
	}
	expectError(t, opened, "Fruits", shelf.ErrUnavailable) // Not ErrNotFound, because there are documents.
	expectStates(t, opened, "!Fruits")
}

// If the folder was the place of a volume, another folder there would be wrong.
func TestFolderVanishesWhileCreating(t *testing.T) {
	for operation, path := range map[string]string{"list": "db/Fruits", "lock": "db/Fruits/" + shelf.LockName} {
		t.Run(operation, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newDisk(1)
				isGone := false
				opened := open(t, hookedDisk{d, func(current, currentPath string) error {
					if current == operation && currentPath == path && !isGone {
						isGone = true
						return d.Remove("db/Fruits")
					}
					return nil
				}}, "db", plain)
				if _, err := opened.CreateCollection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, shelf.ErrNotFound) {
					t.Errorf("CreateCollection returned %v, want ErrUnavailable", err)
				} else if strings.Contains(err.Error(), "not created by this database") {
					t.Errorf("CreateCollection returned %v, although this database created the folder", err)
				}
				if _, err := d.Entries("db/Fruits"); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("listing the folder returned %v, want that nobody created it", err)
				}
				time.Sleep(time.Second)
				create(t, opened, "Fruits")
			})
		})
	}
}

// If nobody could look into the folder, it is not known that there are no documents.
func TestNewFolderCannotBeRead(t *testing.T) {
	d := newDisk(1)
	check(t, d.CreateFolder("db"))
	errList := errors.New("only for this test")
	opened := open(t, hookedDisk{d, func(operation, path string) error {
		if operation == "list" && path == "db/Fruits" {
			return errList
		}
		return nil
	}}, "db", plain)
	check(t, d.CreateFolder("db/Fruits"))
	d.SetContent("db/Fruits/apple", []byte("{}"))
	create(t, opened, "Orders")
	if _, err := opened.CreateCollection("Fruits"); !errors.Is(err, errList) || !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable and the error of the disk", err)
	}
	expectError(t, opened, "Fruits", shelf.ErrUnavailable, errList)
	expectStates(t, opened, "Orders")
}

// Another database is in the place of this one. Reading must not complete its collection with the key of this one.
func TestReadingInReplacedFolderOfTheDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		path := filepath.Join(top, "db")
		check(t, os.MkdirAll(filepath.Join(path, "Fruits"), 0o755))
		check(t, os.MkdirAll(filepath.Join(path, "Pears"), 0o755))
		check(t, os.MkdirAll(filepath.Join(path, "Plums"), 0o755))
		check(t, os.MkdirAll(filepath.Join(path, "Empty"), 0o755))
		opened := open(t, disk.System{}, path, plain)
		check(t, os.Rename(path, filepath.Join(top, "moved")))
		writeFile(t, "", path, "Fruits", shelf.LockName)
		writeFile(t, "", path, "Plums", "0000000001.data") // It has no lock, and gets none.
		check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
		before := everythingIn(t, path)
		time.Sleep(time.Second)
		for _, name := range []string{"Fruits", "Plums", "Empty", "Pears"} { // Pears is not there, which says nothing about this database.
			expectError(t, opened, name, shelf.ErrUnavailable)
		}
		expectUnchanged(t, path, before)
	})
}

// Neither a list of another folder nor a list that cannot be read says that a collection is gone.
func TestNobodyKnowsWhetherAFolderIsGone(t *testing.T) {
	isExchanged := false
	for name, interrupt := range map[string]func(path string) error{
		"another folder": func(path string) error {
			if isExchanged {
				return nil
			}
			isExchanged = true
			return errors.Join(os.Rename(path, path+" moved"), os.Mkdir(path, 0o755))
		},
		"no list": func(string) error { return errors.New("only for this test") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "db")
				check(t, errors.Join(os.Mkdir(path, 0o755), os.Symlink(path+" nowhere", filepath.Join(path, "Fruits"))))
				testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
				isOpen := false
				opened := open(t, hookedDisk{disk.System{}, func(operation, listed string) error {
					if isOpen && operation == "list" && listed == path {
						return interrupt(path)
					}
					return nil
				}}, path, plain)
				isOpen = true
				time.Sleep(time.Second)
				if _, err := opened.Collection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, shelf.ErrNotFound) {
					t.Errorf("Collection returned %v, want ErrUnavailable", err)
				}
			})
		})
	}
}

// The same, but the other database comes after the first look.
func TestFolderIsReplacedWhileReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		path := filepath.Join(top, "db")
		check(t, os.MkdirAll(filepath.Join(path, "Fruits"), 0o755))
		testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
		isReplaced := false
		opened := open(t, hookedDisk{disk.System{}, func(operation, changed string) error {
			if operation == "lock" && changed == filepath.Join(path, "Fruits", shelf.LockName) && !isReplaced {
				isReplaced = true
				check(t, os.Rename(path, filepath.Join(top, "moved")))
				writeFile(t, "", path, "Fruits", shelf.LockName)
			}
			return nil
		}}, path, plain)
		writeFile(t, "", path, "Fruits", shelf.LockName)
		time.Sleep(time.Second)
		if _, err := opened.Collection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || !isReplaced {
			t.Errorf("Collection returned %v, want ErrUnavailable", err)
		}
		if found := everythingIn(t, filepath.Join(path, "Fruits")); len(found) != 2 {
			t.Errorf("the other database has %+q, want only its lock", slices.Sorted(maps.Keys(found)))
		}
	})
}

// The folder is replaced at any moment after the lock. The files that follow are in the wrong place, so nobody may write to them.
func TestFolderIsReplacedWhileOpening(t *testing.T) {
	for wanted, isReplaced := 1, true; isReplaced; wanted++ {
		top := t.TempDir()
		path := filepath.Join(top, "db")
		count := 0
		opened := open(t, hookedDisk{disk.System{}, func(operation, changed string) error {
			if isInside := strings.HasPrefix(changed, filepath.Join(path, "Fruits")); !isInside || operation == "create folder" {
				return nil
			}
			if count++; count == wanted {
				check(t, os.Rename(path, filepath.Join(top, "moved")))
				check(t, os.MkdirAll(filepath.Join(path, "Fruits"), 0o755))
			}
			return nil
		}}, path, plain)
		_, err := opened.CreateCollection("Fruits")
		if isReplaced = count >= wanted; isReplaced && !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("with another folder from operation %d on, CreateCollection returned %v, want ErrUnavailable", wanted, err)
		}
		if !isReplaced && wanted < 5 {
			t.Errorf("creating a collection has only %d operations, so this test proves nothing", count)
		}
	}
}

// A collection that is created in another folder than the locked one would be gone when the right volume is back.
func TestReplacedFolderOfTheDatabase(t *testing.T) {
	top := t.TempDir()
	path := filepath.Join(top, "db")
	opened := open(t, disk.System{}, path, plain)
	check(t, os.Rename(path, filepath.Join(top, "moved")))
	check(t, os.Mkdir(path, 0o755))
	if _, err := opened.CreateCollection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable", err)
	}
	if entries, err := os.ReadDir(path); err != nil || len(entries) > 0 {
		t.Errorf("the other folder has %v, %v, want nothing", entries, err)
	}
	expectMissing(t, opened, "Fruits")
}

// The folder is replaced after CreateCollection looked at it.
func TestFolderIsReplacedDuringCreation(t *testing.T) {
	top := t.TempDir()
	path := filepath.Join(top, "db")
	isReplaced := false
	opened := open(t, hookedDisk{disk.System{}, func(operation, changed string) error {
		if operation == "create folder" && changed == filepath.Join(path, "Fruits") {
			isReplaced = true
			return errors.Join(os.Rename(path, filepath.Join(top, "moved")), os.Mkdir(path, 0o755))
		}
		return nil
	}}, path, plain)
	if _, err := opened.CreateCollection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || !isReplaced {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable", err)
	}
	created, err := disk.System{}.Lock(filepath.Join(path, "Fruits", shelf.LockName))
	if err != nil {
		t.Fatalf("the collection in the wrong place is still open: %v", err)
	}
	check(t, created.Close())
}

func TestCreationFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		isFilling := false
		opened := open(t, hookedDisk{d, func(operation, _ string) error {
			if isFilling && operation == "lock" { // The list has the collection now, and its files need more than the rest of the space.
				const large = 1 << 40
				d.SetSpace(large)
				free, err := d.Free("db")
				d.SetSpace(large - free + 100)
				return err
			}
			return nil
		}}, "db", plain)
		for _, isWaiting := range []bool{false, true} {
			name := map[bool]string{false: "Fruits", true: "Orders"}[isWaiting]
			isFilling = true
			if _, err := opened.CreateCollection(name); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("CreateCollection returned %v, want ErrUnavailable and ENOSPC", err)
			}
			expectMissing(t, opened, name) // Nobody ever wrote to it.
			if isWaiting {
				time.Sleep(time.Second)
				expectError(t, opened, name, shelf.ErrUnavailable) // There are files, and nobody can say what they are.
				expectStates(t, opened, "Fruits", "!Orders")
				time.Sleep(time.Second)
			}
			isFilling = false
			d.SetSpace(-1)
			create(t, opened, name)
			expectCollection(t, opened, name)
		}
	})
}

// If the folder cannot be listed, nobody knows which collections there are.
func TestFolderCannotBeListed(t *testing.T) {
	d := newDisk(1)
	errList := errors.New("only for this test")
	locked := lock(t, hookedDisk{d, func(operation, path string) error {
		if operation == "list" && path == "db" {
			return errList
		}
		return nil
	}}, "db")
	if err := locked.OpenCollections(plain); !errors.Is(err, errList) {
		t.Errorf("OpenCollections returned %v, want the error of the disk", err)
	}
	if _, err := locked.Collection("Fruits"); err == nil || errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Collection returned %v, want another error than ErrNotFound", err)
	}
}

// It is not known whether the new folder has the right name then, but that is no fault of the name.
func TestNewFolderCannotBeListed(t *testing.T) {
	errList := errors.New("only for this test")
	isCreated := false
	opened := open(t, hookedDisk{newDisk(1), func(operation, path string) error {
		isCreated = isCreated || operation == "create folder" && path == "db/Fruits"
		if isCreated && operation == "list" && path == "db" {
			return errList
		}
		return nil
	}}, "db", plain)
	_, err := opened.CreateCollection("Fruits")
	if !errors.Is(err, errList) || !errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, folder.ErrInvalidName) {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable and the error of the disk", err)
	}
}

// The data file of the only collection has the right key already, but there is no journal yet.
func TestWrongKeyForInterruptedCreation(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", withKeys(newKeys(t, "a")))
	create(t, opened, "Fruits")
	check(t, opened.Close())
	for path := range contentsOf(t, d, "db/Fruits") {
		if strings.HasSuffix(path, ".journal") {
			d.SetContent(path, nil)
		}
	}
	before := contentsOf(t, d, "db/Fruits")
	if err := lock(t, d, "db").OpenCollections(withKeys(newKeys(t, "b"))); !errors.Is(err, record.ErrWrongKey) {
		t.Errorf("OpenCollections returned %v, want ErrWrongKey", err)
	}
	if after := contentsOf(t, d, "db/Fruits"); !maps.Equal(after, before) {
		t.Error("the wrong key changed files")
	}
}

// Folders that this version can never open say nothing about the key.
func TestUnfinishedCollectionNextToUnusableFolders(t *testing.T) {
	d := newDisk(1)
	check(t, d.CreateFolder("db"))
	for name, file := range map[string]string{"Old": "apple", "caf\xe9": "0000000001.journal", "Fruits": shelf.LockName} {
		check(t, d.CreateFolder("db/"+name))
		d.SetContent("db/"+name+"/"+file, []byte{})
	}
	testdamage.List(t, d, "db", "Fruits", testdamage.Begun)
	testdamage.List(t, d, "db", "Old", testdamage.Begun)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	expectStates(t, opened, "Fruits", "!Old")
	expectNamedUnlisted(t, opened, "caf\xe9")
}
