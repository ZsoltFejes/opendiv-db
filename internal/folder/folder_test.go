package folder_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func TestCollectionsAreThereAgain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "above", "db")
	opened := open(t, disk.System{}, path, plain)
	expectStates(t, opened)
	expectMissing(t, opened, "Fruits")
	for _, name := range []string{"Orders", "Fruits", ".hidden"} {
		first := create(t, opened, name)
		if second, err := opened.CreateCollection(name); err != nil || second != first {
			t.Errorf("the second CreateCollection(%s) returned %p, %v, want %p", name, second, err, first)
		}
	}
	for range 2 {
		expectStates(t, opened, ".hidden", "Fruits", "Orders")
		for _, name := range []string{"Orders", "Fruits", ".hidden"} {
			expectCollection(t, opened, name)
		}
		check(t, opened.Close())
		opened = open(t, disk.System{}, path, plain)
	}
}

func TestInvalidNames(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	before, err := d.Entries("db")
	check(t, err)
	for _, name := range []string{"", "..", "a/b", "a\xffb", folder.LockName, folder.LostAndFound} {
		expectError(t, opened, name, folder.ErrInvalidName)
	}
	if after, err := d.Entries("db"); err != nil || !slices.Equal(after, before) {
		t.Errorf("there is %v, %v, want %v", after, err, before)
	}
}

func TestFolderIsLocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	first := lock(t, disk.System{}, path)
	if second, err := folder.Lock(disk.System{}, path); !errors.Is(err, disk.ErrInUse) || second != nil {
		t.Fatalf("the second Lock returned %v, %v, want ErrInUse", second, err)
	}
	check(t, first.Close())
	check(t, first.Close())
	check(t, lock(t, disk.System{}, path).Close())
}

// Another program can be changing everything in the folder until this one has the lock.
func TestLockIsTakenFirst(t *testing.T) {
	d := newDisk(1)
	first := open(t, d, "db", plain)
	create(t, first, "Fruits")
	var operations []string
	recorded := hookedDisk{d, func(operation, path string) error {
		operations = append(operations, operation+" "+path)
		return nil
	}}
	if _, err := folder.Lock(recorded, "db"); !errors.Is(err, disk.ErrInUse) {
		t.Errorf("Lock returned %v, want ErrInUse", err)
	}
	if want := []string{"lock db/.opendivdb-database"}; !slices.Equal(operations, want) {
		t.Errorf("without the lock, these operations were done: %q, want %q", operations, want)
	}
	check(t, first.Close())
	operations = nil
	open(t, recorded, "db", plain)
	if len(operations) < 2 || operations[0] != "lock db/.opendivdb-database" {
		t.Errorf("the operations are %q, want the lock first", operations)
	}
}

// The names of all folders that were created must be on the drive before a write is confirmed.
func TestFirstWriteSurvivesWithAllFolders(t *testing.T) {
	for seed := range uint64(100) {
		d := newDisk(seed)
		create(t, open(t, d, "above/higher/db", flushing), "Fruits")
		d.FailPower()
		expectCollection(t, open(t, d, "above/higher/db", flushing), "Fruits")
	}
}

// Somebody can have created the folder just before the program started.
func TestFirstWriteSurvivesInNewFolder(t *testing.T) {
	for seed := range uint64(100) {
		d := newDisk(seed)
		check(t, d.CreateFolder("db"))
		create(t, open(t, d, "db", flushing), "Fruits")
		d.FailPower()
		expectCollection(t, open(t, d, "db", flushing), "Fruits")
	}
}

// A program does not need permission to read the folder above.
func TestFolderAboveCannotBeFlushed(t *testing.T) {
	for name, exists := range map[string]bool{"new": false, "used before": true} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(1)
			if exists {
				check(t, lock(t, d, "db").Close())
			}
			lock(t, hookedDisk{d, func(operation, path string) error {
				if operation == "flush folder" && path == "." {
					return &fs.PathError{Op: "open", Path: path, Err: syscall.EACCES}
				}
				return nil
			}}, "db")
		})
	}
}

func TestFolderCannotBeCreated(t *testing.T) {
	path := t.TempDir()
	writeFile(t, "a file", path, "file")
	for _, one := range []string{"file", "file/db", "file/above/db"} {
		if _, err := folder.Lock(disk.System{}, filepath.Join(path, one)); err == nil {
			t.Errorf("Lock(%s) returned no error", one)
		}
	}
	errFlush := errors.New("only for this test")
	if _, err := folder.Lock(hookedDisk{newDisk(1), func(operation, path string) error {
		if operation == "flush folder" && path == "above" {
			return errFlush
		}
		return nil
	}}, "above/db"); !errors.Is(err, errFlush) {
		t.Errorf("Lock returned %v, want the error of the disk, because the new folder can get lost", err)
	}
}

// Both databases would overwrite each other's documents.
func TestLinkedCollectionIsInUse(t *testing.T) {
	top := t.TempDir()
	shared := filepath.Join(top, "shared")
	check(t, os.Mkdir(shared, 0o755))
	var databases []*folder.Folder
	for _, name := range []string{"first", "second"} {
		check(t, os.Mkdir(filepath.Join(top, name), 0o755))
		check(t, os.Symlink(shared, filepath.Join(top, name, "Fruits")))
	}
	databases = append(databases, open(t, disk.System{}, filepath.Join(top, "first"), plain))
	create(t, databases[0], "Fruits")
	testdamage.List(t, disk.System{}, filepath.Join(top, "second"), "Fruits", testdamage.InUse)
	databases = append(databases, open(t, disk.System{}, filepath.Join(top, "second"), plain))
	create(t, databases[1], "Orders")
	expectError(t, databases[1], "Fruits", shelf.ErrUnavailable, disk.ErrInUse)
	expectStates(t, databases[1], "!Fruits", "Orders")
	expectCollection(t, databases[0], "Fruits")
}

// If the first database creates the collection while the second one is open, the second one must not write to it either.
func TestLinkedEmptyFolderIsInUse(t *testing.T) {
	top := t.TempDir()
	shared := filepath.Join(top, "shared")
	check(t, os.Mkdir(shared, 0o755))
	var databases []*folder.Folder
	for _, name := range []string{"first", "second"} {
		check(t, os.Mkdir(filepath.Join(top, name), 0o755))
		check(t, os.Symlink(shared, filepath.Join(top, name, "Fruits")))
		testdamage.List(t, disk.System{}, filepath.Join(top, name), "Fruits", testdamage.Begun)
		databases = append(databases, open(t, disk.System{}, filepath.Join(top, name), plain))
	}
	create(t, databases[0], "Fruits")
	if _, err := databases[1].CreateCollection("Fruits"); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, disk.ErrInUse) {
		t.Errorf("CreateCollection returned %v, want ErrUnavailable and ErrInUse", err)
	}
}

// similarNames are pairs that some disks store in the same file: they differ in letter case or in how Unicode builds the letters.
var similarNames = [][2]string{
	{"Apple", "apple"},
	{"k\u00e9k", "ke\u0301k"},
	{"stra\u00dfe", "strasse"},
	{"\u039f\u0394\u039f\u03a3", "\u03bf\u03b4\u03bf\u03c2"},
	{"\ufb01", "fi"},
}

func expectOccupied(t *testing.T, f *folder.Folder, name, by string) {
	t.Helper()
	_, err := f.CreateCollection(name)
	var occupied *folder.OccupiedError
	if !errors.As(err, &occupied) || occupied.Collection != by || !errors.Is(err, folder.ErrInvalidName) {
		t.Errorf("CreateCollection(%+q) returned %v, want an OccupiedError with %+q", name, err, by)
	}
}

func TestSimilarNames(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			opened := open(t, disk.System{}, path, plain)
			for _, pair := range similarNames {
				create(t, opened, pair[0])
			}
			for range 2 {
				for _, pair := range similarNames {
					expectOccupied(t, opened, pair[1], pair[0])
					expectMissing(t, opened, pair[1])
					expectCollection(t, opened, pair[0])
				}
				check(t, opened.Close())
				opened = open(t, disk.System{}, path, plain)
			}
		})
	}
}

func TestOccupiedByOtherThings(t *testing.T) {
	for name, path := range testFolders(t) {
		t.Run(name, func(t *testing.T) {
			newDatabase(t, path)
			writeFile(t, "a file", path, "Apple")
			check(t, os.Mkdir(filepath.Join(path, "Pear"), 0o755)) // It is empty, so it is no collection.
			check(t, os.Symlink(filepath.Join(path, "nowhere"), filepath.Join(path, "Plum")))
			opened := open(t, disk.System{}, path, plain)
			expectOccupied(t, opened, "Apple", "Apple")
			expectOccupied(t, opened, "apple", "Apple")
			expectOccupied(t, opened, "pear", "Pear")
			expectOccupied(t, opened, "plum", "Plum")
			// This link is new, so nobody knows yet that there is a collection which cannot be used.
			check(t, os.Symlink(filepath.Join(path, "nowhere"), filepath.Join(path, "Fig")))
			if _, err := opened.CreateCollection("Fig"); !errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, folder.ErrInvalidName) {
				t.Errorf("CreateCollection returned %v, want ErrUnavailable", err)
			}
			expectStates(t, opened)
			expectNamedUnlisted(t, opened, "Pear", "Plum")
		})
	}
}

// A disk that tells letter case apart can have both, for example because somebody copied them there.
func TestTwoSimilarCollections(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Apple")
	other := open(t, d, "other", plain)
	create(t, other, "apple")
	check(t, opened.Close())
	check(t, other.Close())
	files, err := d.Entries("other/apple")
	check(t, err)
	check(t, d.CreateFolder("db/apple"))
	for _, file := range files {
		d.SetContent("db/apple/"+file.Name, d.Content("other/apple/"+file.Name))
	}
	testdamage.List(t, d, "db", "apple", testdamage.InUse)
	opened = open(t, d, "db", plain)
	expectStates(t, opened, "Apple", "apple")
	expectCollection(t, opened, "Apple")
	expectCollection(t, opened, "apple")
}

func TestNamesThatTheDiskRefuses(t *testing.T) {
	t.Run("too long", func(t *testing.T) {
		path := t.TempDir()
		opened := open(t, disk.System{}, path, plain)
		before := everythingIn(t, path)
		name := strings.Repeat("a", 300)
		if _, err := opened.CreateCollection(name); !errors.Is(err, folder.ErrInvalidName) || errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("CreateCollection returned %v, want ErrInvalidName", err)
		}
		expectMissing(t, opened, name)
		expectStates(t, opened)
		expectUnchanged(t, path, before)
	})
	// Some disks build the letters of names in their own way. The collection would have another name after opening the database again.
	t.Run("stored as another name", func(t *testing.T) {
		d := renamingDisk{newDisk(1)}
		opened := open(t, d, "db", plain)
		if _, err := opened.CreateCollection("k\u00e9k"); !errors.Is(err, folder.ErrInvalidName) {
			t.Errorf("CreateCollection returned %v, want ErrInvalidName", err)
		}
		if entries, err := d.Entries("db"); err != nil || len(entries) != 3 {
			t.Errorf("the folder has %v, %v, want only the lock and the list", entries, err)
		}
		create(t, opened, "ke\u0301k")
	})
}

// renamingDisk stores one letter as two.
type renamingDisk struct{ disk.Disk }

func (r renamingDisk) CreateFolder(path string) error {
	return r.Disk.CreateFolder(strings.ReplaceAll(path, "\u00e9", "e\u0301"))
}

func (r renamingDisk) Remove(path string) error {
	return r.Disk.Remove(strings.ReplaceAll(path, "\u00e9", "e\u0301"))
}

func TestPermissions(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root has all permissions")
	}
	for name, hasLockFile := range map[string]bool{"new": false, "used before": true} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			if hasLockFile {
				check(t, lock(t, disk.System{}, path).Close())
			}
			check(t, os.Chmod(path, 0o555))
			defer func() { check(t, os.Chmod(path, 0o755)) }()
			if _, err := folder.Lock(disk.System{}, path); !errors.Is(err, fs.ErrPermission) || !strings.Contains(err.Error(), "no permission to change") {
				t.Errorf("Lock returned %v, want that the permission is missing", err)
			}
			check(t, os.Chmod(path, 0o755))
			opened := open(t, disk.System{}, path, plain) // The lock must be free again.
			if entries, err := os.ReadDir(path); err != nil || len(entries) != 3 {
				t.Errorf("the folder has %v, %v, want only the lock and the list", entries, err)
			}
			check(t, opened.Close())
		})
	}
}

func TestFullDriveIsNoReasonNotToOpen(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	check(t, opened.Close())
	full := hookedDisk{d, func(operation, path string) error {
		if operation == "create" {
			return &fs.PathError{Op: "open", Path: path, Err: syscall.ENOSPC}
		}
		return nil
	}}
	expectCollection(t, open(t, full, "db", plain), "Fruits")
}

func TestEmptyFolderIsNoCollection(t *testing.T) {
	path := t.TempDir()
	check(t, os.Mkdir(filepath.Join(path, "Fruits"), 0o755))
	// A collection can be a link to a whole volume, and operating systems have files of their own there.
	check(t, os.MkdirAll(filepath.Join(path, "Orders", folder.LostAndFound), 0o755))
	writeFile(t, "from macOS", path, "Orders", ".DS_Store")
	opened := open(t, disk.System{}, path, plain)
	expectStates(t, opened)
	for _, name := range []string{"Fruits", "Orders"} {
		expectMissing(t, opened, name)
		create(t, opened, name)
		expectCollection(t, opened, name)
	}
	expectStates(t, opened, "Fruits", "Orders")
}

// The folder of a volume is empty until the volume is there.
func TestVolumeArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		original, path := filepath.Join(top, "original"), filepath.Join(top, "db")
		used := open(t, disk.System{}, original, plain)
		create(t, used, "Fruits")
		check(t, used.Close())
		check(t, os.MkdirAll(filepath.Join(path, "Fruits"), 0o755))
		testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
		opened := open(t, disk.System{}, path, plain)
		expectMissing(t, opened, "Fruits")
		check(t, os.Remove(filepath.Join(path, "Fruits")))
		check(t, os.Rename(filepath.Join(original, "Fruits"), filepath.Join(path, "Fruits")))
		expectMissing(t, opened, "Fruits") // It looks at most once per second.
		time.Sleep(time.Second)
		expectCollection(t, opened, "Fruits")
		expectStates(t, opened, "Fruits")
	})
}

func TestLookAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		original, path := filepath.Join(top, "original"), filepath.Join(top, "db")
		used := open(t, disk.System{}, original, plain)
		create(t, used, "Fruits")
		check(t, used.Close())
		for _, name := range []string{"Fruits", "Empty"} {
			check(t, os.MkdirAll(filepath.Join(path, name), 0o755))
			testdamage.List(t, disk.System{}, path, name, testdamage.Begun)
		}
		opened := open(t, disk.System{}, path, plain)
		time.Sleep(time.Second)
		opened.LookAgain()
		expectStates(t, opened)
		check(t, os.Remove(filepath.Join(path, "Fruits")))
		check(t, os.Rename(filepath.Join(original, "Fruits"), filepath.Join(path, "Fruits")))
		time.Sleep(time.Second)
		opened.LookAgain()
		expectStates(t, opened, "Fruits")
		expectCollection(t, opened, "Fruits")
		check(t, opened.Close())
		opened.LookAgain() // It must not open anything after Close.
	})
}

func TestLookNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		original, path := filepath.Join(top, "original"), filepath.Join(top, "db")
		used := open(t, disk.System{}, original, plain)
		create(t, used, "Empty")
		create(t, used, "Link")
		check(t, used.Close())
		check(t, os.MkdirAll(filepath.Join(path, "Empty"), 0o755))
		check(t, os.Symlink("nowhere", filepath.Join(path, "Link")))
		testdamage.List(t, disk.System{}, path, "Empty", testdamage.Begun)
		testdamage.List(t, disk.System{}, path, "Link", testdamage.Begun)
		opened := open(t, disk.System{}, path, plain)
		// No time passes, so both were just tried.
		for _, name := range []string{"Empty", "Link"} {
			check(t, errors.Join(os.Remove(filepath.Join(path, name)), os.Rename(filepath.Join(original, name), filepath.Join(path, name))))
		}
		opened.LookAgain()
		if _, err := opened.Collection("Empty"); err == nil {
			t.Error("the collection was tried again at once, so this test shows nothing")
		}
		opened.LookNow()
		expectStates(t, opened, "Empty", "Link")
		expectCollection(t, opened, "Empty")
		expectCollection(t, opened, "Link")
		check(t, opened.Close())
		opened.LookNow() // It must not open anything after Close.
	})
}

// Whoever copies the database must hear of documents that nobody announced, and only of those.
func TestArrivalsAreAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		original, path := filepath.Join(top, "original"), filepath.Join(top, "db")
		used := open(t, disk.System{}, original, plain)
		names := []string{"There", "Empty", "Link", "Written"}
		for _, name := range names {
			create(t, used, name)
		}
		check(t, used.Close())
		check(t, os.Mkdir(path, 0o755))
		for _, name := range names {
			testdamage.List(t, disk.System{}, path, name, testdamage.Begun)
		}
		arrive := func(name string) {
			check(t, errors.Join(os.RemoveAll(filepath.Join(path, name)), os.Rename(filepath.Join(original, name), filepath.Join(path, name))))
			time.Sleep(time.Second)
		}
		arrive("There")
		check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
		check(t, os.Mkdir(filepath.Join(path, "Written"), 0o755))
		check(t, os.Symlink("nowhere", filepath.Join(path, "Link")))

		var arrived []string
		opened := lock(t, disk.System{}, path)
		opened.NotifyArrivals(func(name string) { arrived = append(arrived, name) })
		check(t, opened.OpenCollections(plain))
		create(t, opened, "New")
		expect := func(when string, wanted ...string) {
			t.Helper()
			if !slices.Equal(arrived, wanted) {
				t.Errorf("%s, %q were announced, want %q", when, arrived, wanted)
			}
		}
		expect("after opening the folder and creating a collection")
		arrive("Empty")
		opened.LookAgain()
		opened.LookAgain()
		expect("after a volume arrived", "Empty")
		arrive("Link")
		expectCollection(t, opened, "Link")
		expect("after a link leads somewhere", "Empty", "Link")
		arrive("Written")
		create(t, opened, "Written") // A write is the first to find it.
		expect("after a write", "Empty", "Link", "Written")
		time.Sleep(time.Minute)
		for _, name := range append(names, "New") {
			expectCollection(t, opened, name)
		}
		expect("later", "Empty", "Link", "Written")
	})
}

func TestCheckPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	opened := open(t, disk.System{}, path, plain)
	check(t, opened.CheckPlace())
	check(t, os.Rename(path, path+" away"))
	expectReplaced := func(when string) {
		t.Helper()
		if err := opened.CheckPlace(); !errors.Is(err, folder.ErrReplaced) || !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("%s, CheckPlace returned %v, want ErrReplaced and ErrUnavailable", when, err)
		}
	}
	expectReplaced("without the folder")
	check(t, os.CopyFS(path, os.DirFS(path+" away")))
	expectReplaced("with a copy of the folder")
	check(t, os.RemoveAll(path))
	check(t, os.Rename(path+" away", path))
	check(t, opened.CheckPlace())
}

// Writing must find the documents at once, because otherwise there would be two collections.
func TestVolumeArrivesBeforeAWrite(t *testing.T) {
	top := t.TempDir()
	original, path := filepath.Join(top, "original"), filepath.Join(top, "db")
	used := open(t, disk.System{}, original, plain)
	create(t, used, "Fruits")
	check(t, used.Close())
	check(t, os.MkdirAll(filepath.Join(path, "Fruits"), 0o755))
	testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
	opened := open(t, disk.System{}, path, plain)
	check(t, os.Remove(filepath.Join(path, "Fruits")))
	check(t, os.Rename(filepath.Join(original, "Fruits"), filepath.Join(path, "Fruits")))
	_, err := opened.CreateCollection("Fruits")
	check(t, err)
	expectCollection(t, opened, "Fruits")
}

// Nothing was ever in these folders, so nobody can miss anything.
func TestUnusedFolderIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := t.TempDir()
		check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
		check(t, os.Symlink(filepath.Join(path, "nowhere"), filepath.Join(path, "Link")))
		testdamage.List(t, disk.System{}, path, "Link", testdamage.Begun)
		opened := open(t, disk.System{}, path, plain)
		expectStates(t, opened, "!Link")
		check(t, os.Remove(filepath.Join(path, "Empty")))
		check(t, os.Remove(filepath.Join(path, "Link")))
		for range 2 {
			time.Sleep(time.Second)
			expectMissing(t, opened, "Empty")
			expectMissing(t, opened, "Link")
			expectStates(t, opened)
		}
		create(t, opened, "Empty")
		create(t, opened, "Link")
		expectStates(t, opened, "Empty", "Link")
	})
}

func TestLinkThatLeadsNowhereIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		top := t.TempDir()
		away, path := filepath.Join(top, "away"), filepath.Join(top, "db")
		used := open(t, disk.System{}, filepath.Join(top, "original"), plain)
		create(t, used, "Fruits")
		check(t, used.Close())
		check(t, errors.Join(os.Mkdir(path, 0o755), os.Symlink(away, filepath.Join(path, "Fruits"))))
		testdamage.List(t, disk.System{}, path, "Fruits", testdamage.Begun)
		opened := open(t, disk.System{}, path, plain)
		expectError(t, opened, "Fruits", shelf.ErrUnavailable, fs.ErrNotExist)
		expectStates(t, opened, "!Fruits")
		check(t, os.Rename(filepath.Join(top, "original", "Fruits"), away))
		time.Sleep(time.Second - time.Nanosecond)
		expectError(t, opened, "Fruits", shelf.ErrUnavailable) // Not again before a second has passed.
		time.Sleep(time.Nanosecond)
		expectCollection(t, opened, "Fruits")
		expectStates(t, opened, "Fruits")
	})
}

func TestManyUsersTryOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		opened := open(t, d, "db", plain)
		create(t, opened, "Fruits")
		check(t, opened.Close())
		other, err := d.Lock("db/Fruits/" + shelf.LockName)
		check(t, err)
		var attempts atomic.Int32
		opened = open(t, hookedDisk{d, func(operation, path string) error {
			if operation == "lock" && path == "db/Fruits/"+shelf.LockName {
				attempts.Add(1)
			}
			return nil
		}}, "db", plain)
		time.Sleep(time.Second)
		var group sync.WaitGroup
		for range 100 {
			group.Go(func() { expectError(t, opened, "Fruits", disk.ErrInUse) })
		}
		group.Wait()
		if count := attempts.Load(); count != 2 {
			t.Errorf("there were %d attempts, want one when the database was opened and one a second later", count)
		}
		check(t, other.Close())
	})
}

func TestFailedFlushIsNotTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		opened := open(t, d, "db", plain)
		created := create(t, opened, "Fruits")
		d.SetFailures(1)
		if err := created.Flush(); !errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("Flush returned %v, want ErrUnavailable", err)
		}
		d.SetFailures(0)
		time.Sleep(time.Hour)
		found, err := opened.CreateCollection("Fruits")
		if err != nil || found != created {
			t.Fatalf("CreateCollection returned %p, %v, want %p as before", found, err, created)
		}
		if _, err := found.Write("pear", []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("Write returned %v, want ErrUnavailable until the database is opened again", err)
		}
	})
}

func TestClose(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	created := create(t, opened, "Fruits")
	check(t, opened.Close())
	check(t, opened.Close())
	expectError(t, opened, "Fruits", shelf.ErrClosed)
	if err := opened.OpenCollections(plain); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("OpenCollections returned %v, want ErrClosed", err)
	}
	expectError(t, opened, "Orders", shelf.ErrClosed) // ErrNotFound would say that the database does not have it.
	if states := opened.States(); len(states) != 1 || states[0].Name != "Fruits" || !errors.Is(states[0].Err, shelf.ErrClosed) {
		t.Errorf("States returned %v, want Fruits with ErrClosed", states)
	}
	if _, err := created.Read("apple"); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("Read returned %v, want ErrClosed", err)
	}
	expectCollection(t, open(t, d, "db", plain), "Fruits")
}

// The next program can use everything as soon as Close returns.
func TestNothingIsOpenedDuringClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		opened := open(t, d, "db", plain)
		create(t, opened, "Fruits")
		check(t, opened.Close())
		other, err := d.Lock("db/Fruits/" + shelf.LockName)
		check(t, err)
		opened = open(t, d, "db", plain)
		time.Sleep(time.Second)
		check(t, opened.Close())
		check(t, other.Close())
		if _, err := opened.CollectionDuringClose("Fruits"); !errors.Is(err, shelf.ErrClosed) {
			t.Errorf("Collection returned %v, want ErrClosed", err)
		}
		expectCollection(t, open(t, d, "db", plain), "Fruits")
	})
}

// slowCreation returns a database that stops while it creates Fruits, until the returned function is called.
func slowCreation(t *testing.T) (opened *folder.Folder, isStarted chan struct{}, goOn func()) {
	started, wait := make(chan struct{}), make(chan struct{})
	opened = open(t, hookedDisk{newDisk(1), func(operation, path string) error {
		if operation == "create folder" && path == "db/Fruits" {
			close(started)
			<-wait
		}
		return nil
	}}, "db", plain)
	return opened, started, func() {
		time.Sleep(20 * time.Millisecond) // Usually enough for the others to wait for the creation. If not, the test finds less.
		close(wait)
	}
}

func TestCreatedTwiceAtOnce(t *testing.T) {
	opened, isStarted, goOn := slowCreation(t)
	var created [2]*shelf.Shelf
	var problems [2]error
	var group sync.WaitGroup
	group.Go(func() { created[0], problems[0] = opened.CreateCollection("Fruits") })
	<-isStarted
	group.Go(func() { created[1], problems[1] = opened.CreateCollection("Fruits") })
	goOn()
	group.Wait()
	if created[0] == nil || created[0] != created[1] {
		t.Errorf("there are two collections: %p, %p, %v", created[0], created[1], problems)
	}
}

func isClosed(f *folder.Folder) bool {
	_, err := f.Collection("Fruits")
	return errors.Is(err, shelf.ErrClosed)
}

func TestClosedWhileCreating(t *testing.T) {
	opened, isStarted, goOn := slowCreation(t)
	var err error
	var group sync.WaitGroup
	group.Go(func() { _, _ = opened.CreateCollection("Fruits") })
	<-isStarted
	group.Go(func() { _, err = opened.CreateCollection("Orders") })
	time.Sleep(20 * time.Millisecond)
	group.Go(func() { check(t, opened.Close()) })
	for !isClosed(opened) {
		time.Sleep(time.Millisecond)
	}
	goOn()
	group.Wait()
	if !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("the creation that began after Close was called returned %v, want ErrClosed", err)
	}
}

func TestCloseReturnsErrorsAndFreesTheLock(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	create(t, opened, "Orders")
	d.SetFailures(1)
	err := opened.Close()
	d.SetFailures(0)
	if !errors.Is(err, shelf.ErrUnavailable) || !strings.Contains(err.Error(), "Fruits") || !strings.Contains(err.Error(), "Orders") {
		t.Errorf("Close returned %v, want ErrUnavailable for both collections", err)
	}
	opened = open(t, d, "db", plain)
	expectCollection(t, opened, "Fruits")
	expectCollection(t, opened, "Orders")
}

func TestNotOpened(t *testing.T) {
	d := newDisk(1)
	locked := lock(t, d, "db")
	if _, err := locked.Collection("Fruits"); err == nil || errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Collection returned %v, want another error than ErrNotFound", err)
	}
	if _, err := locked.CreateCollection("Fruits"); err == nil {
		t.Error("CreateCollection returned no error")
	}
	check(t, locked.Close())
}

// Eight are enough to be fast, and few enough not to need much memory for recovering all of them.
func TestSeveralAreOpenedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk(1)
		opened := open(t, d, "db", plain)
		for number := range 20 {
			create(t, opened, string(rune('a'+number)))
		}
		check(t, opened.Close())
		var mutex sync.Mutex
		running, most := 0, 0
		slow := hookedDisk{d, func(operation, path string) error {
			if operation != "lock" || path == "db/"+folder.LockName {
				return nil
			}
			mutex.Lock()
			running++
			most = max(most, running)
			mutex.Unlock()
			time.Sleep(time.Second)
			mutex.Lock()
			running--
			mutex.Unlock()
			return nil
		}}
		opened = open(t, slow, "db", plain)
		if most != 8 {
			t.Errorf("%d collections were opened at once, want 8", most)
		}
		if states := opened.States(); len(states) != 20 {
			t.Errorf("there are %d collections, want 20", len(states))
		}
	})
}

// A panic in a goroutine would end the whole program.
func TestPanicWhileOpening(t *testing.T) {
	d := newDisk(1)
	opened := open(t, d, "db", plain)
	create(t, opened, "Fruits")
	create(t, opened, "Orders")
	check(t, opened.Close())
	opened = open(t, d, "db", func(collection string) shelf.Settings {
		if collection == "Fruits" {
			panic("only for this test")
		}
		return plain(collection)
	})
	expectStates(t, opened, "!Fruits", "Orders")
	expectError(t, opened, "Fruits", shelf.ErrUnavailable)
}

func TestManyUsers(t *testing.T) {
	opened := open(t, newDisk(1), "db", plain)
	var group sync.WaitGroup
	created := make([]*shelf.Shelf, 16)
	for user := range created {
		group.Go(func() {
			// Of two similar names, only one can win.
			name := []string{"Fruits", "fruits"}[user%2]
			found, err := opened.CreateCollection(name)
			if err != nil && !errors.Is(err, folder.ErrInvalidName) {
				t.Errorf("CreateCollection returned %v", err)
			}
			created[user] = found
			if _, err := opened.Collection(name); err != nil && !errors.Is(err, shelf.ErrNotFound) {
				t.Errorf("Collection returned %v", err)
			}
			opened.States()
		})
	}
	group.Wait()
	created = slices.DeleteFunc(created, func(one *shelf.Shelf) bool { return one == nil })
	if len(created) != 8 || len(slices.Compact(created)) != 1 {
		t.Errorf("there are %d results, want 8 times the same collection", len(created))
	}
	for range 4 {
		group.Go(func() { _ = opened.Close() })
		group.Go(func() {
			if _, err := opened.CreateCollection("Orders"); err != nil && !errors.Is(err, shelf.ErrClosed) {
				t.Errorf("CreateCollection returned %v", err)
			}
		})
	}
	group.Wait()
}
