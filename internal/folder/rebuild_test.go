package folder_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// withNames returns settings whose keys also depend on the name of the collection.
func withNames(t testing.TB, letter string) func(string) shelf.Settings {
	t.Helper()
	keys, err := encryption.NewKeys(strings.Repeat(letter, 26), "")
	check(t, err)
	return func(collection string) shelf.Settings { return shelf.Settings{Keys: keys.ForCollection(collection)} }
}

// withoutList creates collections in a new database, whose list is damaged then, and returns what that had.
func withoutList(t testing.TB, settings func(string) shelf.Settings, names ...string) (path string, listed map[string]register.Entry) {
	t.Helper()
	path = t.TempDir()
	f := open(t, disk.System{}, path, settings)
	for _, name := range names {
		create(t, f, name)
	}
	check(t, f.Close())
	listed, _, err := register.Read(disk.System{}, path)
	check(t, err)
	for _, name := range register.FileNames {
		writeFile(t, "damaged", path, name)
	}
	return path, listed
}

// filesOf returns the files in the folder of a collection that have this suffix.
func filesOf(t testing.TB, path, suffix string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(path, "*"+suffix))
	if err != nil || len(files) == 0 {
		t.Fatalf("%s has no file with the suffix %s: %v", path, suffix, err)
	}
	return files
}

// damageHeaders leaves no header in the files of a collection.
func damageHeaders(t testing.TB, path string) {
	t.Helper()
	for _, file := range append(filesOf(t, path, datafile.Suffix), filesOf(t, path, journal.Suffix)...) {
		writeFile(t, "damaged", file)
	}
}

// leftOut is a folder that RebuildList reports, with the error that is the reason.
type leftOut struct {
	Name   string
	Reason error
}

// expectRebuilt expects this list, and that nothing was left out except folders that have one of these reasons.
func expectRebuilt(
	t testing.TB, d disk.Disk, path string, settings func(string) shelf.Settings, want map[string]register.Entry, reasons ...leftOut,
) {
	t.Helper()
	locked := lock(t, d, path)
	rebuilt, states, err := locked.RebuildList(settings)
	if names := slices.Sorted(maps.Keys(want)); err != nil || !slices.Equal(rebuilt, names) {
		t.Errorf("RebuildList returned %q, %v, want %q", rebuilt, err, names)
	}
	isSame := func(state folder.State, wanted leftOut) bool {
		isExplained := errors.Is(state.Err, shelf.ErrUnavailable) && errors.Is(state.Err, wanted.Reason)
		// Programs take the path out of the text with the PathError.
		_, hasPath := errors.AsType[*fs.PathError](state.Err)
		isFromDisk := errors.Is(wanted.Reason, fs.ErrPermission) || errors.Is(wanted.Reason, fs.ErrNotExist)
		return state.Name == wanted.Name && isExplained && hasPath == isFromDisk && strings.HasPrefix(state.Err.Error(), fmt.Sprintf("collection %q: ", wanted.Name))
	}
	if !slices.EqualFunc(states, reasons, isSame) {
		t.Errorf("RebuildList left out %v, want %v", states, reasons)
	}
	check(t, locked.Close())
	if entries, _, err := register.Read(disk.System{}, path); err != nil || !maps.Equal(entries, want) {
		t.Errorf("the list has %v, %v, want %v", entries, err, want)
	}
}

// denyingDisk refuses permission for one path.
func denyingDisk(denied string) disk.Disk {
	return hookedDisk{disk.System{}, func(_, used string) error {
		if used == denied {
			return &fs.PathError{Op: "open", Path: used, Err: syscall.EACCES}
		}
		return nil
	}}
}

// What is not in the list is not missed when its folder is gone, so damage is no reason to leave a collection out.
func TestRebuildListTakesIn(t *testing.T) {
	settings := withNames(t, "a")
	path, want := withoutList(t, settings, ".hidden", "Damaged", "Fruits", "Two collections", "Without a journal")
	damageHeaders(t, filepath.Join(path, "Damaged"))
	for _, file := range filesOf(t, filepath.Join(path, "Without a journal"), journal.Suffix) {
		check(t, os.Remove(file))
	}
	other, err := os.ReadFile(filepath.Join(path, "Fruits", datafile.Name(1)))
	check(t, err)
	writeFile(t, string(other), path, "Two collections", datafile.Name(99))
	for _, name := range []string{"Damaged", "Two collections"} { // Nobody can say which ID is right.
		want[name] = register.Entry{State: register.Live}
	}
	expectRebuilt(t, disk.System{}, path, settings, want)
	expectError(t, open(t, disk.System{}, path, settings), "Damaged", shelf.ErrUnavailable)
}

func TestRebuildListLeavesOut(t *testing.T) {
	settings := withNames(t, "a")
	path, _ := withoutList(t, settings, "Guests")
	// Its name is wrong, but it is the only one that shows that the key is right.
	check(t, os.Rename(filepath.Join(path, "Guests"), filepath.Join(path, "Renamed")))
	for _, name := range []string{"Another key", "Strangers"} { // One is before the other name, and one behind it.
		copyTo(t, filepath.Join(path, name), elsewhere(t, name, withNames(t, "b")))
	}
	writeFile(t, "damaged", path, folder.LostAndFound, datafile.Name(1))
	check(t, errors.Join(os.Mkdir(filepath.Join(path, "Empty"), 0o755), os.Symlink("nowhere", filepath.Join(path, "link.tmp"))))
	writeFile(t, "nobody can see this", path, ".hidden", datafile.Name(1))
	writeFile(t, "", path, "Interrupted creation", shelf.LockName)
	writeFile(t, `{"ID":"apple"}`, path, "Version 3", "apple")
	writeFile(t, "a file", path, "notes.txt")
	expectRebuilt(t, denyingDisk(filepath.Join(path, ".hidden")), path, settings, map[string]register.Entry{},
		leftOut{".hidden", fs.ErrPermission}, leftOut{"Another key", record.ErrWrongKey}, leftOut{"Renamed", shelf.ErrOtherName},
		leftOut{"Strangers", record.ErrWrongKey}, leftOut{"link.tmp", fs.ErrNotExist})
}

// A list that was written from half the facts could lack a collection, and nobody would miss that when its folder is gone.
func TestRebuildListRefuses(t *testing.T) {
	data := filepath.Join("Orders", datafile.Name(1))
	for name, test := range map[string]struct {
		prepare func(t *testing.T, path string)
		letter  string
		// denied cannot be read.
		denied string
		want   error
	}{
		// The damaged collection says nothing about the key.
		"another key": {prepare: func(t *testing.T, path string) { damageHeaders(t, filepath.Join(path, "Orders")) }, letter: "b", want: record.ErrWrongKey},
		"a link that leads nowhere": {prepare: func(t *testing.T, path string) {
			check(t, os.Symlink("nowhere", filepath.Join(path, "Volume")))
		}, letter: "a", want: fs.ErrNotExist},
		"a file from a newer version": {prepare: func(t *testing.T, path string) {
			content, err := os.ReadFile(filepath.Join(path, data))
			check(t, err)
			const versionPlace, checksumPlace = 7, 84
			content[versionPlace]++
			binary.LittleEndian.PutUint32(content[checksumPlace:], crc32.Checksum(content[:checksumPlace], crc32.MakeTable(crc32.Castagnoli)))
			writeFile(t, string(content), path, data)
		}, letter: "a", want: record.ErrNewerVersion},
		"a folder without permission": {letter: "a", denied: "Orders", want: fs.ErrPermission},
		"a file without permission":   {letter: "a", denied: data, want: fs.ErrPermission},
	} {
		t.Run(name, func(t *testing.T) {
			path, _ := withoutList(t, withNames(t, "a"), "Fruits", "Orders")
			if test.prepare != nil {
				test.prepare(t, path)
			}
			before := everythingIn(t, path)
			d := disk.Disk(disk.System{})
			if test.denied != "" {
				d = denyingDisk(filepath.Join(path, test.denied))
			}
			rebuilt, states, err := lock(t, d, path).RebuildList(withNames(t, test.letter))
			if !errors.Is(err, test.want) || rebuilt != nil || states != nil {
				t.Errorf("RebuildList returned %q, %v, %v, want only %v", rebuilt, states, err, test.want)
			}
			expectUnchanged(t, path, before)
		})
	}
}

func TestRebuildListAfterEveryInterruption(t *testing.T) {
	names := []string{"Fruits", "Orders"}
	for start, content := range map[string][]byte{"without a list": nil, "with a damaged list": []byte("damaged")} {
		t.Run(start, func(t *testing.T) {
			for seed := range uint64(40) { // Each power failure takes something else.
				for operations, isDone := 0, false; !isDone; operations++ {
					d := newDisk(seed)
					f := open(t, d, "db", flushing)
					for _, name := range names {
						create(t, f, name)
					}
					check(t, f.Close())
					want, _, err := register.Read(d, "db")
					check(t, err)
					for _, name := range register.FileNames {
						d.SetContent("db/"+name, content)
					}

					d.StopAfter(operations)
					if f, err = folder.Lock(d, "db"); err == nil {
						_, _, err = f.RebuildList(flushing)
						_ = f.Close()
					}
					isDone = err == nil
					if isPowerFailure := seed > 0; isPowerFailure {
						d.FailPower()
					} else {
						d.Restart()
					}
					entries, _, _ := register.Read(d, "db")
					isWhole := maps.Equal(entries, want)
					if !isWhole && (isDone || len(entries) > 0) {
						t.Fatalf("stopped after %d operations, the list has %v, want %v", operations, entries, want)
					}
					// An empty list would be readable too.
					rebuilt, _, err := lock(t, d, "db").RebuildList(flushing)
					if isWhole && !errors.Is(err, register.ErrReadable) || !isWhole && (err != nil || !slices.Equal(rebuilt, names)) {
						t.Fatalf("stopped after %d operations, with a whole list %t, the next attempt returned %q, %v", operations, isWhole, rebuilt, err)
					}
				}
			}
		})
	}
}

// Nothing has to be rebuilt then, so another error would only lead the owner to change something.
func TestRebuildListThatCanBeRead(t *testing.T) {
	path, listed := withoutList(t, withNames(t, "a"), "Fruits")
	expectRebuilt(t, disk.System{}, path, withNames(t, "a"), listed)
	writeFile(t, "damaged", path, register.FileNames[0])
	expectRefused := func(when, letter string) {
		t.Helper()
		before := everythingIn(t, path)
		locked := lock(t, disk.System{}, path)
		if rebuilt, _, err := locked.RebuildList(withNames(t, letter)); !errors.Is(err, register.ErrReadable) {
			t.Errorf("%s, RebuildList returned %q, %v, want ErrReadable", when, rebuilt, err)
		}
		check(t, locked.Close())
		expectUnchanged(t, path, before)
	}
	expectRefused("with a wrong key", "b")
	check(t, os.Symlink("nowhere", filepath.Join(path, "Volume")))
	expectRefused("with a link that leads nowhere", "a")
}

// What was found in one folder must not become the list of another one.
func TestRebuildListInReplacedDatabase(t *testing.T) {
	withoutCollections := t.TempDir()
	check(t, lock(t, disk.System{}, withoutCollections).Close())
	for name, test := range map[string]struct {
		// The other folder comes when swapAt is used for this time.
		other, swapAt string
		use           int
	}{
		"before the collections are read": {filepath.Dir(elsewhere(t, "Orders", plain)), ".", 1},
		"before the list is written":      {withoutCollections, register.FileNames[0], 2},
	} {
		t.Run(name, func(t *testing.T) {
			path, _ := withoutList(t, plain, "Fruits")
			isLocked, uses := false, 0
			var before map[string]string
			locked := lock(t, hookedDisk{disk.System{}, func(_, used string) error {
				if isLocked && used == filepath.Join(path, test.swapAt) {
					uses++
				}
				if uses == test.use && before == nil {
					check(t, errors.Join(os.Rename(path, path+" moved"), os.Rename(test.other, path)))
					before = everythingIn(t, path)
				}
				return nil
			}}, path)
			isLocked = true
			if rebuilt, _, err := locked.RebuildList(plain); !errors.Is(err, folder.ErrReplaced) {
				t.Errorf("RebuildList returned %q, %v, want ErrReplaced", rebuilt, err)
			}
			expectUnchanged(t, path, before)
		})
	}
}
