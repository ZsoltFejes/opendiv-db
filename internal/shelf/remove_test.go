package shelf_test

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

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func always() error { return nil }

func namesIn(t testing.TB, d disk.Disk, path string) (names []string) {
	t.Helper()
	entries, err := d.Entries(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	check(t, err)
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}

func expectNames(t testing.TB, d disk.Disk, path string, want ...string) {
	t.Helper()
	if got := namesIn(t, d, path); !slices.Equal(got, want) {
		t.Errorf("%s has %q, want %q", path, got, want)
	}
}

// removeAll calls Remove with the ID that the files had before anything happened to them.
func removeAll(d disk.Disk, path string, id record.CollectionID, check, removed func() error) error {
	return shelf.Remove(d, path, shelf.Removal{ID: id, Check: check, Removed: removed})
}

func idOf(t testing.TB, d disk.Disk, path string) record.CollectionID {
	t.Helper()
	id, err := shelf.IDOf(d, path)
	check(t, err)
	return id
}

// removable returns a disk with a closed collection that has several data files and all kinds of files that can be set aside.
func removable(t testing.TB, seed uint64) *simulated.Disk {
	t.Helper()
	d := diskOf(t, seed)
	s := open(t, d, splitting())
	for number := range 6 {
		write(t, s, fmt.Sprint(number), "x")
	}
	check(t, s.Maintain())
	check(t, s.Close())
	for _, name := range []string{"0000000001.data.damaged", "0000000001.data.2.damaged"} {
		d.SetContent(folder+"/"+name, []byte("damaged"))
	}
	if count := len(files(t, d, ".data")); count < 2 {
		t.Fatalf("there are %d data files, want several", count)
	}
	return d
}

func TestRemove(t *testing.T) {
	d := removable(t, 1)
	id := idOf(t, d, folder)
	count := 0
	check(t, removeAll(d, folder, id, always, func() error {
		count++
		expectNames(t, d, folder, shelf.LockName) // It says that the folder is still the one of the collection.
		if _, err := d.Lock(folder + "/" + shelf.LockName); !errors.Is(err, disk.ErrInUse) {
			t.Errorf("the folder is not locked: %v", err)
		}
		return nil
	}))
	if count != 1 {
		t.Errorf("removed was called %d times", count)
	}
	expectNames(t, d, "db")
	// The place can be used again.
	s := open(t, d, plain())
	expect(t, s, map[string]string{})
}

func TestRemoveLeavesOtherFiles(t *testing.T) {
	others := []string{
		".DS_Store", "1.data", "0000000001.data.bak", "0000000001.damaged", "0000000001.journal.damaged", "apple", "notes.txt", "x.data", "x.data.damaged",
	}
	d := removable(t, 1)
	id := idOf(t, d, folder)
	for _, name := range others {
		d.SetContent(folder+"/"+name, []byte("other"))
	}
	check(t, d.CreateFolder(folder+"/0000000009.data")) // Somebody else made this.
	check(t, removeAll(d, folder, id, always, always))
	expectNames(t, d, folder, slices.Sorted(slices.Values(append(others, "0000000009.data")))...)
}

func TestRemoveFindsNothing(t *testing.T) {
	d, id := newDisk(t), record.NewCollectionID()
	check(t, d.CreateFolder(folder))
	for _, others := range [][]string{nil, {"apple", "notes.txt"}} {
		for _, name := range others {
			d.SetContent(folder+"/"+name, []byte("other"))
		}
		err := removeAll(d, folder, id, always, func() error { t.Error("removed was called"); return nil })
		if !errors.Is(err, shelf.ErrNoFiles) {
			t.Errorf("Remove returned %v, want ErrNoFiles, because a volume can be away", err)
		}
		expectNames(t, d, folder, others...)
	}
	if err := removeAll(d, "db/Nothing", id, always, always); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, shelf.ErrNoFiles) {
		t.Errorf("Remove without the folder returned %v, want fs.ErrNotExist", err)
	}
	expectNames(t, d, "db", "Orders")
}

func TestRemoveWhileInUse(t *testing.T) {
	d := removable(t, 1)
	s := open(t, d, plain())
	id, before := idOf(t, d, folder), namesIn(t, d, folder)
	if err := removeAll(d, folder, id, always, always); !errors.Is(err, disk.ErrInUse) {
		t.Errorf("Remove returned %v, want ErrInUse", err)
	}
	expectNames(t, d, folder, before...)
	check(t, s.Close())
}

// removalDisk calls a function before each file is removed.
type removalDisk struct {
	disk.Disk
	before func(path string) error
}

func (r removalDisk) Remove(path string) error {
	if err := r.before(path); err != nil {
		return err
	}
	return r.Disk.Remove(path)
}

// Check is asked again before each file, and nothing is removed after it said no.
func TestRemoveStopsWhenItMust(t *testing.T) {
	errStop := errors.New("only for this test")
	for allowed := range 100 {
		d := removable(t, 1)
		id := idOf(t, d, folder)
		total := len(namesIn(t, d, folder))
		count, isRemoved := 0, false
		err := removeAll(d, folder, id, func() error {
			if count++; count > allowed {
				return errStop
			}
			return nil
		}, func() error { isRemoved = true; return nil })
		if err == nil {
			if allowed < total-1 {
				t.Errorf("check was called only %d times for %d files", allowed, total)
			}
			return
		}
		if !errors.Is(err, errStop) || isRemoved {
			t.Fatalf("after %d calls of check, Remove returned %v, and removed was called: %t", allowed, err, isRemoved)
		}
		if left := len(namesIn(t, d, folder)); total-left > allowed {
			t.Errorf("after %d calls of check, %d files were removed", allowed, total-left)
		}
		check(t, removeAll(d, folder, id, always, always)) // It lets go of the lock.
	}
	t.Error("Remove never succeeded")
}

func TestRemoveFails(t *testing.T) {
	errDisk := errors.New("only for this test")
	d := removable(t, 1)
	id := idOf(t, d, folder)
	broken := removalDisk{d, func(path string) error {
		if strings.HasSuffix(path, ".journal") {
			return errDisk
		}
		return nil
	}}
	if err := removeAll(broken, folder, id, always, func() error { t.Error("removed was called"); return nil }); !errors.Is(err, errDisk) {
		t.Errorf("Remove returned %v, want the error of the disk", err)
	}
	// If nobody could note that everything is removed, the next call must find the folder again.
	if err := removeAll(d, folder, id, always, func() error { return errDisk }); !errors.Is(err, errDisk) {
		t.Errorf("Remove returned %v, want the error of removed", err)
	}
	expectNames(t, d, folder, shelf.LockName)
	check(t, removeAll(d, folder, id, always, always))
	expectNames(t, d, "db")
}

// Another collection comes to the place of the folder at any moment of the removal.
func TestRemoveInReplacedFolder(t *testing.T) {
	for at := 1; ; at++ {
		top := t.TempDir()
		path := filepath.Join(top, "Orders")
		for _, name := range []string{"Orders", "Other"} {
			s, err := shelf.Open(disk.System{}, filepath.Join(top, name), plain())
			check(t, err)
			write(t, s, "apple", name)
			check(t, s.Close())
		}
		calls, isReplaced, isFinished := 0, false, false
		replacing := removalDisk{disk.System{}, func(string) error {
			if isReplaced {
				t.Error("a file of the other collection was going to be removed")
			}
			return nil
		}}
		err := removeAll(replacing, path, idOf(t, disk.System{}, path), func() error {
			if calls++; calls == at && !isFinished {
				isReplaced = true
				check(t, errors.Join(os.Rename(path, path+" moved"), os.Rename(filepath.Join(top, "Other"), path)))
			}
			return nil
		}, func() error { isFinished = true; return nil })
		if !isReplaced {
			if at < 5 || err != nil {
				t.Errorf("check was called %d times, and Remove returned %v", at-1, err)
			}
			return
		}
		if err == nil || isFinished {
			t.Errorf("replaced in call %d of check, Remove returned %v, and removed was called: %t", at, err, isFinished)
		}
		s, err := shelf.Open(disk.System{}, path, plain())
		check(t, err)
		expect(t, s, map[string]string{"apple": "Other"})
		check(t, s.Close())
	}
}

// A collection can be a link to a folder on another volume. That belongs to the owner.
func TestRemoveLeavesLinkAndItsFolder(t *testing.T) {
	top := t.TempDir()
	target, link := filepath.Join(top, "target"), filepath.Join(top, "link")
	check(t, errors.Join(os.Mkdir(target, 0o755), os.Symlink(target, link)))
	s, err := shelf.Open(disk.System{}, link, plain())
	check(t, err)
	write(t, s, "apple", "1")
	check(t, s.Close())
	id := idOf(t, disk.System{}, link)
	check(t, removeAll(disk.System{}, link, id, always, always))
	expectNames(t, disk.System{}, target)
	expectNames(t, disk.System{}, top, "link", "target")
}

// When removed is called, no file may come back, and until then, the folder must look like the one of the collection.
func TestEveryInterruptionOfRemove(t *testing.T) {
	variants := map[string]func(d *simulated.Disk){
		"as closed": func(*simulated.Disk) {},
		// Somebody can have copied the folder without the lock.
		"without the lock file": func(d *simulated.Disk) { d.SetContent(folder+"/"+shelf.LockName, nil) },
		// Only one file says which collection this is, so it must be there until all others are gone.
		"without headers but in the first data file": func(d *simulated.Disk) {
			for _, path := range append(files(t, d, ".data")[1:], files(t, d, ".journal")...) {
				d.SetContent(path, []byte("damaged"))
			}
		},
	}
	for name, prepare := range variants {
		for _, isPowerFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, power failure %t", name, isPowerFailure), func(t *testing.T) {
				rounds := 1
				if isPowerFailure {
					rounds = 30
				}
				for seed := range uint64(rounds) {
					for operations, isDone := 0, false; !isDone; operations++ {
						d := removable(t, seed)
						prepare(d)
						id, isRemoved := idOf(t, d, folder), false
						for attempt := 0; !isRemoved; attempt++ {
							d.StopAfter(operations + 3*attempt)
							err := removeAll(d, folder, id, always, func() error { isRemoved = true; return nil })
							isDone = isDone || attempt == 0 && isRemoved && err == nil && !isStopped(d)
							if isPowerFailure {
								d.FailPower()
							} else {
								d.Restart()
							}
							left := slices.DeleteFunc(namesIn(t, d, folder), func(name string) bool { return name == shelf.LockName })
							if isRemoved && len(left) > 0 {
								t.Fatalf("stopped after %d operations, %q came back", operations, left)
							}
							if !isRemoved && len(namesIn(t, d, folder)) == 0 {
								t.Fatalf("stopped after %d operations, the folder is empty although nobody knows that it was finished", operations)
							}
							if err != nil && !errors.Is(err, simulated.ErrStopped) {
								t.Fatalf("Remove returned %v", err)
							}
						}
					}
				}
			})
		}
	}
}

// contentsIn returns the content of each file in the folder.
func contentsIn(t testing.TB, d *simulated.Disk) map[string]string {
	t.Helper()
	contents := map[string]string{}
	for _, name := range namesIn(t, d, folder) {
		contents[name] = string(d.Content(folder + "/" + name))
	}
	return contents
}

// ofNewerVersion returns the content of a file with another version of the format in its header.
func ofNewerVersion(content []byte) []byte {
	newer := slices.Clone(content)
	newer[7]++
	binary.LittleEndian.PutUint32(newer[84:], crc32.Checksum(newer[:84], crc32.MakeTable(crc32.Castagnoli)))
	return newer
}

// If one file can belong to another collection, somebody put it there, and it can be the only copy of its documents.
func TestRemoveOnlyWhatBelongsToTheCollection(t *testing.T) {
	other := diskOf(t, 2)
	check(t, open(t, other, splitting()).Close())
	otherData, otherJournal := other.Content(files(t, other, ".data")[0]), other.Content(files(t, other, ".journal")[0])
	newer := ofNewerVersion(otherData)
	set := func(name string, content []byte) func(d *simulated.Disk) {
		return func(d *simulated.Disk) { d.SetContent(folder+"/"+name, content) }
	}
	for name, change := range map[string]func(d *simulated.Disk){
		"a data file":         set("0000000099.data", otherData),
		"the first data file": set("0000000000.data", otherData),
		"a journal":           set("0000000099.journal", otherJournal),
		"a file set aside":    set("0000000099.data.damaged", otherData),
		"a newer version":     set("0000000099.data", newer),
		"a newer set aside":   set("0000000099.data.damaged", newer),
		"no header": func(d *simulated.Disk) {
			for _, path := range append(files(t, d, ".data"), files(t, d, ".journal")...) {
				d.SetContent(path, []byte("damaged"))
			}
		},
		"no header but in a file set aside of another collection": func(d *simulated.Disk) {
			for _, path := range append(files(t, d, ".data"), files(t, d, ".journal")...) {
				d.SetContent(path, []byte("damaged"))
			}
			set("0000000099.data.damaged", otherData)(d)
		},
	} {
		for _, hasLock := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, lock file %t", name, hasLock), func(t *testing.T) {
				d := removable(t, 1)
				id := idOf(t, d, folder)
				change(d)
				if !hasLock {
					d.SetContent(folder+"/"+shelf.LockName, nil)
				}
				before := contentsIn(t, d)
				err := removeAll(d, folder, id, always, func() error { t.Error("removed was called"); return nil })
				if !errors.Is(err, shelf.ErrUncertain) {
					t.Errorf("Remove returned %v, want ErrUncertain", err)
				}
				if after := contentsIn(t, d); !maps.Equal(after, before) {
					t.Errorf("the folder has %q, and had %q", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
				}
			})
		}
	}
	d := removable(t, 1)
	before := contentsIn(t, d)
	if err := removeAll(d, folder, record.CollectionID{}, always, always); !errors.Is(err, shelf.ErrUncertain) {
		t.Errorf("without knowing the collection, Remove returned %v, want ErrUncertain", err)
	}
	if after := contentsIn(t, d); !maps.Equal(after, before) {
		t.Error("without knowing the collection, Remove changed something")
	}
}

// unreadableDisk cannot open one file.
type unreadableDisk struct {
	disk.Disk
	path string
	err  error
}

func (u unreadableDisk) Open(path string) (disk.File, error) {
	if path == u.path {
		return nil, u.err
	}
	return u.Disk.Open(path)
}

// That a file cannot be read now does not mean that it is damaged. It can belong to another collection.
func TestRemoveWithUnreadableFile(t *testing.T) {
	for _, name := range []string{"0000000099.data", "0000000099.data.damaged"} {
		for _, problem := range []error{syscall.EMFILE, syscall.EACCES} {
			d := removable(t, 1)
			id := idOf(t, d, folder)
			path := folder + "/" + name
			d.SetContent(path, d.Content(files(t, d, ".data")[0]))
			before := contentsIn(t, d)
			if err := removeAll(unreadableDisk{d, path, problem}, folder, id, always, always); !errors.Is(err, problem) {
				t.Errorf("%s: Remove returned %v, want %v", name, err, problem)
			}
			if after := contentsIn(t, d); !maps.Equal(after, before) {
				t.Errorf("%s, %v: the folder has %q, and had %q", name, problem, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
			}
			check(t, removeAll(d, folder, id, always, always))
		}
	}
}

// Damage must not keep the files for ever.
func TestRemoveFilesWithoutHeader(t *testing.T) {
	kinds := map[string]func(d *simulated.Disk) string{
		"a data file":          func(d *simulated.Disk) string { return files(t, d, ".data")[0] },
		"the journal":          func(d *simulated.Disk) string { return files(t, d, ".journal")[0] },
		"another data file":    func(*simulated.Disk) string { return folder + "/0000000099.data" },
		"a file set aside":     func(*simulated.Disk) string { return folder + "/0000000099.data.damaged" },
		"another set aside":    func(*simulated.Disk) string { return folder + "/0000000099.data.3.damaged" },
		"another old journal":  func(*simulated.Disk) string { return folder + "/0000000000.journal" },
		"another last journal": func(*simulated.Disk) string { return folder + "/0000000099.journal" },
	}
	for name, chosen := range kinds {
		t.Run(name, func(t *testing.T) {
			d := removable(t, 1)
			id := idOf(t, d, folder)
			d.SetContent(chosen(d), []byte("damaged"))
			check(t, removeAll(d, folder, id, always, always))
			expectNames(t, d, "db")
		})
	}
	// One of the two headers of a journal is enough.
	d := removable(t, 1)
	id := idOf(t, d, folder)
	for _, path := range files(t, d, ".data") {
		d.SetContent(path, []byte("damaged"))
	}
	last := files(t, d, ".journal")[0]
	content := slices.Clone(d.Content(last))
	clear(content[:record.HeaderSize])
	d.SetContent(last, content)
	if got := idOf(t, d, folder); got != id {
		t.Errorf("the ID of the collection is %x, want %x", got, id)
	}
	check(t, removeAll(d, folder, id, always, always))
	expectNames(t, d, "db")
}

// lockedDisk calls a function before a folder is locked.
type lockedDisk struct {
	disk.Disk
	before func()
}

func (l lockedDisk) Lock(path string) (disk.Lock, error) {
	l.before()
	return l.Disk.Lock(path)
}

// What was in the folder before it was locked proves nothing.
func TestRemoveLooksBehindTheLock(t *testing.T) {
	other := diskOf(t, 2)
	check(t, open(t, other, plain()).Close())
	first := files(t, other, ".data")[0]
	d := removable(t, 1)
	id := idOf(t, d, folder)
	late := lockedDisk{d, func() { d.SetContent(first, other.Content(first)) }}
	if err := removeAll(late, folder, id, always, always); !errors.Is(err, shelf.ErrUncertain) {
		t.Errorf("Remove returned %v, want ErrUncertain", err)
	}
	if len(files(t, d, ".journal")) == 0 {
		t.Error("files were removed")
	}
}

// The caller can find out with the lock whether somebody else uses the same folder.
func TestRemoveChecksWithTheLock(t *testing.T) {
	d := removable(t, 1)
	errShared := errors.New("only for this test")
	before := contentsIn(t, d)
	err := shelf.Remove(d, folder, shelf.Removal{ID: idOf(t, d, folder), Check: always, Removed: always, CheckLocked: func(held disk.Lock) error {
		if inPlace, err := d.InPlace(folder+"/"+shelf.LockName, held); err != nil || !inPlace {
			t.Errorf("the lock is not that of the folder: %t, %v", inPlace, err)
		}
		return errShared
	}})
	if !errors.Is(err, errShared) {
		t.Errorf("Remove returned %v, want the error of CheckLocked", err)
	}
	if after := contentsIn(t, d); !maps.Equal(after, before) {
		t.Error("something changed")
	}
}

func TestIDOf(t *testing.T) {
	d := removable(t, 1)
	for name, change := range map[string]func(){
		"two collections": func() {
			other := diskOf(t, 2)
			check(t, open(t, other, plain()).Close())
			d.SetContent(folder+"/0000000099.data", other.Content(files(t, other, ".data")[0]))
		},
		"no header": func() {
			for _, path := range append(files(t, d, ".data"), files(t, d, ".journal")...) {
				d.SetContent(path, []byte("damaged"))
			}
		},
	} {
		before := d.Operations()
		if id := idOf(t, d, folder); id == (record.CollectionID{}) || d.Operations() != before {
			t.Errorf("before %s, the ID is %x, and something changed: %t", name, id, d.Operations() != before)
		}
		undone := map[string][]byte{}
		for _, one := range namesIn(t, d, folder) {
			undone[one] = slices.Clone(d.Content(folder + "/" + one))
		}
		change()
		if id, err := shelf.IDOf(d, folder); err == nil || id != (record.CollectionID{}) {
			t.Errorf("%s: IDOf returned %x, %v", name, id, err)
		}
		d.SetContent(folder+"/0000000099.data", nil)
		for one, content := range undone {
			d.SetContent(folder+"/"+one, content)
		}
	}
}

func TestCheckKey(t *testing.T) {
	otherKeys, err := encryption.NewKeys(strings.Repeat("o", 26), "")
	check(t, err)
	d := diskOf(t, 1)
	settings := plain()
	settings.Keys = newKeys(t)
	s := open(t, d, settings)
	write(t, s, "apple", "1")
	check(t, s.Close())
	id := idOf(t, d, folder)
	if err := shelf.CheckKey(d, folder, record.NewCollectionID(), otherKeys); err == nil || errors.Is(err, record.ErrWrongKey) {
		t.Errorf("with files of another collection, CheckKey returned %v", err)
	}
	before := d.Operations()
	for name, test := range map[string]struct {
		keys record.Keys
		want error
	}{"the same key": {newKeys(t), nil}, "another key": {otherKeys, record.ErrWrongKey}, "no key": {encryption.Plain{}, record.ErrWrongKey}} {
		if err := shelf.CheckKey(d, folder, id, test.keys); !errors.Is(err, test.want) {
			t.Errorf("with %s, CheckKey returned %v, want %v", name, err, test.want)
		}
	}
	if d.Operations() != before {
		t.Error("CheckKey changed something")
	}
	// A header that cannot be read proves nothing.
	for _, path := range append(files(t, d, ".data"), files(t, d, ".journal")...) {
		if err := shelf.CheckKey(d, folder, id, otherKeys); !errors.Is(err, record.ErrWrongKey) {
			t.Errorf("before %s is damaged, CheckKey returned %v, want ErrWrongKey", path, err)
		}
		d.SetContent(path, []byte("damaged"))
	}
	if err := shelf.CheckKey(d, folder, id, otherKeys); err == nil || errors.Is(err, record.ErrWrongKey) {
		t.Errorf("without a header, CheckKey returned %v", err)
	}
}

func isStopped(d *simulated.Disk) bool {
	_, err := d.Entries("db")
	return errors.Is(err, simulated.ErrStopped)
}
