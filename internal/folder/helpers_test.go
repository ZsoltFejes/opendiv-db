package folder_test

import (
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newDisk(seed uint64) *simulated.Disk { return simulated.New(rand.New(rand.NewPCG(seed, 1))) }

func plain(string) shelf.Settings { return shelf.Settings{Keys: encryption.Plain{}} }

func flushing(string) shelf.Settings {
	return shelf.Settings{Keys: encryption.Plain{}, FlushWrites: true}
}

func withKeys(keys record.Keys) func(string) shelf.Settings {
	return func(string) shelf.Settings { return shelf.Settings{Keys: keys} }
}

func newKeys(t testing.TB, letter string) record.Keys {
	t.Helper()
	keys, err := encryption.NewKeys(strings.Repeat(letter, 26), "")
	check(t, err)
	return keys
}

func lock(t testing.TB, d disk.Disk, path string) *folder.Folder {
	t.Helper()
	locked, err := folder.Lock(d, path)
	check(t, err)
	t.Cleanup(func() { _ = locked.Close() })
	return locked
}

func open(t testing.TB, d disk.Disk, path string, settings func(string) shelf.Settings) *folder.Folder {
	t.Helper()
	opened := lock(t, d, path)
	check(t, opened.OpenCollections(settings))
	return opened
}

// create creates a collection with one document, whose data is the name of the collection.
func create(t testing.TB, f *folder.Folder, name string) *shelf.Shelf {
	t.Helper()
	created, err := f.CreateCollection(name)
	if err != nil {
		t.Fatalf("CreateCollection(%+q): %v", name, err)
	}
	if created == nil {
		t.Fatalf("CreateCollection(%+q) returned no collection", name)
	}
	_, err = created.Write("apple", []byte(name))
	check(t, err)
	return created
}

// expectCollection expects what create made.
func expectCollection(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	found, err := f.Collection(name)
	if err != nil || found == nil {
		t.Fatalf("Collection(%+q) returned %v, %v", name, found, err)
	}
	if document, err := found.Read("apple"); err != nil || string(document.Data) != name {
		t.Fatalf("the document in %+q is %q, %v", name, document.Data, err)
	}
}

// expectError expects that a collection cannot be used, neither to read nor to write, and that both errors are all of these.
func expectError(t testing.TB, f *folder.Folder, name string, wanted ...error) {
	t.Helper()
	_, readErr := f.Collection(name)
	_, writeErr := f.CreateCollection(name)
	for _, one := range wanted {
		if !errors.Is(readErr, one) || !errors.Is(writeErr, one) {
			t.Errorf("Collection(%+q) returned %v, and CreateCollection %v, want %v", name, readErr, writeErr, one)
		}
	}
}

func expectMissing(t testing.TB, f *folder.Folder, name string) {
	t.Helper()
	if _, err := f.Collection(name); !errors.Is(err, shelf.ErrNotFound) || errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Collection(%+q) returned %v, want ErrNotFound", name, err)
	}
}

// expectStates expects these collections in this order. A name that begins with ! stands for a collection with ErrUnavailable.
func expectStates(t testing.TB, f *folder.Folder, wanted ...string) {
	t.Helper()
	var found []string
	for _, state := range f.States() {
		switch {
		case state.Err == nil:
			found = append(found, state.Name)
		case errors.Is(state.Err, shelf.ErrUnavailable):
			found = append(found, "!"+state.Name)
		default:
			t.Errorf("the state of %+q is %v", state.Name, state.Err)
		}
	}
	if !slices.Equal(found, wanted) {
		t.Errorf("States returned %+q, want %+q", found, wanted)
	}
}

// writeFile writes a file and creates its folders.
func writeFile(t testing.TB, content string, path ...string) {
	t.Helper()
	joined := filepath.Join(path...)
	check(t, os.MkdirAll(filepath.Dir(joined), 0o755))
	check(t, os.WriteFile(joined, []byte(content), 0o644))
}

// everythingIn returns the content of all files in a folder by their path, and the folders too.
func everythingIn(t testing.TB, path string) map[string]string {
	t.Helper()
	found := map[string]string{}
	check(t, filepath.WalkDir(path, func(one string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			found[one] = "no file"
			return err
		}
		content, err := os.ReadFile(one)
		found[one] = string(content)
		return err
	}))
	return found
}

func expectUnchanged(t testing.TB, path string, before map[string]string) {
	t.Helper()
	if after := everythingIn(t, path); !maps.Equal(after, before) {
		t.Errorf("%s has %+q, and had %+q", path, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
	}
}

// newDatabase leaves a closed database without collections. In a folder without a list, a folder that cannot be read keeps it from being opened.
func newDatabase(t testing.TB, path string) {
	t.Helper()
	check(t, open(t, disk.System{}, path, plain).Close())
}

// removeList removes the list of the collections from a database that nobody uses.
func removeList(t testing.TB, path string) {
	t.Helper()
	for _, name := range register.FileNames {
		check(t, os.Remove(filepath.Join(path, name)))
	}
}

// rebuildList does what the owner of a database does when its list is lost.
func rebuildList(t testing.TB, path string) {
	t.Helper()
	f := lock(t, disk.System{}, path)
	_, _, err := f.RebuildList(plain)
	check(t, errors.Join(err, f.Close()))
}

// testFolders returns an empty folder on each disk that can be tested. OPENDIVDB_TEST_DISK can name a folder on a disk that treats the
// letter case of names in another way than the one for temporary files.
func testFolders(t testing.TB) map[string]string {
	t.Helper()
	folders := map[string]string{"temporary folder": t.TempDir()}
	if testDisk := os.Getenv("OPENDIVDB_TEST_DISK"); testDisk != "" {
		path, err := os.MkdirTemp(testDisk, "opendivdb")
		check(t, err)
		t.Cleanup(func() { check(t, os.RemoveAll(path)) })
		folders["test disk"] = path
	}
	return folders
}

// hookedDisk calls before in front of each operation with a path. If that returns an error, it is the result.
type hookedDisk struct {
	disk.Disk
	before func(operation, path string) error
}

func (h hookedDisk) Create(path string) (disk.File, error) {
	if err := h.before("create", path); err != nil {
		return nil, err
	}
	return h.Disk.Create(path)
}

func (h hookedDisk) Open(path string) (disk.File, error) {
	if err := h.before("open", path); err != nil {
		return nil, err
	}
	return h.Disk.Open(path)
}

func (h hookedDisk) Remove(path string) error {
	if err := h.before("remove", path); err != nil {
		return err
	}
	return h.Disk.Remove(path)
}

func (h hookedDisk) CreateFolder(path string) error {
	if err := h.before("create folder", path); err != nil {
		return err
	}
	return h.Disk.CreateFolder(path)
}

func (h hookedDisk) Entries(path string) ([]disk.Entry, error) {
	if err := h.before("list", path); err != nil {
		return nil, err
	}
	return h.Disk.Entries(path)
}

func (h hookedDisk) FlushFolder(path string) error {
	if err := h.before("flush folder", path); err != nil {
		return err
	}
	return h.Disk.FlushFolder(path)
}

func (h hookedDisk) InPlace(path string, lock disk.Lock) (bool, error) {
	if err := h.before("in place", path); err != nil {
		return false, err
	}
	return h.Disk.InPlace(path, lock)
}

func (h hookedDisk) Lock(path string) (disk.Lock, error) {
	if err := h.before("lock", path); err != nil {
		return nil, err
	}
	return h.Disk.Lock(path)
}
