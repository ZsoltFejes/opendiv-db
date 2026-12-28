package opendivdb_test

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

const identityFile = ".opendivdb-identity"

func openReplica(t testing.TB, config opendivdb.Config) *opendivdb.Replica {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	replica, err := opendivdb.OpenReplica(config)
	if err != nil {
		t.Fatalf("OpenReplica: %v", err)
	}
	return replica
}

// contents returns the content and time of every file and folder in folder.
func contents(t testing.TB, folder string) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := filepath.WalkDir(folder, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		content := ""
		if info.Mode().IsRegular() {
			read, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			content = string(read)
		}
		found[path] = info.ModTime().String() + content
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func expectUnchanged(t testing.TB, folder string, before map[string]string) {
	t.Helper()
	if after := contents(t, folder); !maps.Equal(before, after) {
		t.Errorf("the folder was changed, it had %d entries and has %d", len(before), len(after))
	}
}

func TestOpenRefusesBackup(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	openReplica(t, config)
	before := contents(t, config.Path)
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("Open returned %v, want ErrReplica", err)
	}
	expectUnchanged(t, config.Path, before)
	openReplica(t, config)
}

func TestOpenReplicaRefusesOtherFolders(t *testing.T) {
	database := t.TempDir()
	write(t, open(t, opendivdb.Config{Path: database}).Collection("Fruits"), "apple", 1)
	mainCopy := t.TempDir()
	openReplica(t, opendivdb.Config{Path: mainCopy})
	if err := opendivdb.Promote(mainCopy); err != nil {
		t.Fatal(err)
	}
	emptyCollection := t.TempDir()
	if err := os.Mkdir(filepath.Join(emptyCollection, ".Fruits"), 0o755); err != nil {
		t.Fatal(err)
	}
	otherFile := t.TempDir()
	writeFile(t, "a letter", otherFile, "letter.txt")
	for name, folder := range map[string]string{
		"a database": database, "a main copy": mainCopy, "an empty collection": emptyCollection, "another file": otherFile,
	} {
		before := contents(t, folder)
		if _, err := opendivdb.OpenReplica(opendivdb.Config{Path: folder}); !errors.Is(err, opendivdb.ErrNotReplica) {
			t.Errorf("OpenReplica with %s returned %v, want ErrNotReplica", name, err)
		}
		expectUnchanged(t, folder, before)
	}
}

func TestOpenReplicaAcceptsUnusedFolders(t *testing.T) {
	withHiddenFile := t.TempDir()
	writeFile(t, "of the operating system", withHiddenFile, ".DS_Store")
	missing := filepath.Join(t.TempDir(), "new", "folder")
	for _, folder := range []string{t.TempDir(), withHiddenFile, missing} {
		openReplica(t, opendivdb.Config{Path: folder})
		if _, err := opendivdb.Open(opendivdb.Config{Path: folder}); !errors.Is(err, opendivdb.ErrReplica) {
			t.Errorf("after OpenReplica, Open returned %v, want ErrReplica", err)
		}
	}
}

func TestOpenReplicaChecksConfig(t *testing.T) {
	if _, err := opendivdb.OpenReplica(opendivdb.Config{}); err == nil {
		t.Error("OpenReplica accepted a config without a path")
	}
	encrypted := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	write(t, open(t, encrypted).Collection("Fruits"), "apple", 1)
	folder := t.TempDir()
	openReplica(t, opendivdb.Config{Path: folder, EncryptionKey: testKey})
	if err := os.CopyFS(folder, os.DirFS(encrypted.Path)); err != nil {
		t.Fatal(err)
	}
	openReplica(t, opendivdb.Config{Path: folder, EncryptionKey: testKey})
	if _, err := opendivdb.OpenReplica(opendivdb.Config{Path: folder, EncryptionKey: "another key"}); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("OpenReplica returned %v, want ErrWrongKey", err)
	}
}

func TestReplicaIsReadOnly(t *testing.T) {
	folder := t.TempDir()
	openReplica(t, opendivdb.Config{Path: folder})
	database := t.TempDir()
	write(t, open(t, opendivdb.Config{Path: database}).Collection("Fruits"), "apple", 1)
	if err := os.CopyFS(folder, os.DirFS(database)); err != nil {
		t.Fatal(err)
	}
	fruits := openReplica(t, opendivdb.Config{Path: folder}).Database().Collection("Fruits")
	before := contents(t, folder)
	if _, err := fruits.Write("apple", 2); !errors.Is(err, opendivdb.ErrReadOnly) {
		t.Errorf("Write returned %v, want ErrReadOnly", err)
	}
	if _, err := fruits.Add(2); !errors.Is(err, opendivdb.ErrReadOnly) {
		t.Errorf("Add returned %v, want ErrReadOnly", err)
	}
	if err := fruits.Delete("apple"); !errors.Is(err, opendivdb.ErrReadOnly) {
		t.Errorf("Delete returned %v, want ErrReadOnly", err)
	}
	expectUnchanged(t, folder, before)
	if document := read(t, fruits, "apple"); string(document.Data) != "1" {
		t.Errorf("the document has %s, want 1", document.Data)
	}
	expectResult(t, subscribe(t, fruits), "apple")
}

func TestPositionSurvivesReopen(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	if source, position := replica.Position(); source != "" || position != (opendivdb.Position{}) {
		t.Errorf("a new replica follows %q from %v", source, position)
	}
	for _, step := range []struct {
		source   string
		position opendivdb.Position
	}{
		{"one", opendivdb.Position{Run: "first", Count: 5}},
		{"one", opendivdb.Position{Run: "first", Count: 5}},
		{"one", opendivdb.Position{Run: "first", Count: 6}},
		{"one", opendivdb.Position{Run: "second", Count: 1}},
		{"two", opendivdb.Position{Run: "second", Count: 1}},
	} {
		if err := replica.Follow(step.source, step.position); err != nil {
			t.Fatalf("Follow(%q, %v): %v", step.source, step.position, err)
		}
		for _, current := range []*opendivdb.Replica{replica, openReplica(t, config)} {
			if source, position := current.Position(); source != step.source || position != step.position {
				t.Errorf("replica follows %q from %v, want %q from %v", source, position, step.source, step.position)
			}
		}
	}
	if err := replica.Follow("two", opendivdb.Position{Run: "second"}); err == nil {
		t.Error("Follow accepted an earlier position")
	}
}

func TestPromote(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	if err := replica.Check(); err != nil {
		t.Errorf("Check: %v", err)
	}
	if err := opendivdb.Promote(config.Path); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	write(t, open(t, config).Collection("Fruits"), "apple", 1)
	if _, err := opendivdb.OpenReplica(config); !errors.Is(err, opendivdb.ErrNotReplica) {
		t.Errorf("OpenReplica after Promote returned %v, want ErrNotReplica", err)
	}
	if err := replica.Check(); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Check of the replica that was open returned %v, want ErrIdentity", err)
	}
	if err := replica.Follow("one", opendivdb.Position{Run: "first", Count: 1}); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Follow of the replica that was open returned %v, want ErrIdentity", err)
	}
	ordinary := t.TempDir()
	for name, folder := range map[string]string{"a main copy": config.Path, "an ordinary folder": ordinary, "nothing": filepath.Join(ordinary, "nothing")} {
		if err := opendivdb.Promote(folder); !errors.Is(err, opendivdb.ErrNotReplica) {
			t.Errorf("Promote of %s returned %v, want ErrNotReplica", name, err)
		}
	}
}

func TestDamagedIdentityFile(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	write(t, open(t, config).Collection("Fruits"), "apple", 1)
	writeFile(t, "damaged", config.Path, identityFile)
	read(t, open(t, config).Collection("Fruits"), "apple")
	if _, err := opendivdb.OpenReplica(config); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("OpenReplica returned %v, want ErrIdentity", err)
	}
	if err := opendivdb.Promote(config.Path); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Promote returned %v, want ErrIdentity", err)
	}
}

func TestOpenCreatesNoIdentityFile(t *testing.T) {
	folder := t.TempDir()
	write(t, open(t, opendivdb.Config{Path: folder}).Collection("Fruits"), "apple", 1)
	if _, err := os.Stat(filepath.Join(folder, identityFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a database without replication has an identity file: %v", err)
	}
}

func TestNamesOfTheLibraryAreReserved(t *testing.T) {
	folder := t.TempDir()
	replicaFolder := t.TempDir()
	openReplica(t, opendivdb.Config{Path: replicaFolder})
	if _, err := os.Stat(filepath.Join(replicaFolder, identityFile)); err != nil {
		t.Errorf("the identity file has another name: %v", err)
	}
	database := open(t, opendivdb.Config{Path: folder})
	for _, name := range []string{identityFile, ".OpenDivDB-Identity", identityFile + ".new"} {
		if _, err := database.Collection(name).Write("apple", 1); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Write to collection %q returned %v, want ErrInvalidName", name, err)
		}
	}
	write(t, database.Collection(".opendivdb"), "apple", 1)
}

// A replica can be copied before both copies are promoted. They are different databases from then on.
func TestPromotedCopiesHaveDifferentIDs(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	openReplica(t, opendivdb.Config{Path: first})
	if err := os.CopyFS(second, os.DirFS(first)); err != nil {
		t.Fatal(err)
	}
	var sources []string
	for _, folder := range []string{first, second} {
		if err := opendivdb.Promote(folder); err != nil {
			t.Fatalf("Promote: %v", err)
		}
		sources = append(sources, openSource(t, open(t, opendivdb.Config{Path: folder})).ID())
	}
	if sources[0] == sources[1] {
		t.Error("both copies have the same ID")
	}
}

// A backup program is started by mistake with the folder of a main program that has not written anything yet.
func TestFolderBecomesReplicaWhileOpen(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	fruits := database.Collection("Fruits")
	replica := openReplica(t, config)
	apple := newDocument("Fruits", "apple", `1`)
	store(t, replica, apple)
	if _, err := fruits.Write("pear", 1); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("Write returned %v, want ErrReplica", err)
	}
	if err := fruits.Delete("apple"); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("Delete returned %v, want ErrReplica", err)
	}
	if _, err := database.Source(); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("Source returned %v, want ErrReplica", err)
	}
	expectDocument(t, replica.Database(), apple)
	expectMissing(t, replica.Database(), "Fruits", "pear")
}

func TestPromoteForgetsTheOldMainCopy(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	position := opendivdb.Position{Run: "of the old main copy", Count: 1}
	if err := openReplica(t, config).Follow("old main copy", position); err != nil {
		t.Fatal(err)
	}
	if err := opendivdb.Promote(config.Path); err != nil {
		t.Fatal(err)
	}
	expectReached(t, openSource(t, open(t, config)), position, false)
}

func TestPositionBelongsToItsSource(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{})
	followed := make(chan struct{})
	var readers sync.WaitGroup
	var readCount atomic.Int64
	for range 8 {
		readers.Go(func() {
			for {
				select {
				case <-followed:
					return
				default:
				}
				if source, position := replica.Position(); source != position.Run {
					t.Errorf("Position returned %q with %v", source, position)
				}
				readCount.Add(1)
			}
		})
	}
	for round := range 40 {
		// Without waiting, the next change comes before the readers get their turn, and they hardly read at all.
		for enough := readCount.Load() + 100; readCount.Load() < enough; {
			runtime.Gosched()
		}
		name := strconv.Itoa(round % 2)
		if err := replica.Follow(name, opendivdb.Position{Run: name, Count: uint64(round + 1)}); err != nil {
			t.Errorf("Follow: %v", err)
		}
	}
	close(followed)
	readers.Wait()
}

func TestKeptCollections(t *testing.T) {
	folder := t.TempDir()
	expectKept := func(want ...string) {
		t.Helper()
		if got := openReplica(t, opendivdb.Config{Path: folder}).Kept(); !slices.Equal(got, want) {
			t.Errorf("Kept returned %q, want %q", got, want)
		}
	}
	replica := openReplica(t, opendivdb.Config{Path: folder})
	expectKept()
	for _, collection := range []string{"Herbs", "Fruits", "Herbs"} {
		if err := replica.Keep(collection); err != nil {
			t.Fatal(err)
		}
	}
	expectKept("Fruits", "Herbs")
	for count, run := range []string{"first", "second"} {
		if err := replica.Follow("main", opendivdb.Position{Run: run, Count: uint64(count)}); err != nil {
			t.Fatal(err)
		}
	}
	expectKept("Fruits", "Herbs")
	replica.Kept()[0] = "changed by the caller"
	for range 2 {
		if err := replica.Release("Herbs"); err != nil {
			t.Fatal(err)
		}
	}
	expectKept("Fruits")
	if source, position := replica.Position(); source != "main" || position.Run != "second" {
		t.Errorf("Position returned %q, %v", source, position)
	}
	if err := os.Remove(filepath.Join(folder, ".opendivdb-identity")); err != nil {
		t.Fatal(err)
	}
	if err := replica.Keep("Herbs"); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Keep without the identity file returned %v, want ErrIdentity", err)
	}
}

func TestDatabaseKeepsItsFolder(t *testing.T) {
	start := t.TempDir()
	t.Chdir(start)
	database := open(t, opendivdb.Config{Path: "main"})
	replica := openReplica(t, opendivdb.Config{Path: "copy"})
	t.Chdir(t.TempDir())
	source := openSource(t, database)
	if _, err := source.Advance(); err != nil {
		t.Errorf("Advance: %v", err)
	}
	write(t, database.Collection("Fruits"), "apple", 1)
	store(t, replica, newDocument("Fruits", "apple", `1`))
	for _, name := range []string{"main", "copy"} {
		for _, file := range []string{".opendivdb-identity", "Fruits/apple"} {
			if _, err := os.Stat(filepath.Join(start, name, filepath.FromSlash(file))); err != nil {
				t.Errorf("the file is not in the first folder: %v", err)
			}
		}
	}
}
