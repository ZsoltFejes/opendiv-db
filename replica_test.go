package opendivdb_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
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
	t.Cleanup(func() { closeNow(t, replica) })
	return replica
}

// openReplicaAgain closes a replica and opens its folder, so that everything comes from the drive.
func openReplicaAgain(t testing.TB, replica *opendivdb.Replica, config opendivdb.Config) *opendivdb.Replica {
	t.Helper()
	closeNow(t, replica)
	return openReplica(t, config)
}

// promote closes a replica and makes a database of it.
func promote(t testing.TB, replica *opendivdb.Replica, folder string) {
	t.Helper()
	closeNow(t, replica)
	if _, err := opendivdb.Promote(folder); err != nil {
		t.Fatalf("Promote: %v", err)
	}
}

// copyFruits copies the folder of the collection Fruits from one database to another one. Both must be closed.
func copyFruits(t testing.TB, from, to string) {
	t.Helper()
	if err := os.CopyFS(filepath.Join(to, "Fruits"), os.DirFS(filepath.Join(from, "Fruits"))); err != nil {
		t.Fatal(err)
	}
}

// addFruits copies the collection Fruits to a database that does not have it, and adds it to the list there. Both must be closed.
func addFruits(t testing.TB, from, to string) {
	t.Helper()
	copyFruits(t, from, to)
	testdamage.List(t, disk.System{}, to, "Fruits", testdamage.InUse)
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
	replica := openReplica(t, config)
	for range 2 {
		before := contents(t, config.Path)
		if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrReplica) {
			t.Errorf("Open returned %v, want ErrReplica", err)
		}
		expectUnchanged(t, config.Path, before)
		closeNow(t, replica)
	}
	openReplica(t, config)
}

func TestOpenReplicaRefusesOtherFolders(t *testing.T) {
	database := t.TempDir()
	create(t, opendivdb.Config{Path: database})
	mainCopy := t.TempDir()
	promote(t, openReplica(t, opendivdb.Config{Path: mainCopy}), mainCopy)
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
	create(t, encrypted)
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	closeNow(t, openReplica(t, config))
	addFruits(t, encrypted.Path, config.Path)
	replica := openReplica(t, config)
	read(t, replica.Database().Collection("Fruits"), "apple")
	closeNow(t, replica)
	if _, err := opendivdb.OpenReplica(opendivdb.Config{Path: config.Path, EncryptionKey: otherKey}); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("OpenReplica returned %v, want ErrWrongKey", err)
	}
	openReplica(t, config)
}

func TestReplicaIsReadOnly(t *testing.T) {
	folder := t.TempDir()
	closeNow(t, openReplica(t, opendivdb.Config{Path: folder}))
	database := t.TempDir()
	create(t, opendivdb.Config{Path: database})
	addFruits(t, database, folder)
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
		for range 2 {
			if source, position := replica.Position(); source != step.source || position != step.position {
				t.Errorf("replica follows %q from %v, want %q from %v", source, position, step.source, step.position)
			}
			replica = openReplicaAgain(t, replica, config)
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
	promote(t, replica, config.Path)
	create(t, config)
	if _, err := opendivdb.OpenReplica(config); !errors.Is(err, opendivdb.ErrNotReplica) {
		t.Errorf("OpenReplica after Promote returned %v, want ErrNotReplica", err)
	}
	if err := replica.Check(); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("Check of the old replica returned %v, want ErrClosed", err)
	}
	if err := replica.Follow("one", opendivdb.Position{Run: "first", Count: 1}); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("Follow of the old replica returned %v, want ErrClosed", err)
	}
	ordinary := t.TempDir()
	for name, folder := range map[string]string{"a main copy": config.Path, "an ordinary folder": ordinary, "nothing": filepath.Join(ordinary, "nothing")} {
		if _, err := opendivdb.Promote(folder); !errors.Is(err, opendivdb.ErrNotReplica) {
			t.Errorf("Promote of %s returned %v, want ErrNotReplica", name, err)
		}
	}
}

// While the replica is open, somebody else can be changing the identity file.
func TestPromoteLocksFirst(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	if err := replica.Follow("main copy", opendivdb.Position{Run: "first", Count: 1}); err != nil {
		t.Fatal(err)
	}
	before := contents(t, config.Path)
	if _, err := opendivdb.Promote(config.Path); !errors.Is(err, opendivdb.ErrInUse) {
		t.Errorf("Promote of an open replica returned %v, want ErrInUse", err)
	}
	expectUnchanged(t, config.Path, before)
	if err := replica.Check(); err != nil {
		t.Errorf("Check: %v", err)
	}
}

func TestDamagedIdentityFile(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	create(t, config)
	writeFile(t, "damaged", config.Path, identityFile)
	database := open(t, config)
	read(t, database.Collection("Fruits"), "apple")
	closeNow(t, database)
	if _, err := opendivdb.OpenReplica(config); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("OpenReplica returned %v, want ErrIdentity", err)
	}
	if _, err := opendivdb.Promote(config.Path); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Promote returned %v, want ErrIdentity", err)
	}
}

// A program must not write to a backup only because it cannot read any more that it is one.
func TestIdentityFileOfNewerVersion(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	store(t, replica, newDocument("Fruits", "apple", "1"))
	closeNow(t, replica)
	path := filepath.Join(config.Path, identityFile)
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(struct{ Version int }{1000}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body.Bytes())
	const checksumStart = 2 * 4096
	newer := slices.Concat(content[:checksumStart], []byte(hex.EncodeToString(sum[:])), body.Bytes())
	if err := os.WriteFile(path, newer, 0o644); err != nil {
		t.Fatal(err)
	}
	before := contents(t, config.Path)
	_, openErr := opendivdb.Open(config)
	_, replicaErr := opendivdb.OpenReplica(config)
	_, promoteErr := opendivdb.Promote(config.Path)
	_, rebuildErr := opendivdb.RebuildList(config)
	for name, err := range map[string]error{"Open": openErr, "OpenReplica": replicaErr, "Promote": promoteErr, "RebuildList": rebuildErr} {
		if !errors.Is(err, opendivdb.ErrIdentity) {
			t.Errorf("%s returned %v, want ErrIdentity", name, err)
		}
	}
	expectUnchanged(t, config.Path, before)
}

func TestOpenCreatesNoIdentityFile(t *testing.T) {
	folder := t.TempDir()
	create(t, opendivdb.Config{Path: folder})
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
	for _, name := range []string{identityFile, ".OpenDivDB-Identity", identityFile + ".new", ".opendivdb-database"} {
		if _, err := database.Collection(name).Write("apple", 1); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Write to collection %q returned %v, want ErrInvalidName", name, err)
		}
	}
	write(t, database.Collection(".opendivdb"), "apple", 1)
}

// A replica can be copied before both copies are promoted. They are different databases from then on.
func TestPromotedCopiesHaveDifferentIDs(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	closeNow(t, openReplica(t, opendivdb.Config{Path: first}))
	if err := os.CopyFS(second, os.DirFS(first)); err != nil {
		t.Fatal(err)
	}
	var sources []string
	for _, folder := range []string{first, second} {
		if _, err := opendivdb.Promote(folder); err != nil {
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
	if _, err := opendivdb.OpenReplica(config); !errors.Is(err, opendivdb.ErrInUse) {
		t.Errorf("OpenReplica returned %v, want ErrInUse", err)
	}
	expectNoCollection(t, config.Path)
	write(t, database.Collection("Fruits"), "apple", 1)
	openSource(t, database)
}

func TestPromoteForgetsTheOldMainCopy(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	position := opendivdb.Position{Run: "of the old main copy", Count: 1}
	replica := openReplica(t, config)
	if err := replica.Follow("old main copy", position); err != nil {
		t.Fatal(err)
	}
	promote(t, replica, config.Path)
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
	replica := openReplica(t, opendivdb.Config{Path: folder})
	expectKept := func(want ...string) {
		t.Helper()
		replica = openReplicaAgain(t, replica, opendivdb.Config{Path: folder})
		if got := replica.Kept(); !slices.Equal(got, want) {
			t.Errorf("Kept returned %q, want %q", got, want)
		}
	}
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
		for _, file := range []string{".opendivdb-identity", "Fruits/*.journal", "Fruits/*.data"} {
			if found, err := filepath.Glob(filepath.Join(start, name, filepath.FromSlash(file))); err != nil || len(found) != 1 {
				t.Errorf("the first folder has %v for %s, %v", found, file, err)
			}
		}
	}
}
