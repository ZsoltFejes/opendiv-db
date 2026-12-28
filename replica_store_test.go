package opendivdb_test

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

var storedAt = time.Date(2020, time.February, 29, 12, 30, 15, 123456789, time.UTC)

// testFolders returns an empty folder on each disk that can be tested. OPENDIVDB_TEST_DISK can name a folder on a disk that
// treats the letter case of names in another way than the one for temporary files.
func testFolders(t testing.TB) map[string]string {
	t.Helper()
	folders := map[string]string{"temporary folder": t.TempDir()}
	if disk := os.Getenv("OPENDIVDB_TEST_DISK"); disk != "" {
		folder, err := os.MkdirTemp(disk, "opendivdb")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(folder); err != nil {
				t.Error(err)
			}
		})
		folders["test disk"] = folder
	}
	return folders
}

func ignoresCase(t testing.TB, folder string) bool {
	t.Helper()
	probe := filepath.Join(folder, ".probe")
	writeFile(t, "", probe)
	defer os.Remove(probe)
	_, err := os.Stat(filepath.Join(folder, ".PROBE"))
	return err == nil
}

func newDocument(collection, id, data string) opendivdb.Document {
	return opendivdb.Document{Collection: collection, ID: id, UpdatedAt: storedAt, Data: json.RawMessage(data)}
}

func store(t testing.TB, replica *opendivdb.Replica, document opendivdb.Document) {
	t.Helper()
	if err := replica.Store(document); err != nil {
		t.Fatalf("Store(%s/%s): %v", document.Collection, document.ID, err)
	}
}

func remove(t testing.TB, replica *opendivdb.Replica, collection, id string) {
	t.Helper()
	if err := replica.Remove(collection, id); err != nil {
		t.Fatalf("Remove(%s/%s): %v", collection, id, err)
	}
}

func expectDocument(t testing.TB, database *opendivdb.Database, want opendivdb.Document) {
	t.Helper()
	got := read(t, database.Collection(want.Collection), want.ID)
	if got.ID != want.ID || got.Collection != want.Collection || !got.UpdatedAt.Equal(want.UpdatedAt) || string(got.Data) != string(want.Data) {
		t.Errorf("the database has %+v, want %+v", got, want)
	}
}

func expectMissing(t testing.TB, database *opendivdb.Database, collection, id string) {
	t.Helper()
	if document, err := database.Collection(collection).Document(id); !errors.Is(err, opendivdb.ErrNotFound) {
		t.Errorf("Document(%s/%s) returned %+v, %v, want ErrNotFound", collection, id, document, err)
	}
}

func TestStoreKeepsTimeAndData(t *testing.T) {
	for name, config := range configurations {
		config.Path = t.TempDir()
		replica := openReplica(t, config)
		apple := newDocument("Fruits", "apple", `{"Name":"Apple","Count":12345678901234567890}`)
		store(t, replica, apple)
		expectDocument(t, replica.Database(), apple)
		expectDocument(t, openReplica(t, config).Database(), apple)

		apple.Data = json.RawMessage(`2`)
		apple.UpdatedAt = storedAt.Add(-time.Hour) // The replica takes what it gets, also an earlier time.
		store(t, replica, apple)
		expectDocument(t, replica.Database(), apple)
		expectDocument(t, openReplica(t, config).Database(), apple)

		remove(t, replica, "Fruits", "apple")
		remove(t, replica, "Fruits", "apple")
		remove(t, replica, "Vegetables", "leek")
		expectMissing(t, replica.Database(), "Fruits", "apple")
		if t.Failed() {
			t.Fatalf("with the %s configuration", name)
		}
	}
}

func TestStoreSameVersionWritesNothing(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	unescaped := newDocument("Fruits", "apple", `{ "Name": "<Apple>" }`)
	store(t, replica, unescaped)
	path := filepath.Join(config.Path, "Fruits", "apple")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	store(t, replica, unescaped)
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) {
		t.Error("storing the same version wrote the file again")
	}
}

func TestReplicaChangesAreSeen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replica := openReplica(t, opendivdb.Config{})
		fruits := replica.Database().Collection("Fruits")
		subscription := subscribe(t, fruits)
		expectResult(t, subscription)
		apple := newDocument("Fruits", "apple", `1`)
		store(t, replica, apple)
		expectResult(t, subscription, "apple")
		store(t, replica, apple)
		expectNoResult(t, subscription)
		apple.Data = json.RawMessage(`2`)
		store(t, replica, apple)
		if documents := expectResult(t, subscription, "apple"); string(documents[0].Data) != "2" {
			t.Errorf("the subscription returned %s, want 2", documents[0].Data)
		}
		remove(t, replica, "Fruits", "pear")
		expectNoResult(t, subscription)
		remove(t, replica, "Fruits", "apple")
		expectResult(t, subscription)
	})
}

// The caller can use the data again after Store.
func TestStoreCopiesData(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{})
	apple := newDocument("Fruits", "apple", `1`)
	store(t, replica, apple)
	apple.Data[0] = '9'
	expectDocument(t, replica.Database(), newDocument("Fruits", "apple", `1`))
}

func TestSimilarNamesInReplica(t *testing.T) {
	for disk, folder := range testFolders(t) {
		t.Run(disk, func(t *testing.T) {
			same := ignoresCase(t, folder)
			replica := openReplica(t, opendivdb.Config{Path: folder})
			first, second := newDocument("Fruits", "Apple", `1`), newDocument("Fruits", "apple", `2`)
			store(t, replica, first)
			err := replica.Store(second)
			var occupied *opendivdb.OccupiedError
			if same {
				if !errors.As(err, &occupied) || *occupied != (opendivdb.OccupiedError{Collection: "Fruits", ID: "Apple"}) {
					t.Fatalf("Store returned %v, want the other document", err)
				}
			} else if err != nil {
				t.Fatalf("Store: %v", err)
			}
			expectDocument(t, replica.Database(), first)
			remove(t, replica, "Fruits", "apple")
			expectDocument(t, replica.Database(), first)
			remove(t, replica, "Fruits", "Apple")
			expectMissing(t, replica.Database(), "Fruits", "Apple")
			store(t, replica, second)
			expectDocument(t, replica.Database(), second)
		})
	}
}

func TestSimilarCollectionsInReplica(t *testing.T) {
	for disk, folder := range testFolders(t) {
		t.Run(disk, func(t *testing.T) {
			same := ignoresCase(t, folder)
			replica := openReplica(t, opendivdb.Config{Path: folder})
			first, second := newDocument("Fruits", "apple", `1`), newDocument("fruits", "pear", `2`)
			remove(t, replica, "fruits", "pear") // Asking for a missing collection must not count as having seen its folder.
			store(t, replica, first)
			for range 2 {
				err := replica.Store(second)
				var occupied *opendivdb.OccupiedError
				if same {
					if !errors.As(err, &occupied) || *occupied != (opendivdb.OccupiedError{Collection: "Fruits"}) {
						t.Fatalf("Store returned %v, want the other collection", err)
					}
				} else if err != nil {
					t.Fatalf("Store: %v", err)
				}
			}
			remove(t, replica, "fruits", "apple")
			expectDocument(t, replica.Database(), first)
		})
	}
}

func TestUnreadableFilesInReplica(t *testing.T) {
	for disk, folder := range testFolders(t) {
		t.Run(disk, func(t *testing.T) {
			replica := openReplica(t, opendivdb.Config{Path: folder})
			writeFile(t, "damaged", folder, "Fruits", "Apple")
			remove(t, replica, "Fruits", "apple")
			if _, err := os.Stat(filepath.Join(folder, "Fruits", "Apple")); err != nil {
				t.Errorf("Remove(apple) removed the damaged file Apple: %v", err)
			}
			remove(t, replica, "Fruits", "Apple")
			if _, err := os.Stat(filepath.Join(folder, "Fruits", "Apple")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("Remove(Apple) kept the damaged file: %v", err)
			}
			writeFile(t, "damaged", folder, "Fruits", "pear")
			pear := newDocument("Fruits", "pear", `1`)
			store(t, replica, pear)
			expectDocument(t, replica.Database(), pear)
		})
	}
}

func TestReplicaChecksItsFolder(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	apple := newDocument("Fruits", "apple", `1`)
	store(t, replica, apple)
	if err := os.Rename(filepath.Join(folder, identityFile), filepath.Join(folder, "elsewhere")); err != nil {
		t.Fatal(err)
	}
	before := contents(t, folder)
	if err := replica.Store(newDocument("Vegetables", "leek", `1`)); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Store returned %v, want ErrIdentity", err)
	}
	if err := replica.Remove("Fruits", "apple"); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Remove returned %v, want ErrIdentity", err)
	}
	expectUnchanged(t, folder, before)
}

func TestStoreRefusesInvalidNames(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	before := contents(t, folder)
	for _, name := range []string{"", ".", "..", "../apple", "a/b", `a\b`, "a\x00b"} {
		for _, document := range []opendivdb.Document{newDocument("Fruits", name, `1`), newDocument(name, "apple", `1`)} {
			if err := replica.Store(document); !errors.Is(err, opendivdb.ErrInvalidName) {
				t.Errorf("Store(%q/%q) returned %v, want ErrInvalidName", document.Collection, document.ID, err)
			}
			if err := replica.Remove(document.Collection, document.ID); !errors.Is(err, opendivdb.ErrInvalidName) {
				t.Errorf("Remove(%q/%q) returned %v, want ErrInvalidName", document.Collection, document.ID, err)
			}
		}
	}
	for _, document := range []opendivdb.Document{newDocument("Fruits", ".opendivdb", `1`), newDocument(identityFile, "apple", `1`)} {
		if err := replica.Store(document); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Store(%s/%s) returned %v, want ErrInvalidName", document.Collection, document.ID, err)
		}
	}
	if err := replica.Store(newDocument("Fruits", "apple", `{"cut off`)); err == nil {
		t.Error("Store accepted data that is not JSON")
	}
	expectUnchanged(t, folder, before)
}

func TestReplacedDocumentDoesNotComeBack(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{CacheLimit: 1})
	fruits := replica.Database().Collection("Fruits")
	for round := range 500 {
		apple := newDocument("Fruits", "apple", strconv.Itoa(round))
		store(t, replica, newDocument("Fruits", "pear", strconv.Itoa(round))) // Pushes the apple out of the cache.
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				if _, err := fruits.Document("apple"); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
					t.Errorf("Document: %v", err)
				}
			})
		}
		workers.Go(func() { store(t, replica, apple) })
		workers.Wait()
		expectDocument(t, replica.Database(), apple)
		if t.Failed() {
			t.Fatalf("in round %d", round)
		}
	}
}

// The file may be on a damaged part of the drive, for example. A new one can take its place.
func TestFileWithoutPermissionInReplica(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	path := filepath.Join(folder, "Fruits", "apple")
	for range 2 {
		apple := newDocument("Fruits", "apple", `1`)
		store(t, replica, apple)
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := os.ReadFile(path); err == nil {
			t.Skip("this user can read everything")
		}
		apple.Data = json.RawMessage(`2`)
		store(t, replica, apple)
		expectDocument(t, replica.Database(), apple)
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		remove(t, replica, "Fruits", "apple")
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Remove kept the file: %v", err)
		}
	}
}

func TestPlaceOfDocumentIsTaken(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	writeFile(t, "", folder, "Fruits", "apple", "a file")
	writeFile(t, "", folder, "Vegetables")
	for document, want := range map[string]opendivdb.OccupiedError{
		"Fruits":     {Collection: "Fruits", ID: "apple"},
		"Vegetables": {Collection: "Vegetables"},
	} {
		var occupied *opendivdb.OccupiedError
		if err := replica.Store(newDocument(document, "apple", `1`)); !errors.As(err, &occupied) || *occupied != want {
			t.Errorf("Store returned %v, want %v", err, &want)
		}
		remove(t, replica, document, "apple")
	}
}

func TestStoreRefusesIDThatChanges(t *testing.T) {
	for disk, folder := range testFolders(t) {
		replica := openReplica(t, opendivdb.Config{Path: folder})
		if err := replica.Store(newDocument("Fruits", "\xff", `1`)); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("on the %s, Store returned %v, want ErrInvalidName", disk, err)
		}
	}
}

// Some systems lead from another name to the same file, for example Windows from "apple." to "apple".
func TestOtherNameOfTheSameFile(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	apple, pear := newDocument("Fruits", "apple", `1`), newDocument("Fruits", "pear", `2`)
	store(t, replica, apple)
	link(t, "apple", filepath.Join(folder, "Fruits", "pear"))
	var occupied *opendivdb.OccupiedError
	if err := replica.Store(pear); !errors.As(err, &occupied) || *occupied != (opendivdb.OccupiedError{Collection: "Fruits", ID: "apple"}) {
		t.Errorf("Store returned %v, want the document in this file", err)
	}
	expectDocument(t, replica.Database(), apple)

	// A copy of the file is not the place of the other document. It is damaged and can be replaced.
	if err := os.Remove(filepath.Join(folder, "Fruits", "pear")); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(folder, "Fruits", "apple"))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, string(content), folder, "Fruits", "pear")
	store(t, replica, pear)
	expectDocument(t, replica.Database(), pear)
	expectDocument(t, replica.Database(), apple)
}

func TestNoNoticeWithoutChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replica := openReplica(t, opendivdb.Config{})
		apple := newDocument("Fruits", "apple", `1`)
		store(t, replica, apple)
		changes := replica.Database().WatchChanges()
		defer changes.Stop()
		store(t, replica, apple)
		remove(t, replica, "Fruits", "pear")
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if names, err := changes.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Next returned %v, %v, want no change", names, err)
		}
	})
}

func TestRemovedCopyDoesNotComeBack(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{CacheLimit: 1})
	fruits := replica.Database().Collection("Fruits")
	for round := range 500 {
		store(t, replica, newDocument("Fruits", "apple", `1`))
		store(t, replica, newDocument("Fruits", "pear", strconv.Itoa(round))) // Pushes the apple out of the cache.
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				if _, err := fruits.Document("apple"); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
					t.Errorf("Document: %v", err)
				}
			})
		}
		workers.Go(func() { remove(t, replica, "Fruits", "apple") })
		workers.Wait()
		expectMissing(t, replica.Database(), "Fruits", "apple")
		if t.Failed() {
			t.Fatalf("in round %d", round)
		}
	}
}
