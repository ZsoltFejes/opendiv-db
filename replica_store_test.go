package opendivdb_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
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
		replica = openReplicaAgain(t, replica, config)
		expectDocument(t, replica.Database(), apple)

		apple.Data = json.RawMessage(`2`)
		apple.UpdatedAt = storedAt.Add(-time.Hour) // The replica takes what it gets, also an earlier time.
		store(t, replica, apple)
		expectDocument(t, replica.Database(), apple)
		replica = openReplicaAgain(t, replica, config)
		expectDocument(t, replica.Database(), apple)

		remove(t, replica, "Fruits", "apple")
		remove(t, replica, "Fruits", "apple")
		remove(t, replica, "Vegetables", "leek")
		expectMissing(t, replica.Database(), "Fruits", "apple")
		if t.Failed() {
			t.Fatalf("with the %s configuration", name)
		}
	}
}

// Both sides compare the exact bytes and times, so a replica must not write anything in another way.
func TestStoreSameVersionWritesNothing(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	apple := newDocument("Fruits", "apple", `{ "Name": "<Apple> & \u2028" , "Other": "\u003c" }`)
	store(t, replica, apple)
	expectDocument(t, replica.Database(), apple)
	before := contents(t, config.Path)
	store(t, replica, apple)
	apple.UpdatedAt = apple.UpdatedAt.In(time.FixedZone("", 7200))
	store(t, replica, apple)
	expectUnchanged(t, config.Path, before)
	expectDocument(t, openReplicaAgain(t, replica, config).Database(), apple)
}

func TestTimesFromDiskAreInUTC(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	apple := newDocument("Fruits", "apple", `1`)
	apple.UpdatedAt = time.Date(2024, 5, 1, 12, 0, 0, 1, time.FixedZone("", 7200))
	store(t, replica, apple)
	got := read(t, openReplicaAgain(t, replica, config).Database().Collection("Fruits"), "apple").UpdatedAt
	if want := time.Date(2024, 5, 1, 10, 0, 0, 1, time.UTC); got != want {
		t.Errorf("UpdatedAt is %v, want %v", got, want)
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
	replica := openReplica(t, opendivdb.Config{})
	first, second := newDocument("Fruits", "Apple", `1`), newDocument("Fruits", "apple", `2`)
	store(t, replica, first)
	remove(t, replica, "Fruits", "apple")
	expectDocument(t, replica.Database(), first)
	store(t, replica, second)
	expectDocument(t, replica.Database(), first)
	expectDocument(t, replica.Database(), second)
	remove(t, replica, "Fruits", "Apple")
	expectMissing(t, replica.Database(), "Fruits", "Apple")
	expectDocument(t, replica.Database(), second)
}

func TestSimilarCollectionsInReplica(t *testing.T) {
	for disk, folder := range testFolders(t) {
		t.Run(disk, func(t *testing.T) {
			writeFile(t, "", folder, ".hidden")
			replica := openReplica(t, opendivdb.Config{Path: folder})
			writeFile(t, "", folder, "Vegetables")
			first := newDocument("Fruits", "apple", `1`)
			remove(t, replica, "fruits", "pear")
			store(t, replica, first)
			for range 2 {
				for wanted, there := range map[string]string{"fruits": "Fruits", "Vegetables": "Vegetables"} {
					err := replica.Store(newDocument(wanted, "pear", `2`))
					var occupied *opendivdb.OccupiedError
					if !errors.As(err, &occupied) || *occupied != (opendivdb.OccupiedError{Collection: there}) {
						t.Fatalf("Store to %s returned %v, want an OccupiedError for %s", wanted, err, there)
					}
					remove(t, replica, wanted, "apple")
				}
			}
			expectDocument(t, replica.Database(), first)
		})
	}
}

func TestUnreadableFilesInReplica(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			replica := openReplica(t, config)
			for _, id := range []string{"Apple", "pear"} {
				store(t, replica, newDocument("Fruits", id, `1`))
				damaged(config, "Fruits").Document(t, id)
			}
			remove(t, replica, "Fruits", "apple")
			if _, err := replica.Database().Collection("Fruits").Document("Apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("after Remove(apple), Document(Apple) returned %v, want ErrUnreadable", err)
			}
			remove(t, replica, "Fruits", "Apple")
			expectMissing(t, replica.Database(), "Fruits", "Apple")
			pear := newDocument("Fruits", "pear", `1`)
			store(t, replica, pear)
			expectDocument(t, replica.Database(), pear)
		})
	}
}

// New documents can take the place of those in a damaged file, and removing one works too.
func TestDamagedFileInReplica(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	apple := newDocument("Fruits", "apple", `1`)
	store(t, replica, apple)
	store(t, replica, newDocument("Fruits", "pear", `1`))
	closeNow(t, replica)
	damaged(config, "Fruits").DataFiles(t)
	replica = openReplica(t, config)
	store(t, replica, apple)
	remove(t, replica, "Fruits", "pear")
	for range 2 {
		expectDocument(t, replica.Database(), apple)
		expectMissing(t, replica.Database(), "Fruits", "pear")
		replica = openReplicaAgain(t, replica, config)
	}
}

// damageOf returns the damage of the only collection with a damaged part.
func damageOf(t testing.TB, replica *opendivdb.Replica, collection string) *opendivdb.DamageError {
	t.Helper()
	for _, err := range replica.Database().Collection(collection).All() {
		if damage, isDamage := errors.AsType[*opendivdb.DamageError](err); isDamage && damage.ID == "" {
			return damage
		}
	}
	t.Fatalf("no part of %s is damaged", collection)
	return nil
}

func TestSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		replica := openReplica(t, config)
		apple := newDocument("Fruits", "apple", `1`)
		store(t, replica, apple)
		store(t, replica, newDocument("Fruits", "pear", `1`))
		closeNow(t, replica)
		damaged(config, "Fruits").DataFiles(t)
		replica = openReplica(t, config)
		damage := damageOf(t, replica, "Fruits")
		store(t, replica, apple)
		subscription := subscribe(t, replica.Database().Collection("Fruits"))
		if _, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrUnreadable) {
			t.Errorf("Next returned %v, want ErrUnreadable", err)
		}
		if err := replica.Settle(damage); err != nil {
			t.Fatal(err)
		}
		expectResult(t, subscription, "apple") // Nothing else would tell it that there is a result now.
		for range 2 {
			expectDocument(t, replica.Database(), apple)
			expectMissing(t, replica.Database(), "Fruits", "pear")
			replica = openReplicaAgain(t, replica, config)
		}
	})
}

// Only a damage that somebody found in this replica says which files are damaged.
func TestSettleRefusesOtherDamage(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	store(t, replica, newDocument("Fruits", "apple", `1`))
	closeNow(t, replica)
	damaged(config, "Fruits").DataFiles(t)
	replica = openReplica(t, config)
	damage := damageOf(t, replica, "Fruits")
	other := &opendivdb.DamageError{Collection: "Fruits", First: damage.First, Last: damage.Last}
	err := replica.Settle(other)
	if found, isDamage := errors.AsType[*opendivdb.DamageError](err); !isDamage || found.Collection != "Fruits" || found.Last != damage.Last {
		t.Errorf("Settle returned %v, want the damage of Fruits", err)
	}
	if _, err := replica.Database().Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
		t.Errorf("Document returned %v, want ErrUnreadable", err)
	}
	if err := replica.Settle(&opendivdb.DamageError{Collection: "Herbs"}); !errors.Is(err, opendivdb.ErrNotFound) {
		t.Errorf("without the collection, Settle returned %v, want ErrNotFound", err)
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
	if err := replica.Settle(&opendivdb.DamageError{Collection: "Fruits"}); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Settle returned %v, want ErrIdentity", err)
	}
	expectUnchanged(t, folder, before)
}

func TestStoreRefusesInvalidNames(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	before := contents(t, folder)
	documents := []opendivdb.Document{
		newDocument("Fruits", "", `1`), newDocument("Fruits", "\xff", `1`), newDocument("Fruits", strings.Repeat("a", 1025), `1`),
	}
	for _, name := range []string{"", ".", "..", "../apple", "a/b", `a\b`, "a\x00b", "\xff", identityFile} {
		documents = append(documents, newDocument(name, "apple", `1`))
	}
	for _, document := range documents {
		if err := replica.Store(document); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Store(%q/%.20q) returned %v, want ErrInvalidName", document.Collection, document.ID, err)
		}
		if err := replica.Remove(document.Collection, document.ID); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Remove(%q/%.20q) returned %v, want ErrInvalidName", document.Collection, document.ID, err)
		}
	}
	for _, data := range []string{`{"cut off`, "", " "} {
		if err := replica.Store(newDocument("Fruits", "apple", data)); err == nil {
			t.Errorf("Store accepted %q, which is not JSON", data)
		}
	}
	expectUnchanged(t, folder, before)
}

// forget lets a replica with a MemoryLimit of 1 forget what it knows about the files of all other collections.
func forget(t testing.TB, replica *opendivdb.Replica) {
	t.Helper()
	store(t, replica, newDocument("Others", "other", `1`))
	read(t, replica.Database().Collection("Others"), "other")
}

func TestReplacedDocumentDoesNotComeBack(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{MemoryLimit: 1})
	fruits := replica.Database().Collection("Fruits")
	for round := range 500 {
		apple := newDocument("Fruits", "apple", strconv.Itoa(round))
		forget(t, replica)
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
	replica := openReplica(t, opendivdb.Config{MemoryLimit: 1})
	fruits := replica.Database().Collection("Fruits")
	for round := range 500 {
		store(t, replica, newDocument("Fruits", "apple", `1`))
		forget(t, replica)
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
