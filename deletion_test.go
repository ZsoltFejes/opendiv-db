package opendivdb_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const day = 24 * time.Hour

func deleteCollection(t testing.TB, database *opendivdb.Database, name string) {
	t.Helper()
	if err := database.DeleteCollection(name); err != nil {
		t.Fatalf("DeleteCollection(%q): %v", name, err)
	}
}

func restoreCollection(t testing.TB, database *opendivdb.Database, name string) {
	t.Helper()
	if err := database.RestoreCollection(name); err != nil {
		t.Fatalf("RestoreCollection(%q): %v", name, err)
	}
}

// expectDeletedCollections expects these collections in this order, and returns them.
func expectDeletedCollections(t testing.TB, database *opendivdb.Database, want ...string) []opendivdb.DeletedCollection {
	t.Helper()
	deleted, err := database.DeletedCollections()
	if err != nil {
		t.Fatalf("DeletedCollections: %v", err)
	}
	var got []string
	for _, one := range deleted {
		got = append(got, one.Name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("DeletedCollections returned %q, want %q", got, want)
	}
	return deleted
}

// usesOf has everything that can be done with a collection that has the document apple.
func usesOf(fruits *opendivdb.Collection, apple opendivdb.Document) map[string]func() error {
	return map[string]func() error{
		"Document":            func() error { _, err := fruits.Document("apple"); return err },
		"Documents":           func() error { _, err := fruits.Documents(); return err },
		"Where":               func() error { _, err := fruits.Where("Count", "==", 1).Documents(); return err },
		"All":                 func() error { return firstError(fruits) },
		"Add":                 func() error { _, err := fruits.Add(1); return err },
		"Write":               func() error { _, err := fruits.Write("apple", 2); return err },
		"WriteIfUnchanged":    func() error { _, err := fruits.WriteIfUnchanged("apple", apple, 2); return err },
		"one that is not yet": func() error { _, err := fruits.WriteIfUnchanged("pear", opendivdb.Document{}, 2); return err },
		"Delete":              func() error { return fruits.Delete("apple") },
		"Check":               fruits.Check,
	}
}

func expectAll(t testing.TB, uses map[string]func() error, want error) {
	t.Helper()
	others := []error{
		opendivdb.ErrNotFound, opendivdb.ErrUnavailable, opendivdb.ErrClosed, opendivdb.ErrUnreadable, opendivdb.ErrChanged, opendivdb.ErrInvalidName,
		opendivdb.ErrCollectionDeleted,
	}
	for name, use := range uses {
		err := use()
		for _, other := range others {
			if errors.Is(err, other) != (other == want) {
				t.Errorf("%s returned %v, want only %v", name, err, want)
			}
		}
	}
}

func TestDeleteAndRestoreCollection(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			database := open(t, config)
			fruits := database.Collection("Fruits")
			apple := write(t, fruits, "apple", 1)
			write(t, database.Collection("Herbs"), "dill", 1)
			for range 2 {
				started := time.Now()
				deleteCollection(t, database, "Fruits")
				for range 2 {
					deleteCollection(t, database, "Fruits")
					expectAll(t, usesOf(database.Collection("Fruits"), apple), opendivdb.ErrCollectionDeleted)
					expectCollections(t, database, "Herbs")
					deleted := expectDeletedCollections(t, database, "Fruits")[0]
					if since := deleted.DeletedAt.Sub(started); since < 0 || since > time.Minute || deleted.DeletedAt.Location() != time.UTC {
						t.Errorf("the collection was deleted at %v", deleted.DeletedAt)
					}
					if deleted.TimeLeft > 90*day || deleted.TimeLeft < 90*day-time.Minute {
						t.Errorf("%v are left, want 90 days", deleted.TimeLeft)
					}
					database = openAgain(t, database, config)
				}
				restoreCollection(t, database, "Fruits")
				restoreCollection(t, database, "Fruits")
				expectDeletedCollections(t, database)
				expectCollections(t, database, "Fruits", "Herbs")
				if got := read(t, database.Collection("Fruits"), "apple"); !got.UpdatedAt.Equal(apple.UpdatedAt) {
					t.Errorf("the document came back as %+v, want %+v", got, apple)
				}
				database = openAgain(t, database, config)
				read(t, database.Collection("Fruits"), "apple")
			}
		})
	}
}

func TestDeleteCollectionThatIsNotThere(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	for name, want := range map[string]error{"Fruits": opendivdb.ErrNotFound, "": opendivdb.ErrInvalidName, "a/b": opendivdb.ErrInvalidName} {
		if err := database.DeleteCollection(name); !errors.Is(err, want) {
			t.Errorf("DeleteCollection(%q) returned %v, want %v", name, err, want)
		}
		if err := database.RestoreCollection(name); !errors.Is(err, want) {
			t.Errorf("RestoreCollection(%q) returned %v, want %v", name, err, want)
		}
	}
	expectNoCollection(t, config.Path)
}

func TestDeletedCollectionsAreSorted(t *testing.T) {
	database := open(t, opendivdb.Config{KeepDeleted: opendivdb.KeepForever})
	for _, name := range []string{"b", "c", "a", "d"} {
		write(t, database.Collection(name), "apple", 1)
		if name != "d" {
			deleteCollection(t, database, name)
		}
	}
	for _, deleted := range expectDeletedCollections(t, database, "a", "b", "c") {
		if deleted.TimeLeft != opendivdb.KeepForever {
			t.Errorf("%v are left, want KeepForever", deleted.TimeLeft)
		}
	}
}

func TestDeletedCollectionKeepsItsName(t *testing.T) {
	database := open(t, opendivdb.Config{})
	write(t, database.Collection("Fruits"), "apple", 1)
	deleteCollection(t, database, "Fruits")
	var occupied *opendivdb.OccupiedError
	if _, err := database.Collection("fruits").Write("apple", 1); !errors.As(err, &occupied) || occupied.Collection != "Fruits" {
		t.Errorf("Write to a collection with a similar name returned %v, want an OccupiedError", err)
	}
}

// The backup decides nothing itself, and what was deleted before stays deleted.
func TestReplicaCannotDelete(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	store(t, replica, newDocument("Fruits", "apple", "1"))
	store(t, replica, newDocument("Herbs", "dill", "1"))
	for name, change := range map[string]func(string) error{
		"DeleteCollection": replica.Database().DeleteCollection, "RestoreCollection": replica.Database().RestoreCollection,
	} {
		for _, collection := range []string{"Fruits", "Unknown"} {
			if err := change(collection); !errors.Is(err, opendivdb.ErrReadOnly) {
				t.Errorf("%s(%q) returned %v, want ErrReadOnly", name, collection, err)
			}
		}
	}
	expectDeletedCollections(t, replica.Database())
	expectCollections(t, replica.Database(), "Fruits", "Herbs")
	promote(t, replica, config.Path)
	database := open(t, config)
	deleteCollection(t, database, "Fruits")
	database = openAgain(t, database, config)
	expectDeletedCollections(t, database, "Fruits")
	expectCollections(t, database, "Herbs")
}

func TestSubscriptionToDeletedCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir(), KeepDeleted: day}
		database := open(t, config)
		fruits := database.Collection("Fruits")
		write(t, fruits, "apple", 1)
		subscription := subscribe(t, fruits)
		defer subscription.Unsubscribe()
		changes := database.WatchChanges()
		defer changes.Stop()
		expectResult(t, subscription, "apple")
		expectDeleted := func() {
			t.Helper()
			if documents, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrCollectionDeleted) {
				t.Fatalf("Next returned %v, %v, want ErrCollectionDeleted", ids(documents), err)
			}
			expectNoResult(t, subscription) // It says so only once.
		}
		for range 2 {
			deleteCollection(t, database, "Fruits")
			expectDeleted()
			restoreCollection(t, database, "Fruits")
			expectResult(t, subscription, "apple")
			expectNoResult(t, subscription)
			expectNames(t, changes, "Fruits/") // Whoever copies the database must look at everything in it again.
		}
		write(t, fruits, "pear", 1)
		expectResult(t, subscription, "apple", "pear")
		deleteCollection(t, database, "Fruits")
		expectDeleted()
		later := subscribe(t, fruits.Where("Count", "==", 1))
		defer later.Unsubscribe()
		if _, err := later.Next(t.Context()); !errors.Is(err, opendivdb.ErrCollectionDeleted) {
			t.Errorf("Next of a new subscription returned %v", err)
		}
		time.Sleep(day)
		synctest.Wait()
		expectResult(t, subscription) // Now it is like one that never existed.
		write(t, fruits, "cherry", 1)
		expectResult(t, subscription, "cherry")
	})
}

// A subscription that waits learns about a deletion at once.
func TestWaitingSubscriptionLearnsOfDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		write(t, database.Collection("Fruits"), "apple", 1)
		subscription := subscribe(t, database.Collection("Fruits"))
		defer subscription.Unsubscribe()
		expectResult(t, subscription, "apple")
		next := make(chan error, 1)
		go func() { _, err := subscription.Next(t.Context()); next <- err }()
		synctest.Wait()
		deleteCollection(t, database, "Fruits")
		if err := <-next; !errors.Is(err, opendivdb.ErrCollectionDeleted) {
			t.Errorf("Next returned %v, want ErrCollectionDeleted", err)
		}
	})
}

// Whoever goes through the documents must not take the end for the end of the collection.
func TestAllOfCollectionThatIsDeleted(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	for number := range 500 {
		write(t, fruits, fmt.Sprint(number), 1)
	}
	for name, change := range map[string]func(){
		"deleted": func() { deleteCollection(t, database, "Fruits") },
		"deleted and restored": func() {
			deleteCollection(t, database, "Fruits")
			restoreCollection(t, database, "Fruits")
		},
	} {
		count := 0
		var last error
		for _, err := range fruits.All() {
			if last = err; err != nil {
				continue
			}
			if count++; count == 1 {
				change()
			}
		}
		if count != 500 && !errors.Is(last, opendivdb.ErrCollectionDeleted) || errors.Is(last, opendivdb.ErrClosed) {
			t.Errorf("%s: All ended after %d of 500 documents with %v, want ErrCollectionDeleted", name, count, last)
		}
		restoreCollection(t, database, "Fruits")
	}
}

// The folder of a new replica can have the list of a database that was there before. What it calls deleted says nothing about the main copy.
func TestNewReplicaForgetsEarlierList(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, path string){
		"intact": func(*testing.T, string) {},
		"damaged": func(t *testing.T, path string) {
			for _, number := range []string{"1", "2"} {
				writeFile(t, "damaged", path, ".opendivdb-collections-"+number)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			config := opendivdb.Config{Path: t.TempDir()}
			database := open(t, config)
			write(t, database.Collection("Fruits"), "apple", 1)
			write(t, database.Collection("Herbs"), "mint", 1)
			deleteCollection(t, database, "Fruits")
			closeNow(t, database)
			for _, collection := range []string{"Fruits", "Herbs"} {
				if err := os.RemoveAll(filepath.Join(config.Path, collection)); err != nil {
					t.Fatal(err)
				}
			}
			damage(t, config.Path)
			replica := openReplica(t, config)
			for _, collection := range []string{"Fruits", "Orders"} {
				if err := replica.Store(opendivdb.Document{Collection: collection, ID: "apple", Data: []byte("1")}); err != nil {
					t.Errorf("storing in %s: %v", collection, err)
				}
			}
			// Its own list stays.
			replica = openReplicaAgain(t, replica, config)
			promote(t, replica, config.Path)
			if err := os.RemoveAll(filepath.Join(config.Path, "Orders")); err != nil {
				t.Fatal(err)
			}
			database = open(t, config)
			expectMissingCollection(t, database, "Orders")
			if states, err := database.Collections(); err != nil || len(states) != 2 || states[0].Name != "Fruits" || states[0].Err != nil {
				t.Errorf("Collections returned %v, %v, want Fruits, and Orders with an error", states, err)
			}
		})
	}
}

func expectMissingCollection(t testing.TB, database *opendivdb.Database, name string) {
	t.Helper()
	states, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(states, func(state opendivdb.CollectionState) bool { return state.Name == name })
	if index < 0 {
		t.Fatalf("Collections returned %v, without the missing %q", states, name)
	}
	_, writeErr := database.Collection(name).Write("apple", 1)
	for source, err := range map[string]error{"Collections": states[index].Err, "Check": database.Collection(name).Check(), "Write": writeErr} {
		text := fmt.Sprint(err)
		if !errors.Is(err, opendivdb.ErrCollectionMissing) || !errors.Is(err, opendivdb.ErrUnavailable) || !strings.Contains(text, "delete the collection") {
			t.Errorf("%s returned %v, want ErrCollectionMissing and ErrUnavailable with what the owner can do", source, err)
		}
	}
}

// It does not matter whether the folder goes away while the database is open.
func TestCollectionThatIsMissing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		create(t, config)
		folder, elsewhere := filepath.Join(config.Path, "Fruits"), filepath.Join(t.TempDir(), "elsewhere")
		database := open(t, config)
		rename(t, folder, elsewhere)
		expectMissingCollection(t, database, "Fruits")
		_ = database.Close() // The latest writes are in a folder that is not there.
		database = open(t, config)
		expectMissingCollection(t, database, "Fruits")
		if _, err := database.Collection("Fruits").Documents(); !errors.Is(err, opendivdb.ErrUnavailable) {
			t.Errorf("Documents returned %v, want ErrUnavailable", err)
		}
		rename(t, elsewhere, folder)
		time.Sleep(2 * time.Second)
		expectCollections(t, database, "Fruits")
		read(t, database.Collection("Fruits"), "apple")
		closeNow(t, database)
		rename(t, folder, elsewhere)
		database = open(t, config)
		deleteCollection(t, database, "Fruits")
		expectCollections(t, database)
		database = openAgain(t, database, config)
		expectCollections(t, database)
		restoreCollection(t, database, "Fruits")
		expectMissingCollection(t, database, "Fruits")
	})
}

// While the files of a collection are open, its folder can go away and come back. Then it is not missing any more, but nobody knows what happened
// to its files, so it takes no changes.
func TestFolderOfOpenCollectionIsBack(t *testing.T) {
	path := t.TempDir()
	database := open(t, opendivdb.Config{Path: path, FlushWrites: true})
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 1)
	place, away := filepath.Join(path, "Fruits"), path+" away"
	if err := os.Rename(place, away); err != nil {
		t.Fatal(err)
	}
	if _, err := fruits.Write("pear", 1); !errors.Is(err, opendivdb.ErrUnavailable) || !strings.Contains(err.Error(), "missing") {
		t.Errorf("without the folder, Write returned %v, want that it is missing", err)
	}
	if err := os.Rename(away, place); err != nil {
		t.Fatal(err)
	}
	const advice = "until the database is opened again"
	_, err := fruits.Write("pear", 1)
	if text := fmt.Sprint(err); !errors.Is(err, opendivdb.ErrUnavailable) || strings.Contains(text, "missing") || !strings.Contains(text, advice) {
		t.Errorf("with the folder, Write returned %v, want %q", err, advice)
	}
	if _, err := fruits.Document("apple"); err != nil {
		t.Errorf("reading returned %v", err)
	}
	_ = database.Close() // It returns the same error.
	database = open(t, opendivdb.Config{Path: path})
	write(t, database.Collection("Fruits"), "pear", 1)
}

// With a wrong key, a program could write a new collection that nobody can use together with the deleted one.
func TestOnlyDeletedCollectionsAndWrongKey(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: strings.Repeat("a", 26)}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "apple", 1)
	deleteCollection(t, database, "Fruits")
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	wrong := config
	wrong.EncryptionKey = strings.Repeat("b", 26)
	if opened, err := opendivdb.Open(wrong); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("Open returned %v, want ErrWrongKey", err)
		if err == nil {
			_ = opened.Close()
		}
	}
	restoreCollection(t, open(t, config), "Fruits")
}

// Whoever writes to a deleted collection wants to know when the name can be used again.
func TestWriteToDeletedCollection(t *testing.T) {
	database := open(t, opendivdb.Config{Path: t.TempDir()})
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 1)
	deleteCollection(t, database, "Fruits")
	if _, err := fruits.Write("pear", 1); !errors.Is(err, opendivdb.ErrCollectionDeleted) || !strings.Contains(err.Error(), "restore") {
		t.Errorf("Write returned %v, want when the name can be used again", err)
	}
}

func TestDamagedListOfCollections(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "apple", 1)
	deleteCollection(t, database, "Fruits")
	closeNow(t, database)
	for _, name := range []string{".opendivdb-collections-1", ".opendivdb-collections-2"} {
		writeFile(t, "damaged", config.Path, name)
	}
	before := contents(t, config.Path)
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrUnavailable) || !strings.Contains(err.Error(), "RebuildList") {
		t.Errorf("Open returned %v, want ErrUnavailable and what to do", err)
	}
	// Open always looks whether it can create files, which changes the time of the folder.
	after := contents(t, config.Path)
	before[config.Path], after[config.Path] = "", ""
	if !maps.Equal(before, after) {
		t.Error("Open changed something in the folder")
	}
}

func TestDeletionWhileOthersWork(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	fruits := database.Collection("Fruits")
	apple := write(t, fruits, "apple", 1)
	write(t, database.Collection("Herbs"), "dill", 1)
	subscription := subscribe(t, fruits)
	stopped := make(chan struct{})
	var working, waiting, deleting sync.WaitGroup
	uses := usesOf(fruits, apple)
	uses["Collections"] = func() error { _, err := database.Collections(); return err }
	uses["DeletedCollections"] = func() error { _, err := database.DeletedCollections(); return err }
	uses["Herbs"] = func() error { _, err := database.Collection("Herbs").Document("dill"); return err }
	for name, use := range uses {
		working.Go(func() {
			for {
				select {
				case <-stopped:
					return
				default:
				}
				err := use()
				isExpected := err == nil || errors.Is(err, opendivdb.ErrCollectionDeleted) ||
					errors.Is(err, opendivdb.ErrNotFound) || errors.Is(err, opendivdb.ErrChanged)
				if !isExpected || err != nil && name == "Herbs" {
					t.Errorf("%s returned %v", name, err)
					return
				}
			}
		})
	}
	waiting.Go(func() {
		for {
			if _, err := subscription.Next(t.Context()); errors.Is(err, opendivdb.ErrClosed) {
				return
			} else if err != nil && !errors.Is(err, opendivdb.ErrCollectionDeleted) {
				t.Errorf("Next returned %v", err)
				return
			}
		}
	})
	for range 3 {
		deleting.Go(func() {
			for range 15 {
				if err := errors.Join(database.DeleteCollection("Fruits"), database.RestoreCollection("Fruits")); err != nil {
					t.Error(err)
				}
			}
		})
	}
	deleting.Wait()
	write(t, fruits, "last", 1)
	close(stopped)
	working.Wait()
	database = openAgain(t, database, config)
	waiting.Wait()
	read(t, database.Collection("Fruits"), "last")
}

// What was confirmed before a deletion is there after the restoration, also if many write until the last moment.
func TestNothingConfirmedIsLostByDeletion(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	fruits := database.Collection("Fruits")
	write(t, fruits, "first", 1)
	confirmed := make([]int, 4)
	var writers sync.WaitGroup
	for writer := range confirmed {
		writers.Go(func() {
			for number := 1; ; number++ {
				_, err := fruits.Write(fmt.Sprintf("%d-%d", writer, number), number)
				if errors.Is(err, opendivdb.ErrCollectionDeleted) {
					return
				}
				if err != nil {
					t.Errorf("Write: %v", err)
					return
				}
				confirmed[writer] = number
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	deleteCollection(t, database, "Fruits")
	writers.Wait()
	restoreCollection(t, database, "Fruits")
	documents, err := fruits.Documents()
	if err != nil {
		t.Fatal(err)
	}
	want := 1
	for _, count := range confirmed {
		want += count
	}
	if len(documents) != want {
		t.Errorf("there are %d documents, want the %d that were confirmed", len(documents), want)
	}
}

func TestCloseDuringDeletion(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	for range 30 {
		database := open(t, config)
		write(t, database.Collection("Fruits"), "apple", 1)
		var group sync.WaitGroup
		for _, change := range []func(string) error{database.DeleteCollection, database.RestoreCollection} {
			group.Go(func() {
				if err := change("Fruits"); err != nil && !errors.Is(err, opendivdb.ErrClosed) {
					t.Error(err)
				}
			})
		}
		closeNow(t, database)
		group.Wait()
		database = open(t, config)
		restoreCollection(t, database, "Fruits")
		read(t, database.Collection("Fruits"), "apple")
		closeNow(t, database)
	}
}

// Whatever this program does not know in the folder belongs to the owner, and so does the folder then.
func TestRemovalLeavesOtherFiles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir(), KeepDeleted: day}
		database := open(t, config)
		for _, name := range []string{"Fruits", "Herbs"} {
			write(t, database.Collection(name), "apple", 1)
			deleteCollection(t, database, name)
		}
		writeFile(t, "mine", config.Path, "Herbs", "notes.txt")
		time.Sleep(day + time.Second)
		synctest.Wait()
		expectDeletedCollections(t, database)
		expectCollections(t, database)
		if _, err := os.Stat(filepath.Join(config.Path, "Fruits")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the empty folder is still there: %v", err)
		}
		left, err := os.ReadDir(filepath.Join(config.Path, "Herbs"))
		if err != nil || len(left) != 1 || left[0].Name() != "notes.txt" {
			t.Errorf("the other folder has %v, %v", left, err)
		}
	})
}
