package opendivdb_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func writeIfUnchanged(t testing.TB, collection *opendivdb.Collection, id string, previous opendivdb.Document, value any) opendivdb.Document {
	t.Helper()
	document, err := collection.WriteIfUnchanged(id, previous, value)
	if err != nil {
		t.Fatalf("WriteIfUnchanged(%q): %v", id, err)
	}
	return document
}

// expectRefused checks that WriteIfUnchanged returns the error want and leaves every file in folder as it is.
func expectRefused(t testing.TB, folder string, collection *opendivdb.Collection, id string, previous opendivdb.Document, want error) {
	t.Helper()
	before := contents(t, folder)
	if document, err := collection.WriteIfUnchanged(id, previous, "refused"); !errors.Is(err, want) {
		t.Errorf("WriteIfUnchanged(%+q) after %+v returned %+v, %v, want %v", id, previous, document, err, want)
	}
	expectUnchanged(t, folder, before)
}

func TestWriteIfUnchanged(t *testing.T) {
	type fruit struct {
		Name   string
		Picked time.Time
	}
	picked := time.Date(2020, time.February, 29, 12, 30, 15, 123456789, time.FixedZone("", 3600))
	sources := map[string]func(t *testing.T, fruits *opendivdb.Collection, written opendivdb.Document) opendivdb.Document{
		"Write": func(_ *testing.T, _ *opendivdb.Collection, written opendivdb.Document) opendivdb.Document {
			return written
		},
		"Document": func(t *testing.T, fruits *opendivdb.Collection, _ opendivdb.Document) opendivdb.Document {
			return read(t, fruits, "apple")
		},
		"All": func(t *testing.T, fruits *opendivdb.Collection, _ opendivdb.Document) opendivdb.Document {
			for document, err := range fruits.All() {
				if err != nil {
					t.Fatalf("All: %v", err)
				}
				if document.ID == "apple" {
					return document
				}
			}
			t.Fatal("All did not return the apple")
			return opendivdb.Document{}
		},
		"Where": func(t *testing.T, fruits *opendivdb.Collection, _ opendivdb.Document) opendivdb.Document {
			documents := expectIDs(t, fruits.Where("Picked", opendivdb.Equal, picked), "apple")
			if t.Failed() {
				t.FailNow()
			}
			return documents[0]
		},
		"Subscribe": func(t *testing.T, fruits *opendivdb.Collection, _ opendivdb.Document) opendivdb.Document {
			return expectResult(t, subscribe(t, fruits.Where("Picked", opendivdb.Equal, picked)), "apple")[0]
		},
		"another zone": func(_ *testing.T, _ *opendivdb.Collection, written opendivdb.Document) opendivdb.Document {
			written.UpdatedAt = written.UpdatedAt.In(time.FixedZone("", -7200))
			return written
		},
	}
	for name, config := range configurations {
		for source, previousFrom := range sources {
			t.Run(name+"/"+source, func(t *testing.T) {
				config.Path = t.TempDir()
				database := open(t, config)
				fruits := database.Collection("Fruits")
				written := writeIfUnchanged(t, fruits, "apple", opendivdb.Document{}, fruit{Name: "<Apple> & \u2028", Picked: picked})
				write(t, fruits, "pear", fruit{Name: "Pear"})
				previous := previousFrom(t, fruits, written)
				saved := writeIfUnchanged(t, fruits, "apple", previous, "new")
				if saved.ID != "apple" || saved.Collection != "Fruits" || string(saved.Data) != `"new"` {
					t.Errorf("WriteIfUnchanged returned %+v", saved)
				}
				database = openAgain(t, database, config)
				expectDocument(t, database, saved)
				fruits = database.Collection("Fruits")
				writeIfUnchanged(t, fruits, "apple", saved, "newer")
				expectRefused(t, config.Path, fruits, "apple", saved, opendivdb.ErrChanged)
			})
		}
	}
}

func TestWriteIfUnchangedAfterChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := open(t, opendivdb.Config{Path: folder})
		fruits := database.Collection("Fruits")
		first := write(t, fruits, "apple", 1)
		// Time stands still in the bubble, so only the data tells these two apart.
		second := write(t, fruits, "apple", 2)
		time.Sleep(time.Second)
		subscription := subscribe(t, fruits)
		expectResult(t, subscription, "apple")
		changes := database.WatchChanges()
		defer changes.Stop()

		expectRefused(t, folder, fruits, "apple", first, opendivdb.ErrChanged)
		expectRefused(t, folder, fruits, "apple", opendivdb.Document{}, opendivdb.ErrChanged)
		expectDocument(t, database, second)
		expectNoResult(t, subscription)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if names, err := changes.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Next returned %v, %v, want no change", names, err)
		}

		// The same data was written again, so only the time tells these two apart.
		third := write(t, fruits, "apple", 2)
		expectNames(t, changes, "Fruits/apple")
		expectResult(t, subscription, "apple")
		expectRefused(t, folder, fruits, "apple", second, opendivdb.ErrChanged)
		expectNoResult(t, subscription)

		writeIfUnchanged(t, fruits, "apple", third, 3)
		expectNames(t, changes, "Fruits/apple")
		if documents := expectResult(t, subscription, "apple"); string(documents[0].Data) != "3" {
			t.Errorf("the subscription returned %s, want 3", documents[0].Data)
		}
	})
}

func TestWriteIfUnchangedAfterDelete(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	fruits := database.Collection("Fruits")
	previous := write(t, fruits, "apple", 1)
	if err := fruits.Delete("apple"); err != nil {
		t.Fatal(err)
	}
	expectRefused(t, folder, fruits, "apple", previous, opendivdb.ErrChanged)
	expectMissing(t, database, "Fruits", "apple")
	// Only a completely empty document stands for one that does not exist.
	expectRefused(t, folder, fruits, "apple", opendivdb.Document{ID: "apple", Collection: "Fruits"}, opendivdb.ErrChanged)
	writeIfUnchanged(t, fruits, "apple", opendivdb.Document{}, 1)
	expectRefused(t, folder, fruits, "apple", previous, opendivdb.ErrChanged)
}

func TestWriteIfUnchangedCreatesOnce(t *testing.T) {
	users := open(t, opendivdb.Config{}).Collection("Users")
	var created, refused atomic.Int64
	var winner atomic.Value
	var clients sync.WaitGroup
	for client := range 50 {
		clients.Go(func() {
			document, err := users.WriteIfUnchanged("admin", opendivdb.Document{}, client)
			switch {
			case err == nil:
				created.Add(1)
				winner.Store(string(document.Data))
			case errors.Is(err, opendivdb.ErrChanged):
				refused.Add(1)
			default:
				t.Errorf("WriteIfUnchanged: %v", err)
			}
		})
	}
	clients.Wait()
	if created.Load() != 1 || refused.Load() != 49 {
		t.Fatalf("%d clients created the document and %d were refused, want 1 and 49", created.Load(), refused.Load())
	}
	if stored := string(read(t, users, "admin").Data); stored != winner.Load() {
		t.Errorf("the document is from client %s, but client %v created it", stored, winner.Load())
	}
}

func TestWriteIfUnchangedCounts(t *testing.T) {
	for name, config := range map[string]opendivdb.Config{"plenty of memory": {}, "little memory": {MemoryLimit: 1}, "flushed": {FlushWrites: true}} {
		t.Run(name, func(t *testing.T) {
			database := open(t, config)
			numbers := database.Collection("Numbers")
			workerCount, rounds := 20, 50
			if config.FlushWrites || config.MemoryLimit > 0 { // Then every attempt takes longer.
				workerCount, rounds = 5, 10
			}
			addOne := func() error {
				for {
					document, err := numbers.Document("total")
					if err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
						return err
					}
					total := 0
					if err == nil {
						if err := document.DataTo(&total); err != nil {
							return err
						}
					}
					useMemory(t, database)
					if _, err := numbers.WriteIfUnchanged("total", document, total+1); !errors.Is(err, opendivdb.ErrChanged) {
						return err
					}
				}
			}
			var workers sync.WaitGroup
			for range workerCount {
				workers.Go(func() {
					for range rounds {
						if err := addOne(); err != nil {
							t.Errorf("adding 1: %v", err)
							return
						}
					}
				})
			}
			workers.Wait()
			if total, want := string(read(t, numbers, "total").Data), strconv.Itoa(workerCount*rounds); total != want {
				t.Errorf("the total is %s, want %s", total, want)
			}
		})
	}
}

func TestWriteIfUnchangedInReplica(t *testing.T) {
	folder := t.TempDir()
	replica := openReplica(t, opendivdb.Config{Path: folder})
	apple := newDocument("Fruits", "apple", `1`)
	store(t, replica, apple)
	fruits := replica.Database().Collection("Fruits")
	expectRefused(t, folder, fruits, "apple", apple, opendivdb.ErrReadOnly)
	expectRefused(t, folder, fruits, "pear", opendivdb.Document{}, opendivdb.ErrReadOnly)
}

// Time stands still in the bubble, so these documents differ in nothing but their names.
func TestWriteIfUnchangedAfterAnotherDocument(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := open(t, opendivdb.Config{Path: folder})
		fruits := database.Collection("Fruits")
		write(t, fruits, "apple", 1)
		expectRefused(t, folder, fruits, "apple", write(t, fruits, "pear", 1), opendivdb.ErrChanged)
		expectRefused(t, folder, fruits, "apple", write(t, database.Collection("Trees"), "apple", 1), opendivdb.ErrChanged)
	})
}

func TestWriteIfUnchangedOfUnreadableDocument(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			database := open(t, config)
			fruits := database.Collection("Fruits")
			apple := write(t, fruits, "apple", 1)
			expectUnreadable := func() {
				t.Helper()
				for _, previous := range []opendivdb.Document{apple, {}} {
					expectRefused(t, config.Path, fruits, "apple", previous, opendivdb.ErrUnreadable)
				}
			}
			damaged(config, "Fruits").Document(t, "apple")
			expectUnreadable()
			closeNow(t, database)

			damaged(config, "Fruits").DataFiles(t)
			database = open(t, config)
			fruits = database.Collection("Fruits")
			_, err := fruits.Document("apple") // From now on, another file takes the writes of the damaged one.
			if !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("Document returned %v, want ErrUnreadable", err)
			}
			expectUnreadable()
		})
	}
}

func TestWriteIfUnchangedWithoutPermission(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	apple := write(t, database.Collection("Fruits"), "apple", 1)
	closeNow(t, database)
	path := filepath.Join(config.Path, "Fruits")
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(path, 0o755)
	if _, err := os.ReadDir(path); err == nil {
		t.Skip("this user can read everything")
	}
	database = open(t, config)
	for _, previous := range []opendivdb.Document{apple, {}} {
		document, err := database.Collection("Fruits").WriteIfUnchanged("apple", previous, 2)
		if !errors.Is(err, fs.ErrPermission) || errors.Is(err, opendivdb.ErrChanged) || errors.Is(err, opendivdb.ErrNotFound) {
			t.Errorf("WriteIfUnchanged returned %+v, %v, want an error about the permission", document, err)
		}
	}
	if err := os.Chmod(path, 0o755); err != nil {
		t.Fatal(err)
	}
	expectDocument(t, openAgain(t, database, config), apple)
}

// Two collections can be the same folder. Then only one of them can be used, or each would replace what the other wrote.
func TestWriteIfUnchangedInLinkedCollection(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	bob := write(t, database.Collection("Users"), "bob", "old")
	closeNow(t, database)
	link(t, "Users", filepath.Join(config.Path, "People"))
	testdamage.List(t, disk.System{}, config.Path, "People", testdamage.InUse)
	database = open(t, config)
	refusals := 0
	for _, name := range []string{"Users", "People"} {
		previous := bob
		previous.Collection = name
		_, err := database.Collection(name).WriteIfUnchanged("bob", previous, "new")
		if errors.Is(err, opendivdb.ErrInUse) && errors.Is(err, opendivdb.ErrUnavailable) {
			refusals++
		} else if err != nil {
			t.Errorf("WriteIfUnchanged in %s: %v", name, err)
		}
	}
	if refusals != 1 {
		t.Errorf("%d of the two collections cannot be used, want 1", refusals)
	}
}

// The volume with the documents may not be connected. That does not mean that a document does not exist.
func TestWriteIfUnchangedWithoutFolder(t *testing.T) {
	parent := t.TempDir()
	config := opendivdb.Config{Path: filepath.Join(parent, "database"), FlushWrites: true}
	database := open(t, config)
	users := database.Collection("Users")
	bob := write(t, users, "bob", 1)
	rename(t, config.Path, filepath.Join(parent, "elsewhere"))
	for _, previous := range []opendivdb.Document{bob, {}} {
		for _, collection := range []string{"Users", "Others"} {
			_, err := database.Collection(collection).WriteIfUnchanged("bob", previous, 2)
			isRight := errors.Is(err, opendivdb.ErrUnavailable)
			if previous.ID != "" && collection == "Others" {
				isRight = errors.Is(err, opendivdb.ErrChanged) // There was never such a collection.
			}
			if !isRight || errors.Is(err, opendivdb.ErrNotFound) {
				t.Errorf("WriteIfUnchanged in %s after %+v returned %v", collection, previous, err)
			}
		}
	}
	if _, err := os.Stat(config.Path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("there is a folder in the place of the database: %v", err)
	}
	if err := database.Close(); !errors.Is(err, opendivdb.ErrUnavailable) {
		t.Errorf("Close returned %v, want ErrUnavailable", err)
	}
	rename(t, filepath.Join(parent, "elsewhere"), config.Path)
	database = open(t, config)
	writeIfUnchanged(t, database.Collection("Users"), "bob", read(t, database.Collection("Users"), "bob"), 3)
}

func TestWriteIfUnchangedInCollectionThatLeadsNowhere(t *testing.T) {
	folder := t.TempDir()
	closeNow(t, open(t, opendivdb.Config{Path: folder}))
	link(t, "nowhere", filepath.Join(folder, "Users"))
	testdamage.List(t, disk.System{}, folder, "Users", testdamage.Begun)
	users := open(t, opendivdb.Config{Path: folder}).Collection("Users")
	expectRefused(t, folder, users, "bob", opendivdb.Document{}, opendivdb.ErrUnavailable)
}

func TestWriteIfUnchangedWithSimilarID(t *testing.T) {
	for _, names := range similarNames {
		folder := t.TempDir()
		database := open(t, opendivdb.Config{Path: folder})
		users := database.Collection("Users")
		first := write(t, users, names[0], "first")
		expectRefused(t, folder, users, names[1], first, opendivdb.ErrChanged)
		second := writeIfUnchanged(t, users, names[1], opendivdb.Document{}, "second")
		expectDocument(t, database, first)
		expectDocument(t, database, second)
	}
}

func TestWriteIfUnchangedRefusesInvalidInput(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	expectRefused(t, folder, database.Collection("Fruits"), "", opendivdb.Document{}, opendivdb.ErrInvalidName)
	for _, name := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b"} {
		expectRefused(t, folder, database.Collection(name), "apple", opendivdb.Document{}, opendivdb.ErrInvalidName)
	}
	if document, err := database.Collection("Fruits").WriteIfUnchanged("apple", opendivdb.Document{}, make(chan int)); err == nil {
		t.Errorf("WriteIfUnchanged saved a channel as %+v", document)
	}
	expectRefused(t, folder, database.Collection("Fruits"), "apple", opendivdb.Document{ID: "apple"}, opendivdb.ErrChanged)
	expectMissing(t, database, "Fruits", "apple")
}
