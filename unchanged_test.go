package opendivdb_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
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

// With a cache of one document, writing the pear pushes the apple out, so that the previous version comes from the file.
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
		"Stored": func(t *testing.T, fruits *opendivdb.Collection, _ opendivdb.Document) opendivdb.Document {
			document, err := fruits.Stored("apple")
			if err != nil {
				t.Fatalf("Stored: %v", err)
			}
			return document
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
		for limitName, limit := range map[string]int{"default cache": 0, "cache of one document": 1} {
			for source, previousFrom := range sources {
				t.Run(name+"/"+limitName+"/"+source, func(t *testing.T) {
					config.Path, config.CacheLimit = t.TempDir(), limit
					fruits := open(t, config).Collection("Fruits")
					written := writeIfUnchanged(t, fruits, "apple", opendivdb.Document{}, fruit{Name: "<Apple> & \u2028", Picked: picked})
					write(t, fruits, "pear", fruit{Name: "Pear"})
					previous := previousFrom(t, fruits, written)
					saved := writeIfUnchanged(t, fruits, "apple", previous, "new")
					if saved.ID != "apple" || saved.Collection != "Fruits" || string(saved.Data) != `"new"` {
						t.Errorf("WriteIfUnchanged returned %+v", saved)
					}
					expectDocument(t, open(t, opendivdb.Config{Path: config.Path, EncryptionKey: config.EncryptionKey, Salt: config.Salt}), saved)
					writeIfUnchanged(t, fruits, "apple", saved, "newer")
					expectRefused(t, config.Path, fruits, "apple", saved, opendivdb.ErrChanged)
				})
			}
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
	for name, limit := range map[string]int{"default cache": 0, "cache of one document": 1} {
		t.Run(name, func(t *testing.T) {
			numbers := open(t, opendivdb.Config{CacheLimit: limit}).Collection("Numbers")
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
					if _, err := numbers.Write("other", total); err != nil { // Uses the cache too.
						return err
					}
					if _, err := numbers.WriteIfUnchanged("total", document, total+1); !errors.Is(err, opendivdb.ErrChanged) {
						return err
					}
				}
			}
			var workers sync.WaitGroup
			for range 20 {
				workers.Go(func() {
					for range 50 {
						if err := addOne(); err != nil {
							t.Errorf("adding 1: %v", err)
							return
						}
					}
				})
			}
			workers.Wait()
			if total := string(read(t, numbers, "total").Data); total != "1000" {
				t.Errorf("the total is %s, want 1000", total)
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

func TestWriteIfUnchangedOfUnreadableDocument(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			fruits := open(t, config).Collection("Fruits")
			apple := write(t, fruits, "apple", 1)
			write(t, fruits, "pear", 1)
			pear, err := os.ReadFile(filepath.Join(config.Path, "Fruits", "pear"))
			if err != nil {
				t.Fatal(err)
			}
			for _, content := range []string{"damaged", "", string(pear)} {
				writeFile(t, content, config.Path, "Fruits", "apple")
				for _, previous := range []opendivdb.Document{apple, {}} {
					expectRefused(t, config.Path, fruits, "apple", previous, opendivdb.ErrUnreadable)
				}
			}
		})
	}
}

func TestWriteIfUnchangedWithoutPermission(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	fruits := open(t, config).Collection("Fruits")
	apple := write(t, fruits, "apple", 1)
	path := filepath.Join(config.Path, "Fruits", "apple")
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(path); err == nil {
		t.Skip("this user can read everything")
	}
	for _, previous := range []opendivdb.Document{apple, {}} {
		if document, err := fruits.WriteIfUnchanged("apple", previous, 2); !errors.Is(err, fs.ErrPermission) {
			t.Errorf("WriteIfUnchanged returned %+v, %v, want an error about the permission", document, err)
		}
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	expectDocument(t, open(t, config), apple)
}

// Reading finds no document in these places, but there is something that must not be replaced.
func TestWriteIfUnchangedWhenPlaceIsTaken(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	fruits := database.Collection("Fruits")
	writeFile(t, "", folder, "Fruits", "folder", "a file")
	link(t, "folder", filepath.Join(folder, "Fruits", "link to a folder"))
	link(t, "nowhere", filepath.Join(folder, "Fruits", "link to nowhere"))
	for _, id := range []string{"folder", "link to a folder", "link to nowhere"} {
		expectMissing(t, database, "Fruits", id)
		expectRefused(t, folder, fruits, id, opendivdb.Document{}, opendivdb.ErrUnreadable)
	}
}

// Two collections can be the same folder. What was written through one of them must not be replaced unseen through the other,
// and reading again must return it.
func TestWriteIfUnchangedInLinkedCollection(t *testing.T) {
	for name, limit := range map[string]int{"default cache": 0, "cache of one document": 1} {
		t.Run(name, func(t *testing.T) {
			folder := t.TempDir()
			database := open(t, opendivdb.Config{Path: folder, CacheLimit: limit})
			users, people := database.Collection("Users"), database.Collection("People")
			old := write(t, users, "bob", "old")
			link(t, "Users", filepath.Join(folder, "People"))

			write(t, people, "bob", "unseen")
			expectRefused(t, folder, users, "bob", old, opendivdb.ErrChanged)
			found := read(t, users, "bob")
			if string(found.Data) != `"unseen"` {
				t.Fatalf("reading again returned %s, want what was written through the link", found.Data)
			}
			saved := writeIfUnchanged(t, users, "bob", found, "seen")
			expectDocument(t, open(t, opendivdb.Config{Path: folder}), saved)

			if err := people.Delete("bob"); err != nil {
				t.Fatal(err)
			}
			expectRefused(t, folder, users, "bob", saved, opendivdb.ErrChanged)
			expectMissing(t, database, "Users", "bob")
			writeIfUnchanged(t, users, "bob", opendivdb.Document{}, "created again")

			writeFile(t, "damaged", folder, "Users", "bob")
			expectRefused(t, folder, users, "bob", opendivdb.Document{}, opendivdb.ErrUnreadable)
			if document, err := users.Document("bob"); !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("Document returned %+v, %v, want ErrUnreadable", document, err)
			}
		})
	}
}

// The volume with the documents may not be connected. That does not mean that a document does not exist.
func TestWriteIfUnchangedWithoutFolder(t *testing.T) {
	parent := t.TempDir()
	folder := filepath.Join(parent, "database")
	users := open(t, opendivdb.Config{Path: folder}).Collection("Users")
	bob := write(t, users, "bob", 1)
	rename(t, folder, filepath.Join(parent, "elsewhere"))
	for _, previous := range []opendivdb.Document{bob, {}} {
		expectRefused(t, parent, users, "bob", previous, fs.ErrNotExist)
		if _, err := users.WriteIfUnchanged("bob", previous, 2); errors.Is(err, opendivdb.ErrNotFound) || errors.Is(err, opendivdb.ErrChanged) {
			t.Errorf("WriteIfUnchanged returned %v, which says something about the document", err)
		}
	}
	rename(t, filepath.Join(parent, "elsewhere"), folder)
	writeIfUnchanged(t, users, "bob", bob, 2)
}

func TestWriteIfUnchangedInCollectionThatLeadsNowhere(t *testing.T) {
	folder := t.TempDir()
	users := open(t, opendivdb.Config{Path: folder}).Collection("Users")
	link(t, "nowhere", filepath.Join(folder, "Users"))
	expectRefused(t, folder, users, "bob", opendivdb.Document{}, fs.ErrExist)
}

// Some disks have one file for both names and others have two. An unseen document must not be replaced on any of them.
func TestWriteIfUnchangedWithSimilarID(t *testing.T) {
	for disk, parent := range testFolders(t) {
		for _, limit := range []int{0, 1} {
			for _, names := range similarNames {
				t.Run(fmt.Sprintf("%s/cache limit %d/%+q", disk, limit, names), func(t *testing.T) {
					folder, err := os.MkdirTemp(parent, "database")
					if err != nil {
						t.Fatal(err)
					}
					database := open(t, opendivdb.Config{Path: folder, CacheLimit: limit})
					users := database.Collection("Users")
					first := write(t, users, names[0], "first")
					write(t, users, "somebody else", 1) // With a cache of one document, the first one is not in memory any more.
					found, err := users.Document(names[1])
					if errors.Is(err, opendivdb.ErrNotFound) {
						expectRefused(t, folder, users, names[1], first, opendivdb.ErrChanged)
						second := writeIfUnchanged(t, users, names[1], opendivdb.Document{}, "second")
						expectDocument(t, database, first)
						expectDocument(t, database, second)
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					expectRefused(t, folder, users, names[1], opendivdb.Document{}, opendivdb.ErrChanged)
					expectDocument(t, database, first)
					// Who read the document under the other name has seen it, and can replace it like Write does.
					second := writeIfUnchanged(t, users, names[1], found, "second")
					expectDocument(t, database, second)
					expectRefused(t, folder, users, names[0], first, opendivdb.ErrChanged)
					expectRefused(t, folder, users, names[0], opendivdb.Document{}, opendivdb.ErrChanged)
				})
			}
		}
	}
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

func TestWriteIfUnchangedRefusesInvalidInput(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	for _, name := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b"} {
		expectRefused(t, folder, database.Collection("Fruits"), name, opendivdb.Document{}, opendivdb.ErrInvalidName)
		expectRefused(t, folder, database.Collection(name), "apple", opendivdb.Document{}, opendivdb.ErrInvalidName)
	}
	if document, err := database.Collection("Fruits").WriteIfUnchanged("apple", opendivdb.Document{}, make(chan int)); err == nil {
		t.Errorf("WriteIfUnchanged saved a channel as %+v", document)
	}
	expectMissing(t, database, "Fruits", "apple")
}
