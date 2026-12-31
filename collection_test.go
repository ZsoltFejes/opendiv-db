package opendivdb_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
)

type fruit struct {
	Name   string
	Count  int
	Ripe   bool
	Picked time.Time
}

func TestWriteAndRead(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			database := open(t, config)
			fruits := database.Collection("Fruits")
			want := fruit{Name: "Pêar <&>", Count: 3, Ripe: true, Picked: time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC)}
			before := time.Now()
			added, err := fruits.Add(want)
			if err != nil {
				t.Fatalf("Add: %v", err)
			}
			if added.ID == "" || added.Collection != "Fruits" || added.UpdatedAt.Before(before.Add(-time.Second)) || added.UpdatedAt.Location() != time.UTC {
				t.Errorf("Add returned %+v", added)
			}
			documents := map[string]opendivdb.Document{"the open database": read(t, fruits, added.ID)}
			fruits = openAgain(t, database, config).Collection("Fruits")
			documents["the next one"] = read(t, fruits, added.ID)
			for source, document := range documents {
				if !reflect.DeepEqual(document, added) {
					t.Errorf("document from %s is %+v, want %+v", source, document, added)
				}
				var got fruit
				if err := document.DataTo(&got); err != nil {
					t.Fatalf("DataTo: %v", err)
				}
				if got != want {
					t.Errorf("data from %s is %+v, want %+v", source, got, want)
				}
			}
			write(t, fruits, added.ID, 5)
			if got := string(read(t, fruits, added.ID).Data); got != "5" {
				t.Errorf("data after writing again is %s, want 5", got)
			}
		})
	}
}

func TestTimesFromDiskAreInUTC(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	written := write(t, database.Collection("Fruits"), "apple", 1)
	got := read(t, openAgain(t, database, config).Collection("Fruits"), "apple").UpdatedAt
	if got.Location() != time.UTC || !got.Equal(written.UpdatedAt) {
		t.Errorf("UpdatedAt is %v, want %v", got, written.UpdatedAt)
	}
}

func TestFlushedWrites(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			config.FlushWrites = true
			database := open(t, config)
			for _, want := range []string{`"first"`, `"second"`} {
				write(t, database.Collection("Fruits"), "apple", json.RawMessage(want))
				database = openAgain(t, database, config)
				if got := string(read(t, database.Collection("Fruits"), "apple").Data); got != want {
					t.Errorf("the next database has %s, want %s", got, want)
				}
			}
			if err := database.Collection("Fruits").Delete("apple"); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if _, err := openAgain(t, database, config).Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
				t.Errorf("Document after Delete returned %v, want ErrNotFound", err)
			}
		})
	}
}

// A flush can only be seen from outside by the time it takes. Other programs can make everything slower for a while, so the
// three kinds of writes take turns, and the fastest of each kind is compared. Some flushes take less than half as long as others, but a
// write without one is about a hundred times as fast.
func TestFlushedWritesWaitForDrive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	fruits := open(t, opendivdb.Config{FlushWrites: true}).Collection("Fruits")
	const writeOnly, writeAndFlush, flushedWrite = 0, 1, 2
	fastest := [3]time.Duration{time.Hour, time.Hour, time.Hour}
	for range 10 {
		for kind, write := range [3]func() error{
			writeOnly: func() error { return os.WriteFile(path, []byte("content"), 0o644) },
			writeAndFlush: func() error {
				file, err := os.Create(path)
				if err != nil {
					return err
				}
				_, err = file.WriteString("content")
				return errors.Join(err, file.Sync(), file.Close())
			},
			flushedWrite: func() error {
				_, err := fruits.Write("apple", 1)
				return err
			},
		} {
			start := time.Now()
			if err := write(); err != nil {
				t.Fatal(err)
			}
			fastest[kind] = min(fastest[kind], time.Since(start))
		}
	}
	if fastest[writeAndFlush] < 10*fastest[writeOnly] {
		t.Skipf("flushing is too fast here to be noticed: %v instead of %v", fastest[writeAndFlush], fastest[writeOnly])
	}
	if fastest[flushedWrite] < fastest[writeAndFlush]/10 {
		t.Errorf("a write took %v, but flushing alone takes %v", fastest[flushedWrite], fastest[writeAndFlush])
	}
}

func TestReturnedDataIsACopy(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	written := write(t, fruits, "apple", "original")
	copy(written.Data, "changed")
	first := read(t, fruits, "apple")
	copy(first.Data, "changed")
	if got := string(read(t, fruits, "apple").Data); got != `"original"` {
		t.Errorf("changing returned data changed the database: %s", got)
	}
}

func TestWriteRejectsValueWithoutJSON(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	if _, err := fruits.Write("apple", make(chan int)); err == nil {
		t.Error("Write accepted a channel")
	}
	if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
		t.Errorf("Document returned %v, want ErrNotFound", err)
	}
}

func TestLargeEncryptedDocument(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	want := strings.Repeat("large ", 1<<19)
	database := open(t, config)
	write(t, database.Collection("Texts"), "large", want)
	var got string
	if err := read(t, openAgain(t, database, config).Collection("Texts"), "large").DataTo(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Error("large document changed")
	}
}

func TestDelete(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "apple", 1)
	for range 2 {
		if err := fruits.Delete("apple"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
			t.Errorf("Document returned %v, want ErrNotFound", err)
		}
	}
}

func TestMissingCollection(t *testing.T) {
	missing := open(t, opendivdb.Config{}).Collection("Missing")
	if _, err := missing.Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
		t.Errorf("Document returned %v, want ErrNotFound", err)
	}
	if documents, err := missing.Documents(); err != nil || len(documents) != 0 {
		t.Errorf("Documents returned %v, %v", documents, err)
	}
	if documents, err := missing.Where("Count", "==", 1).Documents(); err != nil || len(documents) != 0 {
		t.Errorf("filtered Documents returned %v, %v", documents, err)
	}
	if err := missing.Delete("apple"); err != nil {
		t.Errorf("Delete: %v", err)
	}
}

// similarNames are pairs that some disks take for the same name: they differ in letter case or in how Unicode builds the letters. Other disks
// tell them apart. The database does the same on every disk.
var similarNames = [][2]string{
	{"Apple", "apple"},
	{"k\u00e9k", "ke\u0301k"},
	{"stra\u00dfe", "strasse"},
	{"\u039f\u0394\u039f\u03a3", "\u03bf\u03b4\u03bf\u03c2"},
	{"\u00b5", "\u03bc"},
	{"\u017f", "s"},
	{"\ufb01", "fi"},
	{"\u13a0", "\uab70"}, // the same Cherokee letter in both cases
}

func TestSimilarIDs(t *testing.T) {
	for _, names := range similarNames {
		config := opendivdb.Config{Path: t.TempDir()}
		database := open(t, config)
		first := write(t, database.Collection("Fruits"), names[0], "first")
		if err := database.Collection("Fruits").Delete(names[1]); err != nil {
			t.Fatal(err)
		}
		expectDocument(t, database, first)
		second := write(t, database.Collection("Fruits"), names[1], "second")
		for range 2 {
			expectDocument(t, database, first)
			expectDocument(t, database, second)
			database = openAgain(t, database, config)
		}
		if err := database.Collection("Fruits").Delete(names[1]); err != nil {
			t.Fatal(err)
		}
		expectDocument(t, database, first)
		expectMissing(t, database, "Fruits", names[1])
	}
}

func TestSimilarCollections(t *testing.T) {
	for _, names := range similarNames {
		config := opendivdb.Config{Path: t.TempDir()}
		database := open(t, config)
		first := write(t, database.Collection(names[0]), "apple", "first")
		for range 2 {
			_, err := database.Collection(names[1]).Write("apple", "second")
			var occupied *opendivdb.OccupiedError
			if !errors.Is(err, opendivdb.ErrInvalidName) || !errors.As(err, &occupied) || occupied.Collection != names[0] {
				t.Errorf("Write to %+q next to %+q returned %v, want ErrInvalidName", names[1], names[0], err)
			}
			expectMissing(t, database, names[1], "apple")
			expectDocument(t, database, first)
			database = openAgain(t, database, config)
		}
	}
}

func TestInvalidNames(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	expectInvalid := func(collection, id string) {
		t.Helper()
		selected := database.Collection(collection)
		_, readErr := selected.Document(id)
		_, writeErr := selected.Write(id, 1)
		for operation, err := range map[string]error{"Document": readErr, "Write": writeErr, "Delete": selected.Delete(id)} {
			if !errors.Is(err, opendivdb.ErrInvalidName) {
				t.Errorf("%s of %+q/%+.20q returned %v, want ErrInvalidName", operation, collection, id, err)
			}
		}
	}
	before := contents(t, folder)
	for _, id := range []string{"", "a\xffb", strings.Repeat("a", 1025)} {
		expectInvalid("Fruits", id)
	}
	for _, name := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b", "a\xffb"} {
		expectInvalid(name, "apple")
		if _, err := database.Collection(name).Documents(); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Documents of %+q returned %v, want ErrInvalidName", name, err)
		}
	}
	expectUnchanged(t, folder, before)
}

// An ID is not the name of a file, so it can be any text.
func TestUnusualIDs(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	want := []string{"\x00", " ", ".", "..", "../apple", ".opendivdb", "a/b", `a\b`, "report.tmp", strings.Repeat("\u00e9", 512), "\U0010ffff"}
	for _, id := range want {
		write(t, database.Collection("Fruits"), id, id)
	}
	slices.Sort(want)
	for range 2 {
		documents, err := database.Collection("Fruits").Documents()
		if got := ids(documents); err != nil || !slices.Equal(got, want) {
			t.Errorf("Documents returned %+q, %v, want %+q", got, err, want)
		}
		for _, id := range want {
			var got string
			if err := read(t, database.Collection("Fruits"), id).DataTo(&got); err != nil || got != id {
				t.Errorf("document %+q has %+q, %v", id, got, err)
			}
		}
		database = openAgain(t, database, config)
	}
}

// JSON has no bytes that are not valid UTF-8, but the encoder takes them over from a value that is JSON already.
func TestInvalidUTF8InValue(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	const want = "\"a\ufffd\ufffdb\""
	written := write(t, database.Collection("Fruits"), "raw", json.RawMessage("\"a\xff\xfeb\""))
	write(t, database.Collection("Fruits"), "text", "a\xff\xfeb")
	if string(written.Data) != want {
		t.Errorf("Write returned %+q, want %+q", written.Data, want)
	}
	expectDocument(t, database, written)
	expectDocument(t, openAgain(t, database, config), written)
}

func TestDocumentsReportsUnreadableDocument(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			database := open(t, config)
			fruits := database.Collection("Fruits")
			write(t, fruits, "apple", 1)
			write(t, fruits, "pear", 1)
			damaged(config, "Fruits").Document(t, "pear")
			for range 2 {
				_, err := fruits.Documents()
				if !errors.Is(err, opendivdb.ErrUnreadable) || !strings.Contains(fmt.Sprint(err), "Fruits/pear") {
					t.Errorf("Documents returned %v, want ErrUnreadable for Fruits/pear", err)
				}
				var damage *opendivdb.DamageError
				if _, err := fruits.Document("pear"); !errors.As(err, &damage) || damage.Collection != "Fruits" || damage.ID != "pear" {
					t.Errorf("Document returned %v, want a DamageError for Fruits/pear", err)
				}
				read(t, fruits, "apple")
				database = openAgain(t, database, config)
				fruits = database.Collection("Fruits")
			}
			write(t, fruits, "pear", 2)
			if documents, err := fruits.Documents(); err != nil || len(documents) != 2 {
				t.Errorf("after writing again, Documents returned %v, %v", ids(documents), err)
			}
		})
	}
}

// A document that cannot be read is known again as soon as it is written or deleted, but only the one with exactly this ID.
func TestUnreadableDocumentIsRepaired(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			database := open(t, config)
			fruits := database.Collection("Fruits")
			for _, id := range []string{"Apple", "pear"} {
				write(t, fruits, id, 1)
				damaged(config, "Fruits").Document(t, id)
			}
			remove := func(id string) {
				t.Helper()
				if err := fruits.Delete(id); err != nil {
					t.Fatalf("Delete(%s): %v", id, err)
				}
			}
			remove("apple")
			if _, err := fruits.Document("Apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("after Delete(apple), Document(Apple) returned %v, want ErrUnreadable", err)
			}
			remove("Apple")
			expectMissing(t, database, "Fruits", "Apple")
			expectDocument(t, database, write(t, fruits, "pear", 1))
		})
	}
}

// Nobody knows which documents the damaged file had.
func TestDamagedFile(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			create(t, config)
			damaged(config, "Fruits").DataFiles(t)
			database := open(t, config)
			fruits := database.Collection("Fruits")
			write(t, fruits, "pear", 1)
			for range 2 {
				read(t, fruits, "pear")
				var damage *opendivdb.DamageError
				for _, id := range []string{"apple", "never written"} {
					_, err := fruits.Document(id)
					if !errors.As(err, &damage) || !errors.Is(err, opendivdb.ErrUnreadable) || errors.Is(err, opendivdb.ErrNotFound) {
						t.Fatalf("Document(%s) returned %v, want a DamageError", id, err)
					}
					if hash := part.Hash(id); damage.Collection != "Fruits" || damage.ID != "" || damage.First > hash || damage.Last < hash {
						t.Errorf("the damage is %+v, and the document is not in it", damage)
					}
				}
				if documents, err := fruits.Documents(); !errors.Is(err, opendivdb.ErrUnreadable) {
					t.Errorf("Documents returned %v, %v, want ErrUnreadable", ids(documents), err)
				}
				database = openAgain(t, database, config)
				fruits = database.Collection("Fruits")
			}
			// What is deleted or written after the damage is known again.
			if err := fruits.Delete("never written"); err != nil {
				t.Errorf("Delete: %v", err)
			}
			apple := write(t, fruits, "apple", 2)
			for range 2 {
				expectMissing(t, database, "Fruits", "never written")
				expectDocument(t, database, apple)
				database = openAgain(t, database, config)
			}
		})
	}
}

// useMemory lets a database with a MemoryLimit of 1 forget what it knows about the files of all other collections.
func useMemory(t testing.TB, database *opendivdb.Database) {
	t.Helper()
	others := database.Collection("Others")
	write(t, others, "other", 1)
	read(t, others, "other")
}

func TestDeletedDocumentDoesNotComeBack(t *testing.T) {
	database := open(t, opendivdb.Config{MemoryLimit: 1})
	fruits := database.Collection("Fruits")
	for range 500 {
		write(t, fruits, "apple", 1)
		useMemory(t, database) // So the readers have to find the apple in the file.
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				if _, err := fruits.Document("apple"); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
					t.Errorf("Document: %v", err)
				}
			})
		}
		workers.Go(func() {
			if err := fruits.Delete("apple"); err != nil {
				t.Errorf("Delete: %v", err)
			}
		})
		workers.Wait()
		if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
			t.Fatalf("Document after Delete returned %v, want ErrNotFound", err)
		}
	}
}

func TestReplacedDocumentDoesNotComeBack(t *testing.T) {
	database := open(t, opendivdb.Config{MemoryLimit: 1})
	fruits := database.Collection("Fruits")
	for round := range 500 {
		useMemory(t, database) // So the readers have to find the apple in the file.
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				if _, err := fruits.Document("apple"); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
					t.Errorf("Document: %v", err)
				}
			})
		}
		var written opendivdb.Document
		workers.Go(func() {
			var err error
			if written, err = fruits.Write("apple", round); err != nil {
				t.Errorf("Write: %v", err)
			}
		})
		workers.Wait()
		expectDocument(t, database, written)
		if t.Failed() {
			t.Fatalf("in round %d", round)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.MemoryLimit = 1
			fruits := open(t, config).Collection("Fruits")
			var workers sync.WaitGroup
			for worker := range 8 {
				workers.Go(func() {
					for number := range 100 {
						id := fmt.Sprint((worker + number) % 6)
						if _, err := fruits.Write(id, map[string]int{"Number": number}); err != nil {
							t.Errorf("Write: %v", err)
						}
						if _, err := fruits.Document(id); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
							t.Errorf("Document: %v", err)
						}
						if _, err := fruits.Where("Number", ">", 50).Documents(); err != nil {
							t.Errorf("Documents: %v", err)
						}
						if err := fruits.Delete(fmt.Sprint(number % 6)); err != nil {
							t.Errorf("Delete: %v", err)
						}
					}
				})
			}
			workers.Wait()
		})
	}
}

func TestUpdatedAtNeverGoesBackwards(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	for range 500 {
		var writers sync.WaitGroup
		written := make([]opendivdb.Document, 8)
		for writer := range written {
			writers.Go(func() {
				document, err := fruits.Write("apple", writer)
				if err != nil {
					t.Errorf("Write: %v", err)
				}
				written[writer] = document
			})
		}
		writers.Wait()
		stored := read(t, fruits, "apple")
		for _, document := range written {
			if document.UpdatedAt.After(stored.UpdatedAt) {
				t.Fatalf("the stored document is from %v and replaced one from %v", stored.UpdatedAt, document.UpdatedAt)
			}
		}
	}
}

func TestReadersNeverGoBackwards(t *testing.T) {
	database := open(t, opendivdb.Config{MemoryLimit: 1})
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 0)
	const last = 500
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for previous := 0; previous < last; {
				document, err := fruits.Document("apple")
				if err != nil {
					t.Errorf("Document: %v", err)
					return
				}
				var number int
				if err := document.DataTo(&number); err != nil || number < previous {
					t.Errorf("read %d (%v) after %d", number, err, previous)
					return
				}
				previous = number
			}
		})
	}
	for number := range last {
		write(t, fruits, "apple", number+1)
		useMemory(t, database) // So the next reader has to find the apple in the file.
	}
	workers.Wait()
}
