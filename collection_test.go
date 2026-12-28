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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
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
			fruits := open(t, config).Collection("Fruits")
			want := fruit{Name: "Pêar <&>", Count: 3, Ripe: true, Picked: time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC)}
			before := time.Now()
			added, err := fruits.Add(want)
			if err != nil {
				t.Fatalf("Add: %v", err)
			}
			if added.ID == "" || added.Collection != "Fruits" || added.UpdatedAt.Before(before.Add(-time.Second)) || added.UpdatedAt.Location() != time.UTC {
				t.Errorf("Add returned %+v", added)
			}
			fromCache := read(t, fruits, added.ID)
			fromDisk := read(t, open(t, config).Collection("Fruits"), added.ID)
			for source, document := range map[string]opendivdb.Document{"cache": fromCache, "disk": fromDisk} {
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

func TestFlushedWrites(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			config.FlushWrites = true
			fruits := open(t, config).Collection("Fruits")
			for _, want := range []string{`"first"`, `"second"`} {
				write(t, fruits, "apple", json.RawMessage(want))
				if got := string(read(t, open(t, config).Collection("Fruits"), "apple").Data); got != want {
					t.Errorf("the file contains %s, want %s", got, want)
				}
			}
			if err := fruits.Delete("apple"); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if _, err := open(t, config).Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
				t.Errorf("Document after Delete returned %v, want ErrNotFound", err)
			}
		})
	}
}

// A flush can only be seen from outside by the time it takes. Other programs can make everything slower for a while, so the
// three kinds of writes take turns, and the fastest of each kind is compared.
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
	if fastest[flushedWrite] < fastest[writeAndFlush]/2 {
		t.Errorf("a write took %v, but flushing alone takes %v", fastest[flushedWrite], fastest[writeAndFlush])
	}
}

func TestStoredFileFormat(t *testing.T) {
	directory := t.TempDir()
	write(t, open(t, opendivdb.Config{Path: directory}).Collection("Fruits"), "apple", map[string]int{"Count": 3})
	content, err := os.ReadFile(filepath.Join(directory, "Fruits", "apple"))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(content, &fields); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if want := []string{"Collection", "Data", "ID", "Updated_at"}; !slices.Equal(keys, want) {
		t.Errorf("stored keys are %v, want %v", keys, want)
	}
	if !strings.Contains(string(content), "\n\t\"ID\": \"apple\"") {
		t.Errorf("stored document is not indented:\n%s", content)
	}
}

func TestTimesFromDiskAreInUTC(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	writeFile(t, `{"ID":"apple","Updated_at":"2024-05-01T12:00:00+02:00","Data":1}`, config.Path, "Fruits", "apple")
	got := read(t, open(t, config).Collection("Fruits"), "apple").UpdatedAt
	if want := time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC); got != want {
		t.Errorf("UpdatedAt is %v, want %v", got, want)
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
	write(t, open(t, config).Collection("Texts"), "large", want)
	var got string
	if err := read(t, open(t, config).Collection("Texts"), "large").DataTo(&got); err != nil {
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

func TestInvalidNames(t *testing.T) {
	database := open(t, opendivdb.Config{})
	for _, name := range []string{"", ".", "..", "a/b", `a\b`} {
		_, idErr := database.Collection("Fruits").Write(name, 1)
		_, collectionErr := database.Collection(name).Write("apple", 1)
		_, listErr := database.Collection(name).Documents()
		for operation, err := range map[string]error{"writing the ID": idErr, "writing to the collection": collectionErr, "listing the collection": listErr} {
			if !errors.Is(err, opendivdb.ErrInvalidName) {
				t.Errorf("%s %q returned %v, want ErrInvalidName", operation, name, err)
			}
		}
	}
}

func TestDocumentsSkipsOtherFiles(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	fruits := open(t, config).Collection("Fruits")
	for _, id := range []string{"pear", "apple", ".hidden", "report.tmp"} {
		write(t, fruits, id, 1)
	}
	apple, err := os.ReadFile(filepath.Join(config.Path, "Fruits", "apple"))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, string(apple), config.Path, "Fruits", "apple.tmp")
	writeFile(t, "half a docu", config.Path, "Fruits", "pear.tmp")
	writeFile(t, "\x00\x01", config.Path, "Fruits", ".DS_Store")
	writeFile(t, "1", config.Path, "Fruits", "folder", "file")
	documents, err := fruits.Documents()
	if err != nil {
		t.Fatalf("Documents: %v", err)
	}
	if got, want := ids(documents), []string{".hidden", "apple", "pear", "report.tmp"}; !slices.Equal(got, want) {
		t.Errorf("Documents returned %v, want %v", got, want)
	}
}

func TestDocumentsReportsUnreadableDocument(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	fruits := open(t, config).Collection("Fruits")
	write(t, fruits, "apple", 1)
	for name, content := range map[string]string{"text": "not JSON", "number": "5", "another object": `{"a":1}`, "no data": `{"ID":"pear"}`, "nothing": ""} {
		writeFile(t, content, config.Path, "Fruits", "pear")
		_, err := fruits.Documents()
		if !errors.Is(err, opendivdb.ErrUnreadable) || !strings.Contains(fmt.Sprint(err), "Fruits/pear") {
			t.Errorf("Documents with a file containing %s returned %v, want ErrUnreadable for Fruits/pear", name, err)
		}
	}
}

// similarNames are pairs that some disks store in the same file: they differ in letter case or in how Unicode builds the
// letters. Other disks store two files. The database must agree with the disk in both cases.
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
		fruits := open(t, config).Collection("Fruits")
		write(t, fruits, names[0], "first")
		write(t, fruits, names[1], "second")
		compareWithDisk(t, config, fruits, names)
		if err := fruits.Delete(names[1]); err != nil {
			t.Fatal(err)
		}
		compareWithDisk(t, config, fruits, names)
	}
}

func compareWithDisk(t *testing.T, config opendivdb.Config, collection *opendivdb.Collection, names [2]string) {
	t.Helper()
	for _, name := range names {
		got, gotErr := collection.Document(name)
		want, wantErr := open(t, config).Collection("Fruits").Document(name)
		if !reflect.DeepEqual(got, want) || errors.Is(gotErr, opendivdb.ErrNotFound) != errors.Is(wantErr, opendivdb.ErrNotFound) {
			t.Errorf("%+q is %s (%v), but %s (%v) on disk", name, got.Data, gotErr, want.Data, wantErr)
		}
	}
}

func TestSimilarCollections(t *testing.T) {
	for _, names := range similarNames {
		config := opendivdb.Config{Path: t.TempDir()}
		database := open(t, config)
		write(t, database.Collection(names[0]), "apple", "first")
		write(t, database.Collection(names[1]), "apple", "second")
		got := read(t, database.Collection(names[0]), "apple")
		want := read(t, open(t, config).Collection(names[0]), "apple")
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%+q is %+v, but %+v on disk", names[0], got, want)
		}
	}
}

// If both names are one file, it keeps its first name, while the document gets the ID of the last write.
func TestDocumentsAfterWriteWithSimilarID(t *testing.T) {
	for _, names := range similarNames {
		for _, pattern := range []string{"%s", ".%s", "%s.tmp"} {
			fruits := open(t, opendivdb.Config{}).Collection("Fruits")
			last := fmt.Sprintf(pattern, names[1])
			write(t, fruits, fmt.Sprintf(pattern, names[0]), 1)
			write(t, fruits, last, 1)
			documents, err := fruits.Documents()
			if err != nil {
				t.Fatal(err)
			}
			if found := ids(documents); !slices.Contains(found, last) {
				t.Errorf("Documents returned %+q, want %+q in it", found, last)
			}
		}
	}
}

func TestFileOfAnotherDocument(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.Path = t.TempDir()
			users := open(t, config).Collection("Users")
			write(t, users, "guest", "guest")
			guest, err := os.ReadFile(filepath.Join(config.Path, "Users", "guest"))
			if err != nil {
				t.Fatal(err)
			}
			writeFile(t, string(guest), config.Path, "Users", "admin")
			if document, err := users.Document("admin"); !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("Document returned %+v, %v, want ErrUnreadable", document, err)
			}
			if documents, err := users.Documents(); !errors.Is(err, opendivdb.ErrUnreadable) {
				t.Errorf("Documents returned %v, %v, want ErrUnreadable", ids(documents), err)
			}
		})
	}
}

func TestConcurrentUse(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			config.CacheLimit = 3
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
	fruits := open(t, opendivdb.Config{CacheLimit: 1}).Collection("Fruits")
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
		// Pushes the apple out of the cache, so that the next read uses the disk.
		write(t, fruits, "pear", number)
	}
	workers.Wait()
}
