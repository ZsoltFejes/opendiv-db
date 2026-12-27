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

// On a disk that ignores case both names are one document, on other disks they are two.
func TestNamesThatDifferInCase(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "Apple", "first")
	write(t, database.Collection("Fruits"), "apple", "second")
	write(t, database.Collection("fruits"), "apple", "third")
	for _, names := range [][2]string{{"Fruits", "Apple"}, {"Fruits", "apple"}, {"fruits", "apple"}} {
		got := read(t, database.Collection(names[0]), names[1])
		want := read(t, open(t, config).Collection(names[0]), names[1])
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%v is %+v, but %+v on disk", names, got, want)
		}
	}
}

// On a disk that ignores case the file keeps its first name, while the document gets the ID of the last write.
func TestDocumentsAfterWriteWithOtherCase(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	for _, id := range []string{".Hidden", ".hidden", "Report.tmp", "report.tmp"} {
		write(t, fruits, id, 1)
	}
	documents, err := fruits.Documents()
	if err != nil {
		t.Fatal(err)
	}
	found := ids(documents)
	if !slices.Contains(found, ".hidden") || !slices.Contains(found, "report.tmp") {
		t.Errorf("Documents returned %v, want .hidden and report.tmp in it", found)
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
