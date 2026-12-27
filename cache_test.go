package opendivdb_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// changeOnDisk replaces the data "memory" of a document with "disk", so that a test can see where a document comes from.
func changeOnDisk(t *testing.T, config opendivdb.Config, id string) {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(config.Path, "Fruits", id))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, strings.Replace(string(content), `"memory"`, `"disk"`, 1), config.Path, "Fruits", id)
}

func expectSource(t *testing.T, fruits *opendivdb.Collection, id, want string) {
	t.Helper()
	var got string
	if err := read(t, fruits, id).DataTo(&got); err != nil || got != want {
		t.Errorf("document %s came from %s (%v), want %s", id, got, err, want)
	}
}

func TestCacheTimeout(t *testing.T) {
	for configured, effective := range map[time.Duration]time.Duration{0: 5 * time.Minute, 10 * time.Second: 10 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			config := opendivdb.Config{Path: t.TempDir(), CacheTimeout: configured}
			fruits := open(t, config).Collection("Fruits")
			write(t, fruits, "apple", "memory")
			changeOnDisk(t, config, "apple")
			time.Sleep(effective - time.Second)
			expectSource(t, fruits, "apple", "memory")
			time.Sleep(effective)
			expectSource(t, fruits, "apple", "disk")
		})
	}
}

func TestCacheLimit(t *testing.T) {
	for configured, effective := range map[int]int{0: 1000, 2: 2} {
		config := opendivdb.Config{Path: t.TempDir(), CacheLimit: configured}
		fruits := open(t, config).Collection("Fruits")
		for number := range effective + 1 {
			write(t, fruits, fmt.Sprint(number), "memory")
		}
		changeOnDisk(t, config, "0")
		changeOnDisk(t, config, "1")
		expectSource(t, fruits, "1", "memory")
		expectSource(t, fruits, "0", "disk")
	}
}

func TestFailedWriteChangesNothing(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write everywhere")
	}
	config := opendivdb.Config{Path: t.TempDir()}
	fruits := open(t, config).Collection("Fruits")
	write(t, fruits, "apple", "old")
	temporaryFolder := filepath.Join(config.Path, "Fruits", ".opendivdb")
	if err := os.Chmod(temporaryFolder, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(temporaryFolder, 0o755)
	if _, err := fruits.Write("apple", "new"); err == nil {
		t.Fatal("Write succeeded without permission")
	}
	expectSource(t, fruits, "apple", "old")
	expectSource(t, open(t, config).Collection("Fruits"), "apple", "old")
}

func TestDeletedDocumentDoesNotComeBack(t *testing.T) {
	fruits := open(t, opendivdb.Config{CacheLimit: 1}).Collection("Fruits")
	for range 500 {
		write(t, fruits, "apple", 1)
		write(t, fruits, "pear", 1) // Pushes the apple out of the cache, so that the readers use the disk.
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
