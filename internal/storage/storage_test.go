package storage_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

func newStore(t *testing.T, directory string, cipher storage.Cipher) *storage.Store {
	t.Helper()
	store, err := storage.New(directory, cipher)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return store
}

func newAESGCM(t *testing.T, secret string) *encryption.AESGCM {
	t.Helper()
	cipher, err := encryption.NewAESGCM(secret)
	if err != nil {
		t.Fatal(err)
	}
	return cipher
}

func write(t *testing.T, store *storage.Store, collection, id, content string) {
	t.Helper()
	if err := store.Write(collection, id, []byte(content)); err != nil {
		t.Fatalf("Write(%q, %q): %v", collection, id, err)
	}
}

func files(t *testing.T, directory string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			relative, _ := filepath.Rel(directory, path)
			found = append(found, filepath.ToSlash(relative))
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func TestReadReturnsWrittenContent(t *testing.T) {
	ciphers := map[string]storage.Cipher{"none": encryption.None{}, "AES-GCM": newAESGCM(t, "secret")}
	for name, cipher := range ciphers {
		t.Run(name, func(t *testing.T) {
			store := newStore(t, filepath.Join(t.TempDir(), "new", "database"), cipher)
			write(t, store, "Fruits", "apple", "first")
			write(t, store, "Fruits", "apple", "second")
			content, err := store.Read("Fruits", "apple")
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if string(content) != "second" {
				t.Errorf("Read returned %q, want %q", content, "second")
			}
		})
	}
}

func TestContentIsEncryptedOnDisk(t *testing.T) {
	directory := t.TempDir()
	write(t, newStore(t, directory, newAESGCM(t, "secret")), "Fruits", "apple", "readable text")
	stored, err := os.ReadFile(filepath.Join(directory, "Fruits", "apple"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte("readable")) {
		t.Error("the file contains the plain content")
	}
	if _, err := newStore(t, directory, newAESGCM(t, "wrong")).Read("Fruits", "apple"); !errors.Is(err, storage.ErrUnreadable) {
		t.Errorf("Read with the wrong secret returned %v, want ErrUnreadable", err)
	}
}

func TestWriteLeavesOnlyTheDocument(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "content")
	if got, want := files(t, directory), []string{"Fruits/apple"}; !slices.Equal(got, want) {
		t.Errorf("files on disk: %v, want %v", got, want)
	}
	if err := os.Mkdir(filepath.Join(directory, "Fruits", "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := store.Write("Fruits", "folder", []byte("content")); err == nil {
		t.Error("Write replaced a folder")
	}
	if got, want := files(t, directory), []string{"Fruits/apple"}; !slices.Equal(got, want) {
		t.Errorf("files on disk after a failed write: %v, want %v", got, want)
	}
}

func TestReadNeverSeesPartialContent(t *testing.T) {
	store := newStore(t, t.TempDir(), encryption.None{})
	short, long := bytes.Repeat([]byte("s"), 10), bytes.Repeat([]byte("l"), 200_000)
	write(t, store, "Fruits", "apple", string(short))
	finished := make(chan error, 1)
	go func() {
		var err error
		for number := 0; number < 300 && err == nil; number++ {
			err = store.Write("Fruits", "apple", [][]byte{long, short}[number%2])
		}
		finished <- err
	}()
	for {
		content, err := store.Read("Fruits", "apple")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if !bytes.Equal(content, short) && !bytes.Equal(content, long) {
			t.Fatalf("Read returned %d bytes that were never written", len(content))
		}
		select {
		case err := <-finished:
			if err != nil {
				t.Fatalf("Write: %v", err)
			}
			return
		default:
		}
	}
}

func TestInvalidNames(t *testing.T) {
	parent := t.TempDir()
	store := newStore(t, filepath.Join(parent, "database"), encryption.None{})
	for _, name := range []string{"", ".", "..", "a/b", `a\b`, "../outside"} {
		for _, names := range [][2]string{{name, "id"}, {"Collection", name}} {
			collection, id := names[0], names[1]
			_, readErr := store.Read(collection, id)
			writeErr := store.Write(collection, id, []byte("content"))
			deleteErr := store.Delete(collection, id)
			for operation, err := range map[string]error{"Read": readErr, "Write": writeErr, "Delete": deleteErr} {
				if !errors.Is(err, storage.ErrInvalidName) {
					t.Errorf("%s(%q, %q) returned %v, want ErrInvalidName", operation, collection, id, err)
				}
			}
		}
		if _, err := store.IDs(name); !errors.Is(err, storage.ErrInvalidName) {
			t.Errorf("IDs(%q) returned %v, want ErrInvalidName", name, err)
		}
	}
	for _, reserved := range []string{".opendivdb", ".OpenDivDB"} {
		if err := store.Write(reserved, "id", nil); !errors.Is(err, storage.ErrInvalidName) {
			t.Errorf("Write to %q returned %v, want ErrInvalidName", reserved, err)
		}
	}
	if found := files(t, parent); len(found) != 0 {
		t.Errorf("invalid names created files: %v", found)
	}
}

func TestUnusualNamesAreValid(t *testing.T) {
	store := newStore(t, t.TempDir(), encryption.None{})
	names := []string{"..double", ".hidden", "_logs", "a.b", "report.tmp", "with space", "ékezet"}
	for _, name := range names {
		write(t, store, name, name, name)
		if content, err := store.Read(name, name); err != nil || string(content) != name {
			t.Errorf("Read(%q) returned %q, %v", name, content, err)
		}
	}
	collections, err := store.Collections()
	if err != nil {
		t.Fatalf("Collections: %v", err)
	}
	if !slices.Equal(collections, names) {
		t.Errorf("Collections returned %q, want %q", collections, names)
	}
}

func TestMissingDocuments(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "content")
	folder := filepath.Join(directory, "Fruits", "folder")
	if err := os.Mkdir(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, names := range [][2]string{{"Fruits", "pear"}, {"Missing", "apple"}, {"Fruits", "folder"}} {
		if _, err := store.Read(names[0], names[1]); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("Read(%q, %q) returned %v, want ErrNotFound", names[0], names[1], err)
		}
		if err := store.Delete(names[0], names[1]); err != nil {
			t.Errorf("Delete(%q, %q): %v", names[0], names[1], err)
		}
	}
	if _, err := os.Stat(folder); err != nil {
		t.Errorf("Delete removed a folder: %v", err)
	}
}

func TestDeleteRemovesDocument(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "content")
	if err := store.Delete("Fruits", "apple"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if found := files(t, directory); len(found) != 0 {
		t.Errorf("files left after Delete: %v", found)
	}
}

func TestIDsListsFilesOnly(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	for _, id := range []string{"pear", "apple", "report.tmp"} {
		write(t, store, "Fruits", id, "content")
	}
	if err := os.Mkdir(filepath.Join(directory, "Fruits", "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	ids, err := store.IDs("Fruits")
	if err != nil {
		t.Fatalf("IDs: %v", err)
	}
	if want := []string{"apple", "pear", "report.tmp"}; !slices.Equal(ids, want) {
		t.Errorf("IDs returned %v, want %v", ids, want)
	}
	if ids, err := store.IDs("Missing"); err != nil || len(ids) != 0 {
		t.Errorf("IDs of a missing collection returned %v, %v", ids, err)
	}
}
