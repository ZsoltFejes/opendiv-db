package storage_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

func newStore(t *testing.T, directory string, cipher storage.Cipher) *storage.Store {
	t.Helper()
	store, err := storage.New(directory, cipher, false)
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
	if err := os.Mkdir(filepath.Join(parent, "database", "Collection"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", ".", "..", "a/b", `a\b`, "../outside", "a\x00b", strings.Repeat("a", 300)} {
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
		if err := store.Write("Collection", reserved, nil); !errors.Is(err, storage.ErrInvalidName) {
			t.Errorf("Write of %q returned %v, want ErrInvalidName", reserved, err)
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

func TestCheckFree(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "database")
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "1")
	if err := os.Mkdir(filepath.Join(directory, "Fruits", "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	expected := map[string]error{"Fruits/pear": nil, "Vegetables/leek": nil, "Fruits/apple": storage.ErrUnreadable, "Fruits/folder": storage.ErrUnreadable}
	if err := os.Symlink("nowhere", filepath.Join(directory, "Fruits", "link")); err == nil { // Some systems have no links.
		expected["Fruits/link"] = storage.ErrUnreadable
	}
	for name, want := range expected {
		collection, id, _ := strings.Cut(name, "/")
		if err := store.CheckFree(collection, id); !errors.Is(err, want) {
			t.Errorf("CheckFree(%s) returned %v, want %v", name, err, want)
		}
	}
	if err := os.RemoveAll(directory); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckFree("Fruits", "pear"); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, storage.ErrNotFound) {
		t.Errorf("CheckFree without the folder of the database returned %v, want an error about the folder", err)
	}
}

func TestCollectionNameOfAFile(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	if err := os.WriteFile(filepath.Join(directory, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read("file", "apple"); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("Read returned %v, want ErrNotFound", err)
	}
	if err := store.Delete("file", "apple"); err != nil {
		t.Errorf("Delete: %v", err)
	}
	if ids, err := store.IDs("file"); err != nil || len(ids) != 0 {
		t.Errorf("IDs returned %v, %v", ids, err)
	}
}

// The temporary file must be on the same volume as the document, and a collection can be a link to another volume.
func TestLinkedCollection(t *testing.T) {
	directory, elsewhere := t.TempDir(), t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(directory, "Fruits")); err != nil {
		t.Skip(err)
	}
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "content")
	if collections, err := store.Collections(); err != nil || !slices.Equal(collections, []string{"Fruits"}) {
		t.Errorf("Collections returned %v, %v, want Fruits", collections, err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("Write created %v outside the collection", entries)
	}
}

func TestNewRemovesUnfinishedWrites(t *testing.T) {
	directory := t.TempDir()
	write(t, newStore(t, directory, encryption.None{}), "Fruits", "apple", "content")
	for name, age := range map[string]time.Duration{"old": 2 * time.Hour, "recent": time.Minute} {
		leftover := filepath.Join(directory, "Fruits", ".opendivdb", name)
		changed := time.Now().Add(-age)
		if err := errors.Join(os.WriteFile(leftover, []byte("half a docu"), 0o644), os.Chtimes(leftover, changed, changed)); err != nil {
			t.Fatal(err)
		}
	}
	newStore(t, directory, encryption.None{})
	// The recent one can belong to a program that is still running.
	if got, want := files(t, directory), []string{"Fruits/.opendivdb/recent", "Fruits/apple"}; !slices.Equal(got, want) {
		t.Errorf("files after opening again: %v, want %v", got, want)
	}
}

func TestNewKeepsFileWithReservedName(t *testing.T) {
	directory := t.TempDir()
	document := filepath.Join(directory, "Fruits", ".opendivdb")
	old := time.Now().Add(-24 * time.Hour)
	if err := errors.Join(os.Mkdir(filepath.Dir(document), 0o755), os.WriteFile(document, []byte("content"), 0o644), os.Chtimes(document, old, old)); err != nil {
		t.Fatal(err)
	}
	newStore(t, directory, encryption.None{})
	if got, want := files(t, directory), []string{"Fruits/.opendivdb"}; !slices.Equal(got, want) {
		t.Errorf("files after opening: %v, want %v", got, want)
	}
}

func TestNewDoesNotDisturbRunningWrites(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for range 500 {
			if _, err := storage.New(directory, encryption.None{}, false); err != nil {
				t.Errorf("New: %v", err)
			}
		}
	}()
	for running := true; running; {
		write(t, store, "Fruits", "apple", "content")
		select {
		case <-finished:
			running = false
		default:
		}
	}
}

// A disk may refuse such names, and then the error must say what is wrong.
func TestNameWithInvalidUTF8(t *testing.T) {
	store := newStore(t, t.TempDir(), encryption.None{})
	if err := store.Write("Fruits", "a\xffb", nil); err != nil && !errors.Is(err, storage.ErrInvalidName) {
		t.Errorf("Write returned %v, want nil or ErrInvalidName", err)
	}
}

func TestStoreKeepsItsFolder(t *testing.T) {
	start := t.TempDir()
	t.Chdir(start)
	store := newStore(t, "database", encryption.None{})
	t.Chdir(t.TempDir())
	write(t, store, "Fruits", "apple", "content")
	if got, want := files(t, start), []string{"database/Fruits/apple"}; !slices.Equal(got, want) {
		t.Errorf("files in the first folder: %v, want %v", got, want)
	}
}

func TestPermissions(t *testing.T) {
	directory := t.TempDir()
	write(t, newStore(t, filepath.Join(directory, "database"), encryption.None{}), "Fruits", "apple", "content")
	// Created the same way, so that the umask of the computer applies to both.
	expectedFolder, expectedFile := filepath.Join(directory, "folder"), filepath.Join(directory, "file")
	if err := errors.Join(os.Mkdir(expectedFolder, 0o755), os.WriteFile(expectedFile, nil, 0o644)); err != nil {
		t.Fatal(err)
	}
	for path, expected := range map[string]string{"database": expectedFolder, "database/Fruits": expectedFolder, "database/Fruits/apple": expectedFile} {
		got, gotErr := os.Stat(filepath.Join(directory, path))
		want, wantErr := os.Stat(expected)
		if err := errors.Join(gotErr, wantErr); err != nil {
			t.Fatal(err)
		}
		if got.Mode() != want.Mode() {
			t.Errorf("%s has mode %v, want %v", path, got.Mode(), want.Mode())
		}
	}
}

func TestErrorsNameTheDocument(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write everywhere")
	}
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "content")
	temporaryFolder := filepath.Join(directory, "Fruits", ".opendivdb")
	if err := os.Chmod(temporaryFolder, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(temporaryFolder, 0o755)
	if err := store.Write("Fruits", "apple", nil); err == nil || !strings.Contains(err.Error(), "Fruits/apple") {
		t.Errorf("Write returned %v, want an error that names Fruits/apple", err)
	}
	if _, err := store.Read("Fruits", "pear"); err == nil || !strings.Contains(err.Error(), "Fruits/pear") {
		t.Errorf("Read returned %v, want an error that names Fruits/pear", err)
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

func TestFolderName(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	write(t, store, "Fruits", "apple", "1")
	if err := os.Symlink(filepath.Join(directory, "Fruits"), filepath.Join(directory, "Berries")); err != nil {
		t.Skipf("this system has no links: %v", err)
	}
	want := map[string]string{"Fruits": "Fruits", "Berries": "Berries", "Vegetables": "Vegetables", "fruits": "fruits"}
	if _, err := os.Stat(filepath.Join(directory, "fruits")); err == nil {
		want["fruits"], want["berries"] = "Fruits", "Berries" // This disk ignores case.
	}
	for collection, folder := range want {
		if got, err := store.FolderName(collection); err != nil || got != folder {
			t.Errorf("FolderName(%q) returned %q, %v, want %q", collection, got, err, folder)
		}
	}
	if _, err := store.FolderName(".."); !errors.Is(err, storage.ErrInvalidName) {
		t.Errorf("FolderName(..) returned %v, want ErrInvalidName", err)
	}
}
