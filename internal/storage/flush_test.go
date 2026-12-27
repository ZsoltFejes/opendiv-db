package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
)

func newFlushStore(t *testing.T, flushWrites bool) *Store {
	t.Helper()
	store, err := New(t.TempDir(), encryption.None{}, flushWrites)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func expectContent(t *testing.T, store *Store, want string) {
	t.Helper()
	if got, err := store.Read("Fruits", "apple"); err != nil || string(got) != want {
		t.Errorf("Read returned %q, %v, want %q", got, err, want)
	}
}

// A real flush of a closed file fails, so this shows whether there is one.
func TestFlushFollowsSetting(t *testing.T) {
	for flushWrites, want := range map[bool]error{true: os.ErrClosed, false: nil} {
		store := newFlushStore(t, flushWrites)
		file, err := os.Create(filepath.Join(t.TempDir(), "file"))
		if err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.flush(file); !errors.Is(err, want) {
			t.Errorf("with the setting %t, flushing a closed file returned %v, want %v", flushWrites, err, want)
		}
	}
}

func TestFileIsFlushedBeforeItReplacesTheOldOne(t *testing.T) {
	store := newFlushStore(t, true)
	if err := store.Write("Fruits", "apple", []byte("old")); err != nil {
		t.Fatal(err)
	}
	flushes := 0
	store.flush = func(file *os.File) error {
		flushes++
		if content, err := os.ReadFile(file.Name()); err != nil || string(content) != "new" {
			t.Errorf("flushed a file with %q, %v, want the complete new content", content, err)
		}
		expectContent(t, store, "old")
		return file.Sync()
	}
	if err := store.Write("Fruits", "apple", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if flushes != 1 {
		t.Errorf("Write flushed %d times, want once", flushes)
	}
	expectContent(t, store, "new")
}

func TestFailedFlushKeepsOldDocument(t *testing.T) {
	store := newFlushStore(t, true)
	if err := store.Write("Fruits", "apple", []byte("old")); err != nil {
		t.Fatal(err)
	}
	errFlush := errors.New("the drive does not answer")
	store.flush = func(*os.File) error { return errFlush }
	if err := store.Write("Fruits", "apple", []byte("new")); !errors.Is(err, errFlush) {
		t.Errorf("Write returned %v, want the error of the flush", err)
	}
	expectContent(t, store, "old")
	entries, err := os.ReadDir(filepath.Join(store.directory, "Fruits", temporaryFolderName))
	if err != nil || len(entries) != 0 {
		t.Errorf("temporary files after the failed write: %v, %v", entries, err)
	}
}
