package storage

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestMarkIsFlushed(t *testing.T) {
	store := newFlushStore(t, false) // Marks are flushed even if documents are not.
	if err := store.Write("Fruits", "apple", []byte("1")); err != nil {
		t.Fatal(err)
	}
	collection := filepath.Join(store.directory, "Fruits")
	var flushed []string
	record := func(path string) {
		relative, err := filepath.Rel(collection, path)
		if err != nil {
			t.Fatal(err)
		}
		flushed = append(flushed, filepath.ToSlash(relative))
	}
	store.flushMark = func(file *os.File) error {
		if content, err := os.ReadFile(file.Name()); err != nil || string(content) != "a mark" {
			t.Errorf("flushed a file with %q, %v, want the complete mark", content, err)
		}
		record(filepath.Dir(file.Name()))
		return nil
	}
	store.flushFolder = func(folder string) error { record(folder); return nil }
	if err := store.SetMark("Fruits", "a mark"); err != nil {
		t.Fatal(err)
	}
	if want := []string{".opendivdb/mark", ".opendivdb/mark", ".opendivdb", "."}; !slices.Equal(flushed, want) {
		t.Errorf("flushed %v, want the file and then its folders %v", flushed, want)
	}
	if mark, err := store.Mark("Fruits"); err != nil || mark != "a mark" {
		t.Errorf("Mark returned %q, %v", mark, err)
	}

	errFlush := errors.New("the drive does not answer")
	store.flushFolder = func(string) error { return errFlush }
	if err := store.SetMark("Fruits", "a mark"); !errors.Is(err, errFlush) {
		t.Errorf("SetMark returned %v, want the error of the folder's flush", err)
	}
	store.flushMark = func(*os.File) error { return errFlush }
	if err := store.SetMark("Fruits", "another mark"); !errors.Is(err, errFlush) {
		t.Errorf("SetMark returned %v, want the error of the flush", err)
	}
	if mark, err := store.Mark("Fruits"); err != nil || mark != "a mark" {
		t.Errorf("after a failed flush, Mark returned %q, %v", mark, err)
	}
	if entries, err := os.ReadDir(filepath.Join(collection, temporaryFolderName, markFolderName)); err != nil || len(entries) != 1 {
		t.Errorf("files next to the mark: %v, %v", entries, err)
	}
}

func TestMarkDoesNotCreateCollection(t *testing.T) {
	store := newFlushStore(t, false)
	if err := store.SetMark("Fruits", "a mark"); err == nil {
		t.Error("SetMark accepted a missing collection")
	}
	if mark, err := store.Mark("Fruits"); err != nil || mark != "" {
		t.Errorf("Mark of a missing collection returned %q, %v", mark, err)
	}
	if entries, err := os.ReadDir(store.directory); err != nil || len(entries) != 0 {
		t.Errorf("SetMark created %v, %v", entries, err)
	}
	for _, name := range []string{"..", reservedPrefix} {
		if _, err := store.Mark(name); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Mark(%s) returned %v, want ErrInvalidName", name, err)
		}
		if err := store.SetMark(name, "a mark"); !errors.Is(err, ErrInvalidName) {
			t.Errorf("SetMark(%s) returned %v, want ErrInvalidName", name, err)
		}
	}
}

func TestRealFlushIsUsedForMarks(t *testing.T) {
	store, err := New(t.TempDir(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	closed, err := os.Create(filepath.Join(t.TempDir(), "file"))
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.flushMark(closed); !errors.Is(err, os.ErrClosed) {
		t.Errorf("flushing a closed file returned %v, want ErrClosed", err)
	}
}
