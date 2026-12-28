package opendivdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// fileNames collects what All or AllAfter returns: the names of the files, those of unreadable ones with a question mark.
func fileNames(t testing.TB, documents func(yield func(opendivdb.StoredDocument, error) bool)) []string {
	t.Helper()
	found := []string{}
	for document, err := range documents {
		switch {
		case err == nil:
			found = append(found, document.FileName)
		case errors.Is(err, opendivdb.ErrUnreadable):
			if document.Collection == "" || document.ID != "" {
				t.Errorf("an unreadable document came as %+v", document)
			}
			found = append(found, document.FileName+"?")
		default:
			t.Errorf("unexpected error: %v", err)
		}
	}
	return found
}

func link(t testing.TB, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("this system has no links: %v", err)
	}
}

func rename(t testing.TB, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}

func openSource(t testing.TB, database *opendivdb.Database) *opendivdb.Source {
	t.Helper()
	source, err := database.Source()
	if err != nil {
		t.Fatalf("Source: %v", err)
	}
	return source
}

func expectStored(t testing.TB, collection *opendivdb.Collection, fileName string, want error) {
	t.Helper()
	if document, err := collection.Stored(fileName); !errors.Is(err, want) {
		t.Errorf("Stored(%s) returned %+v, %v, want %v", fileName, document, err, want)
	}
}

func TestAllContinuesAfterUnreadable(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder, EncryptionKey: testKey})
	fruits := database.Collection("Fruits")
	for _, id := range []string{"cherry", "apple", ".hidden"} {
		write(t, fruits, id, id)
	}
	writeFile(t, "damaged", folder, "Fruits", "banana")
	writeFile(t, "not a document", folder, "Fruits", ".DS_Store")
	if got, want := fileNames(t, fruits.All()), []string{".hidden", "apple", "banana?", "cherry"}; !slices.Equal(got, want) {
		t.Errorf("All returned %v, want %v", got, want)
	}
	for document, err := range fruits.All() {
		if err == nil && (string(document.Data) != `"`+document.ID+`"` || document.Collection != "Fruits" || document.UpdatedAt.IsZero()) {
			t.Errorf("All returned %+v", document)
		}
		if document.FileName == "apple" {
			break // Stopping early must not break anything.
		}
	}
	if got := fileNames(t, database.Collection("Vegetables").All()); len(got) != 0 {
		t.Errorf("a missing collection has %v", got)
	}
	for document, err := range database.Collection("..").All() {
		if !errors.Is(err, opendivdb.ErrInvalidName) || document.FileName != "" {
			t.Errorf("All of an invalid collection returned %+v, %v", document, err)
		}
	}
}

func TestAllAfter(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	for _, id := range []string{"apple", "cherry", "pear"} {
		write(t, fruits, id, 1)
	}
	for after, want := range map[string][]string{
		"": {"apple", "cherry", "pear"}, "apple": {"cherry", "pear"}, "banana": {"cherry", "pear"}, "pear": {}, "zucchini": {},
	} {
		if got := fileNames(t, fruits.AllAfter(after)); !slices.Equal(got, want) {
			t.Errorf("AllAfter(%q) returned %v, want %v", after, got, want)
		}
	}
}

func TestReadingFromTheDriveLeavesCacheAlone(t *testing.T) {
	folder := t.TempDir()
	fruits := open(t, opendivdb.Config{Path: folder, CacheLimit: 1}).Collection("Fruits")
	write(t, fruits, "apple", "old")
	write(t, fruits, "pear", "old")
	path := filepath.Join(folder, "Fruits", "pear")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, strings.Replace(string(content), "old", "new", 1), path)
	for document, err := range fruits.All() {
		if err != nil || document.ID == "pear" && string(document.Data) != `"new"` {
			t.Errorf("All returned %+v, %v, want the content of the file", document, err)
		}
	}
	for _, id := range []string{"apple", "pear"} {
		if document, err := fruits.Stored(id); err != nil || id == "pear" && string(document.Data) != `"new"` {
			t.Errorf("Stored returned %+v, %v, want the content of the file", document, err)
		}
	}
	if document := read(t, fruits, "pear"); string(document.Data) != `"old"` {
		t.Errorf("the cached document was replaced by %s", document.Data)
	}
}

func TestStoredTellsReasonsApart(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 1)
	writeFile(t, "damaged", folder, "Fruits", "banana")
	expectStored(t, fruits, "apple", nil)
	expectStored(t, fruits, "banana", opendivdb.ErrUnreadable)
	expectStored(t, fruits, "nothing", opendivdb.ErrNotFound)
	expectStored(t, fruits, "..", opendivdb.ErrInvalidName)
	expectStored(t, database.Collection("Vegetables"), "leek", opendivdb.ErrNotFound)
}

func TestCollections(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	write(t, database.Collection("Vegetables"), "leek", 1)
	write(t, database.Collection("Fruits"), "apple", 1)
	writeFile(t, "", folder, "a file")
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, ".#lock"))
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, "Herbs"))
	link(t, filepath.Join(folder, "a file"), filepath.Join(folder, "link to a file"))
	openSource(t, database)
	states, err := database.Collections()
	if err != nil {
		t.Fatalf("Collections: %v", err)
	}
	var usable, unusable []string
	for _, state := range states {
		if state.Err == nil {
			usable = append(usable, state.Name)
		} else if errors.Is(state.Err, opendivdb.ErrUnavailable) {
			unusable = append(unusable, state.Name)
		}
	}
	if !slices.Equal(usable, []string{"Fruits", "Vegetables"}) || !slices.Equal(unusable, []string{"Herbs"}) {
		t.Errorf("Collections returned %v", states)
	}
}

func TestCheckCollection(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	write(t, database.Collection("Fruits"), "apple", 1)
	if err := os.WriteFile(filepath.Join(folder, "a file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	want := map[string]error{"Fruits": nil, "fruits": opendivdb.ErrNotFound, "Herbs": opendivdb.ErrNotFound,
		"a file": opendivdb.ErrNotFound, "..": opendivdb.ErrInvalidName}
	if err := os.Symlink(filepath.Join(folder, "nowhere"), filepath.Join(folder, "Link")); err == nil {
		want["Link"] = opendivdb.ErrUnavailable
	}
	for collection, wantErr := range want {
		if err := database.Collection(collection).Check(); !errors.Is(err, wantErr) {
			t.Errorf("Check of %q returned %v, want %v", collection, err, wantErr)
		}
	}
}

func TestFolderWithoutPermission(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	write(t, database.Collection("Fruits"), "apple", 1)
	path := filepath.Join(folder, "Fruits")
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(path, 0o755)
	if _, err := os.ReadDir(path); err == nil {
		t.Skip("this user can read everything")
	}
	if states, err := database.Collections(); err != nil || len(states) != 1 || !errors.Is(states[0].Err, opendivdb.ErrUnavailable) {
		t.Errorf("Collections returned %v, %v, want one that cannot be used", states, err)
	}
	if err := database.Collection("Fruits").Check(); !errors.Is(err, opendivdb.ErrUnavailable) {
		t.Errorf("Check returned %v, want ErrUnavailable", err)
	}
}

func TestSource(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	source := openSource(t, database)
	if again := openSource(t, database); again != source {
		t.Error("a database has two sources")
	}
	if source.ID() == "" || openSource(t, open(t, config)).ID() != source.ID() {
		t.Error("the ID is empty or changed when the database was opened again")
	}
	if other := openSource(t, open(t, opendivdb.Config{})); other.ID() == source.ID() {
		t.Error("two databases have the same ID")
	}
	if err := source.Check(); err != nil {
		t.Errorf("Check: %v", err)
	}
	rename(t, filepath.Join(config.Path, identityFile), filepath.Join(t.TempDir(), "elsewhere"))
	if err := source.Check(); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Check without the file returned %v, want ErrIdentity", err)
	}
}

func TestSourceOfOtherFolders(t *testing.T) {
	if _, err := openReplica(t, opendivdb.Config{}).Database().Source(); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("Source of a replica returned %v, want ErrReplica", err)
	}
	damaged := opendivdb.Config{Path: t.TempDir()}
	writeFile(t, "damaged", damaged.Path, identityFile)
	if _, err := open(t, damaged).Source(); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Source with a damaged identity file returned %v, want ErrIdentity", err)
	}
}

func TestDocumentsCanChangeDuringAll(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	for _, id := range []string{"apple", "pear"} {
		write(t, fruits, id, 1)
	}
	for document, err := range fruits.All() {
		if err != nil {
			t.Fatal(err)
		}
		write(t, fruits, document.ID, 2)
	}
}
