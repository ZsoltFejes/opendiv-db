package opendivdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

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

func expectMarked(t testing.TB, source *opendivdb.Source, collection string, want bool) {
	t.Helper()
	if marked, err := source.MarkCollection(collection); err != nil || marked != want {
		t.Fatalf("MarkCollection(%s) returned %t, %v, want %t", collection, marked, err, want)
	}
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
	expectStored(t, fruits, "nothing", opendivdb.ErrNotFound) // Without marks, there is no other way to see it.
	source := openSource(t, database)
	expectMarked(t, source, "Fruits", true)
	expectStored(t, fruits, "apple", nil)
	expectStored(t, fruits, "banana", opendivdb.ErrUnreadable)
	expectStored(t, fruits, "nothing", opendivdb.ErrNotFound)
	expectStored(t, fruits, "..", opendivdb.ErrInvalidName)
	expectStored(t, database.Collection("Vegetables"), "leek", opendivdb.ErrNotFound)

	path, elsewhere := filepath.Join(folder, "Fruits"), filepath.Join(t.TempDir(), "Fruits")
	unavailable := func(situation string) {
		t.Helper()
		expectStored(t, fruits, "apple", opendivdb.ErrUnavailable)
		if err := source.CheckCollection("Fruits"); !errors.Is(err, opendivdb.ErrUnavailable) {
			t.Errorf("%s: CheckCollection returned %v, want ErrUnavailable", situation, err)
		}
		states, err := database.Collections()
		if err != nil || len(states) != 1 || states[0].Name != "Fruits" || !errors.Is(states[0].Err, opendivdb.ErrUnavailable) {
			t.Errorf("%s: Collections returned %v, %v", situation, states, err)
		}
	}
	rename(t, path, elsewhere)
	unavailable("the folder is gone")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	unavailable("the folder is empty")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	link(t, filepath.Join(elsewhere, "nothing"), path)
	unavailable("the link leads nowhere")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	link(t, elsewhere, path)
	expectStored(t, fruits, "apple", nil)
	expectStored(t, fruits, "nothing", opendivdb.ErrNotFound)
	if err := source.CheckCollection("Fruits"); err != nil {
		t.Errorf("CheckCollection with the folder back: %v", err)
	}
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
}

// A program that writes while the volume of a collection is missing creates a new folder in its place.
func TestMarkIsNeverReplaced(t *testing.T) {
	folder := t.TempDir()
	config := opendivdb.Config{Path: folder}
	database := open(t, config)
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 1)
	source := openSource(t, database)
	expectMarked(t, source, "Fruits", true)
	path, elsewhere := filepath.Join(folder, "Fruits"), filepath.Join(t.TempDir(), "Fruits")
	rename(t, path, elsewhere)
	write(t, fruits, "pear", 1)
	expectMarked(t, source, "Fruits", true)
	expectStored(t, fruits, "pear", nil)
	expectStored(t, fruits, "apple", opendivdb.ErrUnavailable)

	reopened := open(t, config)
	expectMarked(t, openSource(t, reopened), "Fruits", true)
	expectStored(t, reopened.Collection("Fruits"), "apple", opendivdb.ErrUnavailable)

	rename(t, path, elsewhere+" of the missing volume")
	rename(t, elsewhere, path)
	expectStored(t, fruits, "apple", nil)
	expectStored(t, fruits, "pear", opendivdb.ErrNotFound)
}

// Open removes old files that interrupted writes left behind, and so do earlier versions of the library.
func TestMarkSurvivesOpen(t *testing.T) {
	folder := t.TempDir()
	config := opendivdb.Config{Path: folder}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "apple", 1)
	expectMarked(t, openSource(t, database), "Fruits", true)
	old := time.Now().Add(-2 * time.Hour)
	for path := range contents(t, folder) {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	reopened := open(t, config)
	if err := openSource(t, reopened).CheckCollection("Fruits"); err != nil {
		t.Errorf("CheckCollection after opening again: %v", err)
	}
}

func TestEmptyCollectionGetsNoMark(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	writeFile(t, "of the operating system", folder, "Fruits", ".DS_Store")
	before := contents(t, folder)
	expectMarked(t, source, "Fruits", false)
	expectMarked(t, source, "Vegetables", false)
	expectUnchanged(t, folder, before)
	write(t, database.Collection("Fruits"), ".hidden", 1)
	expectMarked(t, source, "Fruits", true)
	if _, err := source.MarkCollection(".."); !errors.Is(err, opendivdb.ErrInvalidName) {
		t.Errorf("MarkCollection(..) returned %v, want ErrInvalidName", err)
	}
}

func TestMarkThatCannotBeWrittenIsNotRecorded(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	write(t, database.Collection("Fruits"), "apple", 1)
	inTheWay := filepath.Join(folder, "Fruits", ".opendivdb", "mark")
	writeFile(t, "", inTheWay)
	if marked, err := source.MarkCollection("Fruits"); err == nil || marked {
		t.Errorf("MarkCollection returned %t, %v, want an error", marked, err)
	}
	expectStored(t, database.Collection("Fruits"), "nothing", opendivdb.ErrNotFound)
	if err := os.Remove(inTheWay); err != nil {
		t.Fatal(err)
	}
	expectMarked(t, source, "Fruits", true)
}

func TestTwoSpellingsShareMark(t *testing.T) {
	folder := t.TempDir()
	if !ignoresCase(t, folder) {
		t.Skip("this disk does not ignore case")
	}
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	write(t, database.Collection("Fruits"), "apple", 1)
	for _, collection := range []string{"Fruits", "fruits"} {
		expectMarked(t, source, collection, true)
	}
	for _, collection := range []string{"Fruits", "fruits"} {
		if err := source.CheckCollection(collection); err != nil {
			t.Errorf("CheckCollection(%s): %v", collection, err)
		}
	}
	if states, err := database.Collections(); err != nil || len(states) != 1 || states[0].Name != "Fruits" {
		t.Errorf("Collections returned %v, %v, want the folder once", states, err)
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

// The marks count as soon as the database is open, whether or not somebody copies it.
func TestMarksCountWithoutSource(t *testing.T) {
	folder := t.TempDir()
	config := opendivdb.Config{Path: folder}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "apple", 1)
	expectMarked(t, openSource(t, database), "Fruits", true)
	rename(t, filepath.Join(folder, "Fruits"), filepath.Join(t.TempDir(), "Fruits"))
	expectStored(t, open(t, config).Collection("Fruits"), "apple", opendivdb.ErrUnavailable)
}

func TestFolderOfAnotherCollection(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	for _, collection := range []string{"Fruits", "Vegetables"} {
		write(t, database.Collection(collection), "apple", 1)
		expectMarked(t, source, collection, true)
	}
	fruits, vegetables, between := filepath.Join(folder, "Fruits"), filepath.Join(folder, "Vegetables"), filepath.Join(t.TempDir(), "between")
	rename(t, fruits, between)
	rename(t, vegetables, fruits)
	rename(t, between, vegetables)
	for _, collection := range []string{"Fruits", "Vegetables"} {
		expectStored(t, database.Collection(collection), "pear", opendivdb.ErrUnavailable)
	}
}

func TestDocumentBehindBrokenLink(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	fruits := database.Collection("Fruits")
	write(t, fruits, "apple", 1)
	expectMarked(t, openSource(t, database), "Fruits", true)
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, "Fruits", "pear"))
	expectStored(t, fruits, "pear", opendivdb.ErrUnreadable)
	expectStored(t, fruits, "cherry", opendivdb.ErrNotFound)
}

func TestUnmarkedCollectionThatCannotBeRead(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, "Fruits"))
	expectStored(t, database.Collection("Fruits"), "apple", opendivdb.ErrUnavailable)
	if err := source.CheckCollection("Fruits"); !errors.Is(err, opendivdb.ErrUnavailable) {
		t.Errorf("CheckCollection returned %v, want ErrUnavailable", err)
	}
}

// Folders such as .git are listed as collections, but they are none.
func TestFolderOfAnotherProgramGetsNoMark(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	writeFile(t, "ref: refs/heads/main", folder, ".git", "HEAD")
	expectMarked(t, source, ".git", false)
	write(t, database.Collection(".hidden"), "apple", 1)
	expectMarked(t, source, ".hidden", true)
}

func TestCollectionsAreSorted(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	source := openSource(t, database)
	for _, collection := range []string{"Berries", "Fruits", "Vegetables"} {
		write(t, database.Collection(collection), "apple", 1)
		expectMarked(t, source, collection, true)
	}
	rename(t, filepath.Join(folder, "Berries"), filepath.Join(t.TempDir(), "Berries"))
	states, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, state := range states {
		names = append(names, state.Name)
	}
	if !slices.Equal(names, []string{"Berries", "Fruits", "Vegetables"}) {
		t.Errorf("Collections returned %v", names)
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
