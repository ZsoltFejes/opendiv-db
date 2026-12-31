package opendivdb_test

import (
	"cmp"
	"errors"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// found collects what All or AllAfter returns: the IDs of the documents, those of unreadable ones with a question mark, and only a question
// mark for a part of the collection.
func found(t testing.TB, documents iter.Seq2[opendivdb.Document, error]) []string {
	t.Helper()
	all := []string{}
	for document, err := range documents {
		var damage *opendivdb.DamageError
		switch {
		case err == nil:
			all = append(all, document.ID)
		case errors.As(err, &damage):
			if document.ID != "" || document.Data != nil || !errors.Is(err, opendivdb.ErrUnreadable) || damage.Collection == "" {
				t.Errorf("damage came as %+v, %v", document, err)
			}
			all = append(all, damage.ID+"?")
		default:
			t.Errorf("unexpected error: %v", err)
		}
	}
	return all
}

// inOrder sorts IDs as All returns them.
func inOrder(ids ...string) []string {
	return slices.SortedFunc(slices.Values(ids), func(one, other string) int {
		first, second := opendivdb.PlaceOf(one), opendivdb.PlaceOf(other)
		return cmp.Or(cmp.Compare(first.Hash, second.Hash), cmp.Compare(first.ID, second.ID))
	})
}

func TestAllContinuesAfterUnreadable(t *testing.T) {
	for name, config := range configurations {
		config.Path = t.TempDir()
		database := open(t, config)
		fruits := database.Collection("Fruits")
		want := inOrder("cherry", "apple", ".hidden", "banana", "pear")
		for _, id := range want {
			write(t, fruits, id, id)
		}
		damaged(config, "Fruits").Document(t, "banana")
		want[slices.Index(want, "banana")] = "banana?"
		if got := found(t, fruits.All()); !slices.Equal(got, want) {
			t.Errorf("%s: All returned %v, want %v", name, got, want)
		}
		for document, err := range fruits.All() {
			if err == nil && (string(document.Data) != `"`+document.ID+`"` || document.Collection != "Fruits" || document.UpdatedAt.IsZero()) {
				t.Errorf("%s: All returned %+v", name, document)
			}
			if document.ID == "apple" {
				break // Stopping early must not break anything.
			}
		}
		if got := found(t, database.Collection("Vegetables").All()); len(got) != 0 {
			t.Errorf("%s: a missing collection has %v", name, got)
		}
		count := 0
		for document, err := range database.Collection("..").All() {
			if count++; !errors.Is(err, opendivdb.ErrInvalidName) || document.ID != "" {
				t.Errorf("%s: All of an invalid collection returned %+v, %v", name, document, err)
			}
		}
		if count != 1 {
			t.Errorf("%s: All of an invalid collection returned %d errors, want 1", name, count)
		}
	}
}

// What the damaged file had comes as one error, and what was written since is still there.
func TestAllWithDamagedFile(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	create(t, config)
	damaged(config, "Fruits").DataFiles(t)
	fruits := open(t, config).Collection("Fruits")
	for _, id := range []string{"cherry", "pear"} {
		write(t, fruits, id, 1)
	}
	// Only looking for another document shows the damage.
	if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
		t.Errorf("Document returned %v, want ErrUnreadable", err)
	}
	if got, want := found(t, fruits.All()), append([]string{"?"}, inOrder("cherry", "pear")...); !slices.Equal(got, want) {
		t.Errorf("All returned %v, want %v", got, want)
	}
}

func TestAllAfter(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	all := inOrder("apple", "cherry", "pear", "banana", "plum")
	for _, id := range all {
		if id != "banana" {
			write(t, fruits, id, 1)
		}
	}
	missing := slices.Index(all, "banana") // The place to start after does not have to be that of a document.
	for index, after := range all {
		want := slices.DeleteFunc(slices.Clone(all[index+1:]), func(id string) bool { return id == all[missing] })
		if got := found(t, fruits.AllAfter(opendivdb.PlaceOf(after))); !slices.Equal(got, want) {
			t.Errorf("AllAfter(%q) returned %v, want %v", after, got, want)
		}
	}
	if got := found(t, fruits.AllAfter(opendivdb.Place{})); len(got) != len(all)-1 {
		t.Errorf("AllAfter from the beginning returned %v", got)
	}
	place := opendivdb.PlaceOf("apple")
	place.ID = "" // before every ID with this hash
	if got := found(t, fruits.AllAfter(place)); len(got) == 0 || got[0] != "apple" {
		t.Errorf("AllAfter of the place before the apple returned %v", got)
	}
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

func TestStoredTellsReasonsApart(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	for _, id := range []string{"apple", "banana"} {
		write(t, database.Collection("Fruits"), id, 1)
	}
	damaged(config, "Fruits").Document(t, "banana")
	reasons := []error{opendivdb.ErrNotFound, opendivdb.ErrUnreadable, opendivdb.ErrInvalidName, opendivdb.ErrUnavailable, opendivdb.ErrClosed}
	for name, want := range map[opendivdb.DocumentName]error{
		{Collection: "Fruits", ID: "apple"}:    nil,
		{Collection: "Fruits", ID: "banana"}:   opendivdb.ErrUnreadable,
		{Collection: "Fruits", ID: "nothing"}:  opendivdb.ErrNotFound,
		{Collection: "Fruits", ID: ""}:         opendivdb.ErrInvalidName,
		{Collection: "Vegetables", ID: "leek"}: opendivdb.ErrNotFound,
		{Collection: "..", ID: "leek"}:         opendivdb.ErrInvalidName,
	} {
		_, err := database.Collection(name.Collection).Document(name.ID)
		for _, reason := range reasons {
			if errors.Is(err, reason) != (reason == want) || (err == nil) != (want == nil) {
				t.Errorf("Document of %v returned %v, want %v", name, err, want)
			}
		}
	}
}

func TestCollections(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	folder := config.Path
	database := open(t, config)
	write(t, database.Collection("Vegetables"), "leek", 1)
	write(t, database.Collection("Fruits"), "apple", 1)
	closeNow(t, database)
	writeFile(t, "", folder, "a file")
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, ".#lock"))
	link(t, filepath.Join(folder, "nothing"), filepath.Join(folder, "Herbs"))
	link(t, filepath.Join(folder, "a file"), filepath.Join(folder, "link to a file"))
	testdamage.List(t, disk.System{}, folder, "Herbs", testdamage.Begun)
	database = open(t, config)
	openSource(t, database)
	expectCollections(t, database, "Fruits", "!Herbs", "Vegetables")
}

// expectCollections expects these collections in this order. A name that begins with ! stands for one that cannot be used.
func expectCollections(t testing.TB, database *opendivdb.Database, want ...string) {
	t.Helper()
	states, err := database.Collections()
	if err != nil {
		t.Fatalf("Collections: %v", err)
	}
	var got []string
	for _, state := range states {
		name := state.Name
		if checked := database.Collection(name).Check(); (checked == nil) != (state.Err == nil) {
			t.Errorf("Check of %q returned %v, but Collections %v", name, checked, state.Err)
		}
		if errors.Is(state.Err, opendivdb.ErrUnavailable) {
			name = "!" + name
		} else if state.Err != nil {
			t.Errorf("the state of %q is %v", name, state.Err)
		}
		got = append(got, name)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Collections returned %v, want %v", got, want)
	}
}

// Whoever lists the collections must notice it when a volume is there again, or a backup would never copy it.
func TestCollectionsFindsVolumeAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		create(t, config)
		folder, elsewhere := filepath.Join(config.Path, "Fruits"), filepath.Join(t.TempDir(), "volume")
		rename(t, folder, elsewhere)
		link(t, elsewhere+" that is not there", folder)
		database := open(t, config)
		expectCollections(t, database, "!Fruits")
		rename(t, elsewhere, elsewhere+" that is not there")
		time.Sleep(2 * time.Second)
		expectCollections(t, database, "Fruits")
		read(t, database.Collection("Fruits"), "apple")
	})
}

// A program can start before a volume is there. Then the folder in its place is empty. That is an error if the collection was in use, and no
// collection if somebody only began to create it.
func TestCollectionsFindsVolumeThatArrives(t *testing.T) {
	t.Run("in use", func(t *testing.T) { testArrival(t, true) })
	t.Run("begun", func(t *testing.T) { testArrival(t, false) })
}

func testArrival(t *testing.T, isInUse bool) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		create(t, config)
		if !isInUse {
			testdamage.List(t, disk.System{}, config.Path, "Fruits", testdamage.Begun)
		}
		folder, volume := filepath.Join(config.Path, "Fruits"), filepath.Join(t.TempDir(), "volume")
		rename(t, folder, volume)
		for _, name := range []string{"Fruits", "Herbs"} {
			if err := os.Mkdir(filepath.Join(config.Path, name), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		database := open(t, config)
		if isInUse {
			expectCollections(t, database, "!Fruits")
		} else {
			expectCollections(t, database)
		}
		changes := database.WatchChanges()
		defer changes.Stop()
		subscription, err := database.Collection("Fruits").Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		defer subscription.Unsubscribe()
		if documents, err := subscription.Next(t.Context()); errors.Is(err, opendivdb.ErrUnavailable) != isInUse || len(documents) != 0 {
			t.Errorf("without the volume, the subscription returned %v, %v", documents, err)
		}
		time.Sleep(2 * time.Second)
		if err := os.Remove(folder); err != nil {
			t.Fatal(err)
		}
		rename(t, volume, folder)
		expectCollections(t, database, "Fruits")
		read(t, database.Collection("Fruits"), "apple")
		// Nobody announced the documents in it.
		expectNames(t, changes, "Fruits/")
		if documents, err := subscription.Next(t.Context()); err != nil || len(documents) == 0 {
			t.Errorf("with the volume, the subscription returned %v, %v", documents, err)
		}
	})
}

// Files stay open, so reading can go on for a while. But whoever compares must not take the collection for one that is there.
func TestCollectionsWithoutTheirFolder(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	create(t, config)
	database := open(t, config)
	path := filepath.Join(config.Path, "Fruits")
	rename(t, path, path+" elsewhere")
	expectCollections(t, database, "!Fruits")
	rename(t, path+" elsewhere", path)
	expectCollections(t, database, "Fruits")
}

func TestCheckCollection(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	folder := config.Path
	create(t, config)
	writeFile(t, "", folder, "a file")
	link(t, filepath.Join(folder, "nowhere"), filepath.Join(folder, "Link"))
	testdamage.List(t, disk.System{}, folder, "Link", testdamage.Begun)
	database := open(t, config)
	for collection, want := range map[string]error{"Fruits": nil, "fruits": opendivdb.ErrNotFound, "Herbs": opendivdb.ErrNotFound,
		"a file": opendivdb.ErrNotFound, "..": opendivdb.ErrInvalidName, "Link": opendivdb.ErrUnavailable} {
		if err := database.Collection(collection).Check(); !errors.Is(err, want) {
			t.Errorf("Check of %q returned %v, want %v", collection, err, want)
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
	expectCollections(t, database, "!Fruits")
}

// Without permission to list the folder of an open collection, its documents can still be read, written and deleted.
func TestChangesInFolderThatCannotBeListed(t *testing.T) {
	folder := t.TempDir()
	fruits := open(t, opendivdb.Config{Path: folder}).Collection("Fruits")
	write(t, fruits, "apple", 1)
	write(t, fruits, "pear", 1)
	path := filepath.Join(folder, "Fruits")
	if err := os.Chmod(path, 0o300); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(path, 0o755)
	if _, err := os.ReadDir(path); err == nil {
		t.Skip("this user can read everything")
	}
	if err := fruits.Delete("pear"); err != nil {
		t.Errorf("deleting: %v", err)
	}
	write(t, fruits, "apple", 2)
	documents, err := fruits.Documents()
	if err != nil {
		t.Fatal(err)
	}
	if len(documents) != 1 || documents[0].ID != "apple" || string(documents[0].Data) != "2" {
		t.Errorf("the collection has %+v, want only the changed apple", documents)
	}
}

func TestSource(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	source := openSource(t, database)
	if again := openSource(t, database); again != source {
		t.Error("a database has two sources")
	}
	id := source.ID()
	source = openSource(t, openAgain(t, database, config))
	if id == "" || source.ID() != id {
		t.Error("the ID is empty or changed when the database was opened again")
	}
	if other := openSource(t, open(t, opendivdb.Config{})); other.ID() == id {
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
