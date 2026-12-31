package opendivdb_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

const (
	testKey  = "a key that nobody can guess"
	otherKey = "another key that nobody can guess"
	testSalt = "a test salt"
)

// configurations are the two ways to store documents. Every behaviour except encryption itself must be the same in both.
var configurations = map[string]opendivdb.Config{
	"plain":     {},
	"encrypted": {EncryptionKey: testKey, Salt: testSalt},
}

// open opens a database that is closed at the end of the test, if the test did not do that.
func open(t testing.TB, config opendivdb.Config) *opendivdb.Database {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	database, err := opendivdb.Open(config)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { closeNow(t, database) })
	return database
}

func closeNow(t testing.TB, opened io.Closer) {
	t.Helper()
	if err := opened.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// openAgain closes a database and opens its folder, so that everything comes from the drive.
func openAgain(t testing.TB, database *opendivdb.Database, config opendivdb.Config) *opendivdb.Database {
	t.Helper()
	closeNow(t, database)
	return open(t, config)
}

// create makes a database with the document apple in the collection Fruits, and closes it.
func create(t testing.TB, config opendivdb.Config) {
	t.Helper()
	database := open(t, config)
	write(t, database.Collection("Fruits"), "apple", 1)
	closeNow(t, database)
}

// damaged returns the collection of a database for damaging its files.
func damaged(config opendivdb.Config, collection string) testdamage.Collection {
	return testdamage.Collection{Folder: filepath.Join(config.Path, collection), EncryptionKey: config.EncryptionKey, Salt: config.Salt}
}

func write(t testing.TB, collection *opendivdb.Collection, id string, value any) opendivdb.Document {
	t.Helper()
	document, err := collection.Write(id, value)
	if err != nil {
		t.Fatalf("Write(%q): %v", id, err)
	}
	return document
}

func read(t testing.TB, collection *opendivdb.Collection, id string) opendivdb.Document {
	t.Helper()
	document, err := collection.Document(id)
	if err != nil {
		t.Fatalf("Document(%q): %v", id, err)
	}
	return document
}

func writeFile(t testing.TB, content string, path ...string) {
	t.Helper()
	file := filepath.Join(path...)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func ids(documents []opendivdb.Document) []string {
	found := make([]string, 0, len(documents))
	for _, document := range documents {
		found = append(found, document.ID)
	}
	return found
}

func TestOpenRejectsInvalidConfig(t *testing.T) {
	folder := t.TempDir()
	for name, config := range map[string]opendivdb.Config{
		"no path":               {},
		"negative memory limit": {Path: folder, MemoryLimit: -1},
		"a short key":           {Path: folder, EncryptionKey: testKey[:25]},
		"a salt without a key":  {Path: folder, Salt: testSalt},
	} {
		for kind, openFolder := range map[string]func(config opendivdb.Config) error{
			"Open":        func(config opendivdb.Config) error { _, err := opendivdb.Open(config); return err },
			"OpenReplica": func(config opendivdb.Config) error { _, err := opendivdb.OpenReplica(config); return err },
		} {
			err := openFolder(config)
			if err == nil {
				t.Errorf("%s accepted a config with %s", kind, name)
			} else if text := err.Error(); strings.Contains(text, testKey[:25]) || strings.Contains(text, testSalt) {
				t.Errorf("the error for %s shows a secret: %v", name, err)
			}
		}
	}
	if entries, err := os.ReadDir(folder); err != nil || len(entries) != 0 {
		t.Errorf("there are %v in the folder, %v", entries, err)
	}
	open(t, opendivdb.Config{Path: folder, EncryptionKey: testKey[:26]})
}

func TestOpenRejectsWrongKey(t *testing.T) {
	encrypted := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey, Salt: testSalt}
	create(t, encrypted)
	plain := opendivdb.Config{Path: t.TempDir()}
	create(t, plain)

	for name, config := range map[string]opendivdb.Config{
		"another key":             {Path: encrypted.Path, EncryptionKey: otherKey, Salt: testSalt},
		"another salt":            {Path: encrypted.Path, EncryptionKey: testKey},
		"no key":                  {Path: encrypted.Path},
		"key for plain documents": {Path: plain.Path, EncryptionKey: testKey},
	} {
		if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
			t.Errorf("Open with %s returned %v, want ErrWrongKey", name, err)
		}
	}
	// The folder is not in use after an error.
	open(t, encrypted)
	open(t, plain)
}

func TestFolderIsUsedOnce(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrInUse) {
		t.Errorf("Open of an open folder returned %v, want ErrInUse", err)
	}
	write(t, database.Collection("Fruits"), "apple", 1)
	read(t, openAgain(t, database, config).Collection("Fruits"), "apple")

	replicaConfig := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, replicaConfig)
	if _, err := opendivdb.OpenReplica(replicaConfig); !errors.Is(err, opendivdb.ErrInUse) {
		t.Errorf("OpenReplica of an open folder returned %v, want ErrInUse", err)
	}
	closeNow(t, replica)
	openReplica(t, replicaConfig)
}

func TestOpenAcceptsDamagedDocument(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	database := open(t, config)
	write(t, database.Collection("Fruits"), "pear", 1)
	write(t, database.Collection("Fruits"), "apple", 1)
	closeNow(t, database)
	damaged(config, "Fruits").Document(t, "apple")
	fruits := open(t, config).Collection("Fruits")
	read(t, fruits, "pear")
	if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
		t.Errorf("Document returned %v, want ErrUnreadable", err)
	}
}

// expectForeignFiles expects that a collection cannot be used, because its folder has the files of another one.
func expectForeignFiles(t testing.TB, database *opendivdb.Database, collection, owner string) {
	t.Helper()
	_, err := database.Collection(collection).Document("1")
	if !errors.Is(err, opendivdb.ErrUnavailable) || errors.Is(err, opendivdb.ErrWrongKey) || !strings.Contains(err.Error(), strconv.Quote(owner)) {
		t.Errorf("Document of %s returned %v, want ErrUnavailable with the name of %s", collection, err, owner)
	}
}

func TestSwappedCollections(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey, Salt: testSalt}
	admins, guests, away := filepath.Join(config.Path, "admins"), filepath.Join(config.Path, "guests"), filepath.Join(t.TempDir(), "away")
	swapFolders := func() {
		rename(t, admins, away)
		rename(t, guests, admins)
		rename(t, away, guests)
	}
	database := open(t, config)
	write(t, database.Collection("admins"), "1", "an admin")
	write(t, database.Collection("guests"), "1", "a guest")
	closeNow(t, database)

	swapFolders()
	database = open(t, config)
	expectForeignFiles(t, database, "admins", "guests")
	expectForeignFiles(t, database, "guests", "admins")
	closeNow(t, database)

	swapFolders()
	database = open(t, config)
	for collection, want := range map[string]string{"admins": `"an admin"`, "guests": `"a guest"`} {
		if document := read(t, database.Collection(collection), "1"); string(document.Data) != want {
			t.Errorf("%s has %s, want %s", collection, document.Data, want)
		}
	}
	// A deleted collection is one of the others too.
	deleteCollection(t, database, "guests")
	closeNow(t, database)
	swapFolders()
	expectForeignFiles(t, open(t, config), "admins", "guests")
}

// The key is right, so the others can be used, also if there is one whose files really have another key.
func TestSwappedCollectionsNextToAnotherKey(t *testing.T) {
	other := opendivdb.Config{Path: t.TempDir(), EncryptionKey: otherKey}
	create(t, other)
	for name, suffix := range map[string]string{"folders": "", "journals": "*.journal", "data files": "*.data"} {
		config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
		database := open(t, config)
		write(t, database.Collection("admins"), "1", 1)
		write(t, database.Collection("guests"), "1", 1)
		closeNow(t, database)
		admins, err := filepath.Glob(filepath.Join(config.Path, "admins", suffix))
		if err != nil || len(admins) != 1 {
			t.Fatalf("%s: there are %v, %v", name, admins, err)
		}
		guests, away := strings.Replace(admins[0], "admins", "guests", 1), filepath.Join(t.TempDir(), "away")
		rename(t, admins[0], away)
		rename(t, guests, admins[0])
		rename(t, away, guests)
		if suffix == "" {
			addFruits(t, other.Path, config.Path)
		}
		database = open(t, config)
		for _, collection := range []string{"admins", "guests"} {
			if err := database.Collection(collection).Check(); !errors.Is(err, opendivdb.ErrUnavailable) || errors.Is(err, opendivdb.ErrWrongKey) {
				t.Errorf("with exchanged %s, Check of %s returned %v, want ErrUnavailable", name, collection, err)
			}
		}
		write(t, database.Collection("Herbs"), "1", 1)
	}
}

// The list has both names, for example because somebody exchanged folders and one of them is lost.
func TestRenamedFolderOfCollection(t *testing.T) {
	for _, renamed := range []string{"Obst", "fruits"} {
		config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
		create(t, config)
		away := filepath.Join(t.TempDir(), "away")
		rename(t, filepath.Join(config.Path, "Fruits"), away)
		rename(t, away, filepath.Join(config.Path, renamed))
		testdamage.List(t, disk.System{}, config.Path, renamed, testdamage.InUse)
		database := open(t, config)
		expectForeignFiles(t, database, renamed, "Fruits")
		if err := database.Collection(renamed).Check(); strings.Contains(err.Error(), "differs only") != (renamed == "fruits") {
			t.Errorf("Check of %s returned %v", renamed, err)
		}
		closeNow(t, database)
		rename(t, filepath.Join(config.Path, renamed), filepath.Join(config.Path, "Kiwi"))
		testdamage.List(t, disk.System{}, config.Path, "Kiwi", testdamage.InUse)
		for range 8 { // The list has two names with this ID, in a random order.
			database = open(t, config)
			expectForeignFiles(t, database, "Kiwi", "Fruits")
			closeNow(t, database)
		}
		// Deleting all of them must not make the key look wrong.
		database = open(t, config)
		for _, name := range []string{"Fruits", "Kiwi", renamed} {
			deleteCollection(t, database, name)
		}
		expectDeletedCollections(t, openAgain(t, database, config), "Fruits", "Kiwi", renamed)
	}
}

// If the list does not have the name that the folder had, nobody knows it.
func TestRenamedFolderWithoutList(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	create(t, config)
	rename(t, filepath.Join(config.Path, "Fruits"), filepath.Join(config.Path, "Obst"))
	removeList(t, config)
	testdamage.List(t, disk.System{}, config.Path, "Obst", testdamage.InUse)
	database := open(t, config)
	expectForeignFiles(t, database, "Obst", "Obst")
	closeNow(t, database)
	config.EncryptionKey = otherKey
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("with another key, Open returned %v, want ErrWrongKey", err)
	}
}

// The main copy and its backup have the same key and the same names.
func TestCollectionFromBackupFolder(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey, Salt: testSalt}
	create(t, config)
	backup := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey, Salt: testSalt}
	replica := openReplica(t, backup)
	store(t, replica, newDocument("Fruits", "pear", "2"))
	closeNow(t, replica)
	if err := os.RemoveAll(filepath.Join(config.Path, "Fruits")); err != nil {
		t.Fatal(err)
	}
	copyFruits(t, backup.Path, config.Path)
	read(t, open(t, config).Collection("Fruits"), "pear")
}

func TestOpenIgnoresMissingPermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read everything")
	}
	config := opendivdb.Config{Path: t.TempDir()}
	create(t, config)
	journals, err := filepath.Glob(filepath.Join(config.Path, "Fruits", "*.journal"))
	if err != nil || len(journals) != 1 {
		t.Fatalf("there are the journals %v, %v", journals, err)
	}
	forbiddenFolder := filepath.Join(config.Path, "Assets")
	if err := errors.Join(os.Mkdir(forbiddenFolder, 0), os.Chmod(journals[0], 0)); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(forbiddenFolder, 0o755)
	database := open(t, config)
	if _, err := database.Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrUnavailable) || !errors.Is(err, fs.ErrPermission) {
		t.Errorf("Document returned %v, want ErrUnavailable because of the permission", err)
	}
	write(t, database.Collection("Vegetables"), "leek", 1)
}

func TestOpenChecksKeyOfLinkedCollection(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	link(t, t.TempDir(), filepath.Join(config.Path, "Fruits"))
	create(t, config)
	config.EncryptionKey = otherKey
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("Open returned %v, want ErrWrongKey", err)
	}
}

// It must not look like an empty database, and nothing in it may be changed.
func TestFolderOfVersion3(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	writeFile(t, `{"ID":"apple","Collection":"Fruits","Updated_at":"2024-05-01T12:00:00Z","Data":1}`, config.Path, "Fruits", "apple")
	collection := filepath.Join(config.Path, "Fruits")
	before := contents(t, collection)
	database := open(t, config)
	fruits := database.Collection("Fruits")
	_, readErr := fruits.Document("apple")
	_, listErr := fruits.Documents()
	_, writeErr := fruits.Write("apple", 2)
	_, conditionErr := fruits.WriteIfUnchanged("pear", opendivdb.Document{}, 2)
	for operation, err := range map[string]error{"Document": readErr, "Documents": listErr, "Write": writeErr,
		"WriteIfUnchanged": conditionErr, "Delete": fruits.Delete("apple"), "Check": fruits.Check()} {
		if !errors.Is(err, opendivdb.ErrUnavailable) {
			t.Errorf("%s returned %v, want ErrUnavailable", operation, err)
		}
	}
	if states, err := database.Collections(); err != nil || len(states) != 0 {
		t.Errorf("Collections returned %v, %v, want none", states, err)
	}
	if folders, err := database.UnlistedFolders(); err != nil || !slices.Equal(folders, []string{"Fruits"}) {
		t.Errorf("UnlistedFolders returned %q, %v, want Fruits", folders, err)
	}
	expectUnchanged(t, collection, before)
}
