package opendivdb_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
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
	if states, err := database.Collections(); err != nil || len(states) != 1 || !errors.Is(states[0].Err, opendivdb.ErrUnavailable) {
		t.Errorf("Collections returned %v, %v, want one that cannot be used", states, err)
	}
	expectUnchanged(t, collection, before)
}
