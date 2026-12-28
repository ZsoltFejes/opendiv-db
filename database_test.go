package opendivdb_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const (
	testKey  = "a test key"
	testSalt = "a test salt"
)

// configurations are the two ways to store documents. Every behaviour except encryption itself must be the same in both.
var configurations = map[string]opendivdb.Config{
	"plain":     {},
	"encrypted": {EncryptionKey: testKey, Salt: testSalt},
}

func open(t testing.TB, config opendivdb.Config) *opendivdb.Database {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	database, err := opendivdb.Open(config)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return database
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
	for name, config := range map[string]opendivdb.Config{
		"no path":          {},
		"negative timeout": {Path: t.TempDir(), CacheTimeout: -time.Second},
		"negative limit":   {Path: t.TempDir(), CacheLimit: -1},
	} {
		if _, err := opendivdb.Open(config); err == nil {
			t.Errorf("Open accepted a config with %s", name)
		}
	}
}

func TestOpenRejectsWrongKey(t *testing.T) {
	encrypted := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey, Salt: testSalt}
	write(t, open(t, encrypted).Collection("Fruits"), "apple", 1)
	plain := opendivdb.Config{Path: t.TempDir()}
	write(t, open(t, plain).Collection("Fruits"), "apple", 1)

	for name, config := range map[string]opendivdb.Config{
		"another key":             {Path: encrypted.Path, EncryptionKey: "another key", Salt: testSalt},
		"another salt":            {Path: encrypted.Path, EncryptionKey: testKey},
		"no key":                  {Path: encrypted.Path},
		"key for plain documents": {Path: plain.Path, EncryptionKey: testKey},
	} {
		if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
			t.Errorf("Open with %s returned %v, want ErrWrongKey", name, err)
		}
	}
	open(t, encrypted)
	open(t, plain)
}

func TestOpenAcceptsDamagedDocument(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	write(t, open(t, config).Collection("Fruits"), "pear", 1)
	writeFile(t, "damaged", config.Path, "Fruits", "apple")
	fruits := open(t, config).Collection("Fruits")
	read(t, fruits, "pear")
	if _, err := fruits.Document("apple"); !errors.Is(err, opendivdb.ErrUnreadable) {
		t.Errorf("Document returned %v, want ErrUnreadable", err)
	}
}

func TestOpenReadsTenDocumentsAtMost(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	write(t, open(t, config).Collection("Fruits"), "last", 1)
	for number := range 9 {
		writeFile(t, "damaged", config.Path, "Fruits", strconv.Itoa(number))
	}
	open(t, config)
	writeFile(t, "damaged", config.Path, "Fruits", "9")
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("Open returned %v, want ErrWrongKey", err)
	}
}

func TestOpenIgnoresFilesThatAreNotDocuments(t *testing.T) {
	directory := t.TempDir()
	writeFile(t, "\x00\x01", directory, ".DS_Store")
	writeFile(t, "\x00\x01", directory, "Fruits", ".DS_Store")
	writeFile(t, "half a docu", directory, "Fruits", "apple.tmp")
	writeFile(t, "ref: refs/heads/main", directory, ".git", "HEAD")
	open(t, opendivdb.Config{Path: directory})
}

func TestOpenTrustsReadableHiddenDocument(t *testing.T) {
	for _, names := range [][2]string{{".settings", "main"}, {"Settings", ".main"}, {"Settings", "main.tmp"}} {
		config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
		write(t, open(t, config).Collection(names[0]), names[1], 1)
		writeFile(t, "damaged", config.Path, "Fruits", "apple")
		open(t, config)
		config.EncryptionKey = "another key"
		if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
			t.Errorf("Open with a wrong key and document %v returned %v, want ErrWrongKey", names, err)
		}
	}
}

func TestOpenFindsDocumentBehindOtherFiles(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	write(t, open(t, config).Collection("Fruits"), "apple", 1)
	for number := range 20 {
		writeFile(t, "a picture", config.Path, "Assets", strconv.Itoa(number)+".png")
	}
	open(t, config)
}

func TestOpenIgnoresMissingPermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read everything")
	}
	config := opendivdb.Config{Path: t.TempDir()}
	write(t, open(t, config).Collection("Fruits"), "apple", 1)
	forbiddenFolder, forbiddenFile := filepath.Join(config.Path, "Assets"), filepath.Join(config.Path, "Fruits", "apple")
	if err := errors.Join(os.Mkdir(forbiddenFolder, 0), os.Chmod(forbiddenFile, 0)); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(forbiddenFolder, 0o755)
	open(t, config)
}

func TestOpenChecksKeyOfLinkedCollection(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	if err := os.Symlink(t.TempDir(), filepath.Join(config.Path, "Fruits")); err != nil {
		t.Skip(err)
	}
	write(t, open(t, config).Collection("Fruits"), "apple", 1)
	config.EncryptionKey = "another key"
	if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Errorf("Open returned %v, want ErrWrongKey", err)
	}
}

type manifestEntry struct {
	Collection string          `json:"collection"`
	ID         string          `json:"id"`
	Data       json.RawMessage `json:"data"`
}

func TestSampleDatabases(t *testing.T) {
	for _, version := range []string{"v1", "v2", "v3"} {
		content, err := os.ReadFile(filepath.Join("testdata", version, "manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		var manifest struct {
			EncryptionKey, Salt string
			Plain, Encrypted    []manifestEntry
		}
		if err := json.Unmarshal(content, &manifest); err != nil {
			t.Fatal(err)
		}
		t.Run(version+" plain", func(t *testing.T) {
			testSampleDatabase(t, filepath.Join("testdata", version, "plain"), opendivdb.Config{}, manifest.Plain)
		})
		t.Run(version+" encrypted", func(t *testing.T) {
			config := opendivdb.Config{EncryptionKey: manifest.EncryptionKey, Salt: manifest.Salt}
			testSampleDatabase(t, filepath.Join("testdata", version, "encrypted"), config, manifest.Encrypted)
		})
	}
}

func testSampleDatabase(t *testing.T, source string, config opendivdb.Config, entries []manifestEntry) {
	config.Path = filepath.Join(t.TempDir(), "database")
	if err := os.CopyFS(config.Path, os.DirFS(source)); err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("the manifest has no documents")
	}
	database := open(t, config)
	countByCollection := map[string]int{}
	for _, entry := range entries {
		countByCollection[entry.Collection]++
		document := read(t, database.Collection(entry.Collection), entry.ID)
		if document.ID != entry.ID || document.Collection != entry.Collection || document.UpdatedAt.IsZero() {
			t.Errorf("%s/%s was read as %+v", entry.Collection, entry.ID, document)
		}
		var got, want any
		if err := errors.Join(document.DataTo(&got), json.Unmarshal(entry.Data, &want)); err != nil {
			t.Fatal(err)
		}
		if !equalJSON(t, got, want) {
			t.Errorf("%s/%s contains %v, want %v", entry.Collection, entry.ID, got, want)
		}
	}
	for collection, count := range countByCollection {
		documents, err := database.Collection(collection).Documents()
		if err != nil {
			t.Errorf("Documents of %q: %v", collection, err)
		}
		if len(documents) != count {
			t.Errorf("collection %q lists %v, want %d documents", collection, ids(documents), count)
		}
	}
	first := entries[0]
	write(t, database.Collection(first.Collection), first.ID, "rewritten")
	if got := string(read(t, open(t, config).Collection(first.Collection), first.ID).Data); got != `"rewritten"` {
		t.Errorf("rewritten document contains %s", got)
	}
}

func equalJSON(t *testing.T, first, second any) bool {
	t.Helper()
	firstText, firstErr := json.Marshal(first)
	secondText, secondErr := json.Marshal(second)
	if err := errors.Join(firstErr, secondErr); err != nil {
		t.Fatal(err)
	}
	return string(firstText) == string(secondText)
}

// After a power failure, files that were not flushed can be empty or full of zeros.
func TestLostFilesDoNotMakeTheKeyWrong(t *testing.T) {
	for name, config := range configurations {
		config.Path = t.TempDir()
		open(t, config)
		for number, content := range []string{"", "\x00\x00\x00\x00", strings.Repeat("\x00", 160)} {
			writeFile(t, content, config.Path, "Fruits", strconv.Itoa(number))
		}
		fruits := open(t, config).Collection("Fruits")
		if _, err := fruits.Document("0"); !errors.Is(err, opendivdb.ErrUnreadable) {
			t.Errorf("%s: Document of an empty file returned %v, want ErrUnreadable", name, err)
		}
		writeFile(t, "damaged", config.Path, "Fruits", "3")
		if _, err := opendivdb.Open(config); !errors.Is(err, opendivdb.ErrWrongKey) {
			t.Errorf("%s: with a damaged file, Open returned %v, want ErrWrongKey", name, err)
		}
	}
}
