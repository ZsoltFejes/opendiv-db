package replication

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func openDatabase(t testing.TB, config opendivdb.Config) *opendivdb.Database {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	database, err := opendivdb.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	return database
}

// sampleDatabases returns a copy of each database in testdata, by version and kind.
func sampleDatabases(t testing.TB) map[string]*opendivdb.Database {
	t.Helper()
	databases := make(map[string]*opendivdb.Database)
	for _, version := range []string{"v1", "v2", "v3"} {
		folder := filepath.Join("..", "testdata", version)
		content, err := os.ReadFile(filepath.Join(folder, "manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		var manifest struct{ EncryptionKey, Salt string }
		if err := json.Unmarshal(content, &manifest); err != nil {
			t.Fatal(err)
		}
		for kind, config := range map[string]opendivdb.Config{
			"plain": {}, "encrypted": {EncryptionKey: manifest.EncryptionKey, Salt: manifest.Salt},
		} {
			config.Path = filepath.Join(t.TempDir(), "database")
			if err := os.CopyFS(config.Path, os.DirFS(filepath.Join(folder, kind))); err != nil {
				t.Fatal(err)
			}
			databases[version+" "+kind] = openDatabase(t, config)
		}
	}
	return databases
}

// writeFile puts a file into a database folder without the library.
func writeFile(t testing.TB, folder, collection, id, content string) {
	t.Helper()
	path := filepath.Join(folder, collection, id)
	if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, []byte(content), 0o644)); err != nil {
		t.Fatal(err)
	}
}

func TestFingerprintSurvivesStoring(t *testing.T) {
	databases := sampleDatabases(t)
	folder := t.TempDir()
	for id, data := range map[string]string{
		"html":          `"<a href='x'>&</a>"`,
		"separator":     "\"\u2028 and \u2029\"",
		"escaped":       `"\u003c \u2028 \/ \u00e9"`,
		"large number":  `123456789012345678901234567890`,
		"exact decimal": `1.10e+2`,
		"repeated":      `{"b": 1, "a": 2, "b": 3}`,
		"spaces":        " {\n\t\"a\" : [ 1 , 2 ]\r\n} ",
		"invalid UTF-8": "\"a\xffb\"",
		"null":          `null`,
	} {
		writeFile(t, folder, "Unusual", id, `{"ID": "`+id+`", "Collection": "Unusual", "UpdatedAt": "2024-05-01T12:00:00.123456789+02:00", "Data": `+data+`}`)
	}
	writeFile(t, folder, "Unusual", "no data", `{"ID": "no data", "Collection": "Unusual"}`)
	databases["unusual"] = openDatabase(t, opendivdb.Config{Path: folder})

	for name, database := range databases {
		replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: t.TempDir(), EncryptionKey: "another key"})
		if err != nil {
			t.Fatal(err)
		}
		collections, err := database.Collections()
		if err != nil {
			t.Fatal(err)
		}
		compared := 0
		for _, collection := range collections {
			for document, err := range database.Collection(collection.Name).All() {
				if err != nil {
					t.Logf("%s: %v", name, err)
					continue
				}
				if err := replica.Store(document.Document); err != nil {
					t.Errorf("%s: Store: %v", name, err)
				}
				stored, err := replica.Database().Collection(collection.Name).Stored(document.ID)
				if err != nil {
					t.Errorf("%s: Stored: %v", name, err)
				}
				if fingerprint(stored) != fingerprint(document.Document) {
					t.Errorf("%s: %s/%s has another fingerprint after storing:\n%s\n%s", name, collection.Name, document.ID, document.Data, stored.Data)
				}
				compared++
			}
		}
		if compared < 3 {
			t.Errorf("%s: only %d documents were compared", name, compared)
		}
	}
}

func TestFingerprintDiffers(t *testing.T) {
	document := opendivdb.Document{ID: "apple", Collection: "Fruits", UpdatedAt: time.Unix(1_700_000_000, 5), Data: json.RawMessage(`11`)}
	want := fingerprint(document)
	for name, change := range map[string]func(document *opendivdb.Document){
		"ID":                       func(document *opendivdb.Document) { document.ID = "Apple" },
		"seconds":                  func(document *opendivdb.Document) { document.UpdatedAt = document.UpdatedAt.Add(time.Second) },
		"nanoseconds":              func(document *opendivdb.Document) { document.UpdatedAt = document.UpdatedAt.Add(1) },
		"data":                     func(document *opendivdb.Document) { document.Data = json.RawMessage(`12`) },
		"a digit moved to the ID":  func(document *opendivdb.Document) { document.ID, document.Data = "apple1", json.RawMessage(`1`) },
		"the same number as text":  func(document *opendivdb.Document) { document.Data = json.RawMessage(`"11"`) },
		"other data without a sum": func(document *opendivdb.Document) { document.Data = json.RawMessage(strings.Repeat("1", 200)) },
	} {
		changed := document
		change(&changed)
		if fingerprint(changed) == want {
			t.Errorf("another %s has the same fingerprint", name)
		}
	}
	// Without the length of the ID, both would be the same bytes in a row.
	first := opendivdb.Document{ID: "a", UpdatedAt: time.Unix(1, 0), Data: json.RawMessage(`11`)}
	second := opendivdb.Document{ID: "a\x00", UpdatedAt: time.Unix(256, '1'), Data: json.RawMessage(`1`)}
	if fingerprint(first) == fingerprint(second) {
		t.Error("two documents with different IDs have the same fingerprint")
	}
	sameTime := document
	sameTime.UpdatedAt = document.UpdatedAt.In(time.FixedZone("somewhere", 3600))
	if fingerprint(sameTime) != want {
		t.Error("the same time in another zone has another fingerprint")
	}
}
