package replication

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// openDatabase closes the database when the test ends.
func openDatabase(t testing.TB, config opendivdb.Config) *opendivdb.Database {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	database, err := opendivdb.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Logf("closing the database: %v", err) // Some tests make this impossible.
		}
	})
	return database
}

func openReplica(t testing.TB, config opendivdb.Config) *opendivdb.Replica {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	replica, err := opendivdb.OpenReplica(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	return replica
}

func TestFingerprintSurvivesStoring(t *testing.T) {
	first, second := openReplica(t, opendivdb.Config{}), openReplica(t, opendivdb.Config{EncryptionKey: "another key with 26 letters"})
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
		for _, updated := range []time.Time{
			time.Date(2024, 5, 1, 12, 0, 0, 123_456_789, time.FixedZone("somewhere", 7200)), {}, time.Date(10_000, 1, 1, 0, 59, 59, 0, time.UTC),
		} {
			document := opendivdb.Document{Collection: "Unusual", ID: id, UpdatedAt: updated, Data: json.RawMessage(data)}
			want := fingerprint(document)
			for number, replica := range []*opendivdb.Replica{first, second} {
				if err := replica.Store(document); err != nil {
					t.Fatalf("%s: Store: %v", id, err)
				}
				stored, err := replica.Database().Collection("Unusual").Document(id)
				if err != nil {
					t.Fatalf("%s: Document: %v", id, err)
				}
				if fingerprint(stored) != want {
					t.Errorf("%s of %v has another fingerprint in copy %d: %s, %v", id, updated, number+1, stored.Data, stored.UpdatedAt)
				}
				document = stored
			}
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
		"space behind the data":    func(document *opendivdb.Document) { document.Data = json.RawMessage(`11 `) },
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
