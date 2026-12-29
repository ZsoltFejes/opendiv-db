package protocol_test

import (
	"encoding/json"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

var updatedAt = time.Date(2026, 12, 28, 10, 0, 0, 123456789, time.UTC)

func document(id, data string) opendivdb.Document {
	return opendivdb.Document{ID: id, Collection: "Messages", UpdatedAt: updatedAt, Data: json.RawMessage(data)}
}

func TestVersionSurvivesEncoding(t *testing.T) {
	inOtherZone := document("a", `{"Text":"<b>"}`)
	inOtherZone.UpdatedAt = updatedAt.In(time.FixedZone("", 3600))
	for name, before := range map[string]opendivdb.Document{
		"ordinary":       document("a", "{\"Text\":\"<&>\u2028\",\"Number\":9007199254740993}"),
		"no nanoseconds": {ID: "a", Data: json.RawMessage(`1`), UpdatedAt: time.Unix(0, 0).UTC()},
		"year 1":         {ID: "a", Data: json.RawMessage(`1`)},
		"year 9999":      {ID: "a", Data: json.RawMessage(`1`), UpdatedAt: time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)},
		"other zone":     inOtherZone,
	} {
		var after protocol.Document
		sendAndReceive(t, protocol.DocumentOf(before), &after)
		if first, second := protocol.VersionOf(before), protocol.VersionOf(after.Restore()); first != second {
			t.Errorf("%s: version %s became %s", name, first, second)
		}
	}
}

func TestVersionDependsOnEverything(t *testing.T) {
	original := document("a", `{"Number":1}`)
	later := document("a", `{"Number":1}`)
	later.UpdatedAt = updatedAt.Add(time.Nanosecond)
	muchLater := document("a", `{"Number":1}`)
	muchLater.UpdatedAt = updatedAt.Add(time.Second)
	inOtherCollection := document("a", `{"Number":1}`)
	inOtherCollection.Collection = "messages"
	// Together, the two names have the same letters as before.
	otherwiseSplit := document("sa", `{"Number":1}`)
	otherwiseSplit.Collection = "Message"
	version := protocol.VersionOf(original)
	if len(version) != 64 {
		t.Errorf("the version is %q, want 64 hexadecimal digits", version)
	}
	for name, other := range map[string]opendivdb.Document{
		"a nanosecond later": later,
		"a second later":     muchLater,
		"other data":         document("a", `{"Number":2}`),
		"other ID":           document("A", `{"Number":1}`),
		"other collection":   inOtherCollection,
		"names split":        otherwiseSplit,
		"no document":        {},
	} {
		if protocol.VersionOf(other) == version {
			t.Errorf("%s: the version is the same", name)
		}
	}
}
