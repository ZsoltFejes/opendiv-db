package replication

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func TestCutMessageIsAnError(t *testing.T) {
	sent := listAnswer{
		After: opendivdb.PlaceOf("apple"), Through: opendivdb.PlaceOf("p\xffear"), End: true, Count: 3,
		Entries: []listEntry{{ID: "banana", Fingerprint: [32]byte{1, 2, 3}}},
		Damage:  []problem{{Text: "damaged", IsDamage: true, ID: "p\xffear"}, {Text: "a part", IsDamage: true, First: 5, Last: 1<<64 - 1}},
	}
	var encoded bytes.Buffer
	if err := writeMessage(&encoded, sent); err != nil {
		t.Fatal(err)
	}
	var received listAnswer
	if err := readMessage(bytes.NewReader(encoded.Bytes()), &received); err != nil || !reflect.DeepEqual(received, sent) {
		t.Errorf("received %+v, %v, want %+v", received, err, sent)
	}
	for length := range encoded.Len() {
		if err := readMessage(bytes.NewReader(encoded.Bytes()[:length]), new(listAnswer)); err == nil {
			t.Errorf("a message cut after %d of %d bytes was accepted", length, encoded.Len())
		}
	}
}

// Whoever reads the status of the backup sees the text from the main copy, and programs find out what is damaged.
func TestProblemKeepsTheError(t *testing.T) {
	for name, err := range map[string]error{
		"document": &opendivdb.DamageError{Collection: "Fruits", ID: "apple"},
		"part":     &opendivdb.DamageError{Collection: "Fruits", First: 5, Last: 1<<64 - 1},
		"details":  fmt.Errorf("%w, because of the data files [3]", &opendivdb.DamageError{Collection: "Fruits", ID: "apple"}),
		"another":  fmt.Errorf("looking: %w", &opendivdb.DamageError{Collection: "Fruits", ID: "apple"}),
	} {
		received := problemOf(err).inCollection("Fruits")
		got, isDamage := errors.AsType[*opendivdb.DamageError](received)
		want, _ := errors.AsType[*opendivdb.DamageError](err)
		if !isDamage || !reflect.DeepEqual(got, want) || !errors.Is(received, opendivdb.ErrUnreadable) {
			t.Errorf("%s: received %#v, want %#v", name, got, want)
		}
		if !strings.Contains(received.Error(), err.Error()) || name != "another" && received.Error() != err.Error() {
			t.Errorf("%s: received %q, want %q", name, received, err)
		}
	}
	received := problemOf(opendivdb.ErrUnavailable).inCollection("Fruits")
	if errors.Is(received, opendivdb.ErrUnreadable) || received.Error() != opendivdb.ErrUnavailable.Error() {
		t.Errorf("received %v, which is no damage", received)
	}
}

// Everything in a document must arrive exactly as it was, or its fingerprint would change.
func TestItemKeepsTheDocument(t *testing.T) {
	document := opendivdb.Document{
		ID: "\xffapple", Collection: "Fru\xffits", UpdatedAt: time.Unix(-62_135_596_800, 123_456_789).UTC(), Data: json.RawMessage(`"<\u003c"`),
	}
	var encoded bytes.Buffer
	if err := writeMessage(&encoded, documentItem(document)); err != nil {
		t.Fatal(err)
	}
	var received item
	if err := readMessage(&encoded, &received); err != nil {
		t.Fatal(err)
	}
	if got := received.document(); !reflect.DeepEqual(got, document) {
		t.Errorf("received %+v, want %+v", got, document)
	}
}
