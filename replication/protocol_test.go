package replication

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

func TestCutMessageIsAnError(t *testing.T) {
	sent := listAnswer{
		After: "apple", Through: "p\xffear", End: true, Count: 2,
		Entries: []listEntry{{FileName: "banana", ID: "banana", Fingerprint: [32]byte{1, 2, 3}}, {FileName: "p\xffear", Problem: "damaged"}},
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
