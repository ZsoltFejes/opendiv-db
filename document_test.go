package opendivdb

import (
	"testing"
	"time"
)

// JSON replaces bytes that are not valid UTF-8, so the ID in such a file differs from its name.
func TestDecodeDocumentWithInvalidUTF8InID(t *testing.T) {
	const id = "a\xff\xfeb"
	content, err := encodeDocument(Document{ID: id, Collection: "Fruits", UpdatedAt: time.Now(), Data: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeDocument("Fruits", id, content); err != nil {
		t.Errorf("decodeDocument: %v", err)
	}
}
