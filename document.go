package opendivdb

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/names"
)

// Document is a stored value and what the database knows about it.
type Document struct {
	ID         string    `json:"ID"`
	Collection string    `json:"Collection"`
	UpdatedAt  time.Time `json:"Updated_at"` // UpdatedAt is always in UTC.
	// Data is the value as compact JSON.
	Data json.RawMessage `json:"Data"`
}

// DataTo stores the value of the document in target, which must be a pointer.
func (d Document) DataTo(target any) error {
	if err := json.Unmarshal(d.Data, target); err != nil {
		return fmt.Errorf("reading data of document %s/%s: %w", d.Collection, d.ID, err)
	}
	return nil
}

func (d Document) clone() Document {
	d.Data = bytes.Clone(d.Data)
	return d
}

// misnamedError reports a file that contains the document id, which has another name.
type misnamedError struct {
	id string
}

func (e *misnamedError) Error() string {
	return fmt.Sprintf("the file contains the document %q", e.id)
}

func encodeDocument(document Document) ([]byte, error) {
	content, err := json.MarshalIndent(document, "", "\t")
	if err != nil {
		return nil, fmt.Errorf("encoding document %s/%s: %w", document.Collection, document.ID, err)
	}
	return content, nil
}

// decodeDocument reads the content of the file id in collection. The collection is taken from the folder, because
// documents written by version 1 do not contain it. A file that holds a document with another ID was copied or swapped
// outside the database, so it is rejected instead of being returned as something it is not.
func decodeDocument(collection, id string, content []byte) (Document, error) {
	var document Document
	if err := json.Unmarshal(content, &document); err != nil {
		return Document{}, err
	}
	if document.ID == "" || document.Data == nil {
		return Document{}, errors.New("not a document")
	}
	if names.Key(document.ID) != names.Key(id) {
		return Document{}, &misnamedError{id: document.ID}
	}
	var data bytes.Buffer
	if err := json.Compact(&data, document.Data); err != nil {
		return Document{}, err
	}
	document.Collection = collection
	document.UpdatedAt = document.UpdatedAt.UTC()
	document.Data = data.Bytes()
	return document, nil
}
