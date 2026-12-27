package opendivdb

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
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

func newDocument(collection, id string, value any) (Document, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return Document{}, fmt.Errorf("converting value for document %s/%s: %w", collection, id, err)
	}
	// Rounding removes the monotonic clock reading, which a document read from disk does not have.
	return Document{ID: id, Collection: collection, UpdatedAt: time.Now().UTC().Round(0), Data: data}, nil
}

func (d Document) clone() Document {
	d.Data = bytes.Clone(d.Data)
	return d
}

func encodeDocument(document Document) ([]byte, error) {
	content, err := json.MarshalIndent(document, "", "\t")
	if err != nil {
		return nil, fmt.Errorf("encoding document %s/%s: %w", document.Collection, document.ID, err)
	}
	return content, nil
}

// decodeDocument takes the collection as an argument, because documents written by version 1 do not contain it.
func decodeDocument(collection string, content []byte) (Document, error) {
	var document Document
	if err := json.Unmarshal(content, &document); err != nil {
		return Document{}, err
	}
	if document.ID == "" || document.Data == nil {
		return Document{}, errors.New("not a document")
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
