package opendivdb

import (
	"bytes"
	"encoding/json"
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

func (d Document) clone() Document {
	d.Data = bytes.Clone(d.Data)
	return d
}
