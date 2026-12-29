package protocol

import (
	"encoding/json"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// Document is an opendivdb.Document on its way between server and client. It is a type of its own, so that the format of the
// files can change without the messages. Go converts one into the other only while both have the same fields: whoever adds one
// to the package has to decide here whether clients get it.
type Document struct {
	ID         string          `json:"ID"`
	Collection string          `json:"Collection"`
	UpdatedAt  time.Time       `json:"Updated_at"`
	Data       json.RawMessage `json:"Data"`
}

// DocumentOf returns the message for document. The two share the data.
func DocumentOf(document opendivdb.Document) Document {
	return Document(document)
}

// Restore returns the document that was given to DocumentOf.
func (d Document) Restore() opendivdb.Document {
	return opendivdb.Document(d)
}

// Start is the document that a query starts after, with only what counts for that. A program can also put a time into the
// document that could not be sent.
type Start struct {
	ID   string          `json:"ID"`
	Data json.RawMessage `json:"Data"`
}
