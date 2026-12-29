package opendivdb

import (
	"bytes"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Collection is a named group of documents. It is safe for concurrent use.
type Collection struct {
	repository *repository
	name       string
}

// Add stores value as a new document with a random ID.
func (c *Collection) Add(value any) (Document, error) {
	return c.Write(uuid.NewString(), value)
}

// Write stores value as the document called id and replaces what was there before. The value must be convertible to JSON, which can have at
// most 1 GiB. Bytes of texts that are not valid UTF-8 are replaced by U+FFFD.
//
// The ID can be any text with 1 to 1,024 bytes of valid UTF-8.
func (c *Collection) Write(id string, value any) (Document, error) {
	data, err := c.encode(id, value)
	if err != nil {
		return Document{}, err
	}
	return c.repository.write(c.name, id, data)
}

// WriteIfUnchanged does the same as Write if the document is still the version previous, which an earlier call returned.
// Otherwise, for example because it was deleted since, WriteIfUnchanged returns ErrChanged and changes nothing. An empty
// previous means that the document must not exist yet.
//
// If the document is damaged, WriteIfUnchanged returns ErrUnreadable.
func (c *Collection) WriteIfUnchanged(id string, previous Document, value any) (Document, error) {
	data, err := c.encode(id, value)
	if err != nil {
		return Document{}, err
	}
	return c.repository.writeIfUnchanged(c.name, id, previous, data)
}

// Document returns the document called id, or ErrNotFound if it does not exist. If it is damaged, or may have been in a damaged file, the
// error is a DamageError.
func (c *Collection) Document(id string) (Document, error) {
	return c.repository.read(c.name, id)
}

// Documents returns all documents in the order of their IDs. A collection that does not exist has none.
func (c *Collection) Documents() ([]Document, error) {
	return c.all().Documents()
}

// Delete removes the document called id. Deleting a document that does not exist is not an error.
func (c *Collection) Delete(id string) error {
	return c.repository.delete(c.name, id)
}

// Where returns a query for the documents whose field compares to value as operator says. Only fields at the top level
// can be used. Numbers, strings and times can be compared with every operator, bools with Equal and NotEqual. A time
// value is compared to fields that contain a time in RFC 3339 format.
func (c *Collection) Where(field string, operator Operator, value any) *Query {
	return &Query{repository: c.repository, collection: c.name, matcher: newFilter(field, operator, value)}
}

// OrderBy returns a query for all documents that have the field, sorted by it. See Query.OrderBy.
func (c *Collection) OrderBy(field string, direction Direction) *Query {
	return c.all().OrderBy(field, direction)
}

// Limit returns a query for the first documents, at most count. See Query.Limit.
func (c *Collection) Limit(count int) *Query {
	return c.all().Limit(count)
}

// Subscribe returns a Subscription to all documents.
func (c *Collection) Subscribe() (*Subscription, error) {
	return c.all().Subscribe()
}

func (c *Collection) encode(id string, value any) (json.RawMessage, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("converting value for document %s/%s: %w", c.name, id, err)
	}
	if !utf8.Valid(data) {
		// The encoder takes over the bytes of a value that is JSON already.
		data = bytes.Map(func(char rune) rune { return char }, data) // An invalid byte comes as U+FFFD.
	}
	return data, nil
}

func (c *Collection) all() *Query {
	return &Query{repository: c.repository, collection: c.name, matcher: everything{}}
}
