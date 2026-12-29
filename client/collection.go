package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/google/uuid"
)

// longestName is the length of the longest ID, in bytes. It is more than any disk accepts for the name of a collection, which is 255
// characters of at most 4 bytes. Much longer names would not fit into the header of a request.
const longestName = 1 << 10

// Collection is a named group of documents. It is safe for concurrent use.
type Collection struct {
	database *Database
	name     string
}

// Add stores value as a new document with a random ID.
func (c *Collection) Add(ctx context.Context, value any) (opendivdb.Document, error) {
	return c.Write(ctx, uuid.NewString(), value)
}

// Write stores value as the document called id and replaces what was there before. The value must be convertible to JSON. If it
// is larger than the server allows, Write returns ErrTooLarge.
func (c *Collection) Write(ctx context.Context, id string, value any) (opendivdb.Document, error) {
	return c.save(ctx, id, value, request{})
}

// WriteIfUnchanged does the same as Write if the document is still the version previous, which an earlier call returned.
// Otherwise, for example because it was deleted since, WriteIfUnchanged returns opendivdb.ErrChanged and changes nothing. An
// empty previous means that the document must not exist yet.
func (c *Collection) WriteIfUnchanged(ctx context.Context, id string, previous opendivdb.Document, value any) (opendivdb.Document, error) {
	condition := request{condition: "If-Match", conditionValue: protocol.TagOf(previous)}
	if condition.conditionValue == protocol.TagOf(opendivdb.Document{}) {
		condition = request{condition: "If-None-Match", conditionValue: "*"}
	}
	return c.save(ctx, id, value, condition)
}

// save completes a request that has only a condition.
func (c *Collection) save(ctx context.Context, id string, value any, saving request) (opendivdb.Document, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return opendivdb.Document{}, fmt.Errorf("converting value for document %s/%s: %w", c.name, id, err)
	}
	saving.method, saving.body = http.MethodPut, data
	document, err := c.askForDocument(ctx, id, saving)
	if err != nil {
		return opendivdb.Document{}, fmt.Errorf("writing document %s/%s: %w", c.name, id, err)
	}
	return document, nil
}

// Document returns the document called id, or opendivdb.ErrNotFound if it does not exist.
func (c *Collection) Document(ctx context.Context, id string) (opendivdb.Document, error) {
	document, err := c.askForDocument(ctx, id, request{method: http.MethodGet})
	if err != nil {
		return opendivdb.Document{}, fmt.Errorf("reading document %s/%s: %w", c.name, id, err)
	}
	return document, nil
}

// askForDocument sends a request that is answered with the document.
func (c *Collection) askForDocument(ctx context.Context, id string, request request) (opendivdb.Document, error) {
	var answer protocol.Document
	err := c.askAboutDocument(ctx, id, request, &answer)
	if err == nil && answer.Data == nil {
		err = errForeignAnswer
	}
	return answer.Restore(), err
}

func (c *Collection) askAboutDocument(ctx context.Context, id string, request request, answer any) error {
	names, err := namesOf(c.name)
	if err != nil {
		return err
	}
	if err := checkName("document ID", id); err != nil {
		return err
	}
	names.Set(protocol.IDParameter, id)
	request.path, request.names = protocol.DocumentPath, names
	return c.database.ask(ctx, request, answer)
}

// Documents returns all documents. A collection that does not exist has none.
func (c *Collection) Documents(ctx context.Context) ([]opendivdb.Document, error) {
	return c.all().Documents(ctx)
}

// Subscribe returns a Subscription to all documents. See Query.Subscribe.
func (c *Collection) Subscribe(ctx context.Context) (*Subscription, error) {
	return c.all().Subscribe(ctx)
}

// Delete removes the document called id. Deleting a document that does not exist is not an error.
func (c *Collection) Delete(ctx context.Context, id string) error {
	if err := c.askAboutDocument(ctx, id, request{method: http.MethodDelete}, nil); err != nil {
		return fmt.Errorf("deleting document %s/%s: %w", c.name, id, err)
	}
	return nil
}

// Where returns a query for the documents whose field compares to value as operator says. Only fields at the top level
// can be used. Numbers, strings and times can be compared with every operator, bools with opendivdb.Equal and
// opendivdb.NotEqual. A time value is compared to fields that contain a time in RFC 3339 format.
func (c *Collection) Where(field string, operator opendivdb.Operator, value any) *Query {
	query := c.all()
	sent, err := protocol.NewValue(value)
	query.wanted.Where = &protocol.Filter{Field: field, Operator: operator, Value: sent}
	query.invalid = err
	return query
}

// OrderBy returns a query for all documents that have the field, sorted by it. See Query.OrderBy.
func (c *Collection) OrderBy(field string, direction opendivdb.Direction) *Query {
	return c.all().OrderBy(field, direction)
}

// Limit returns a query for the first documents, at most count. See Query.Limit.
func (c *Collection) Limit(count int) *Query {
	return c.all().Limit(count)
}

func (c *Collection) all() *Query {
	return &Query{database: c.database, collection: c.name}
}

// namesOf returns the parameters of a request that is about a collection.
func namesOf(collection string) (url.Values, error) {
	if err := checkName("collection", collection); err != nil {
		return nil, err
	}
	return url.Values{protocol.CollectionParameter: {collection}}, nil
}

// checkName finds the names that cannot be sent. What else is an invalid name is decided by the server.
func checkName(kind, name string) error {
	if len(name) > longestName {
		return fmt.Errorf("%w: %s of %d bytes", opendivdb.ErrInvalidName, kind, len(name))
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: %s %q is not valid UTF-8", opendivdb.ErrInvalidName, kind, name)
	}
	return nil
}
