package client

import (
	"bytes"
	"context"
	"fmt"
	"net/http"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// Query selects documents of one collection. It is safe for concurrent use. Its methods return a new Query and leave the
// old one as it is.
type Query struct {
	database   *Database
	collection string
	wanted     protocol.Query
	// invalid says why the value of the filter cannot be sent, or is nil.
	invalid error
}

// OrderBy returns a query that sorts the documents by a field at the top level. Documents without the field, or with
// null in it, are left out. Those with the same value are sorted by ID, always ascending. The last call counts.
//
// Numbers are compared exactly, up to about 150 digits, and false comes before true. Texts are compared as times if all
// of them are times in RFC 3339 format. If the documents have different types in the field, or an object or a list, the
// query returns opendivdb.ErrInvalidFilter.
func (q *Query) OrderBy(field string, direction opendivdb.Direction) *Query {
	changed := *q
	changed.wanted.OrderBy = &protocol.Order{Field: field, Direction: direction}
	return &changed
}

// Limit returns a query for the first documents only, at most count. A count below 1 is an opendivdb.ErrInvalidFilter. The
// last call counts.
func (q *Query) Limit(count int) *Query {
	changed := *q
	changed.wanted.Limit = &count
	return &changed
}

// After returns a query for the documents that come after document, which is usually the last one of an earlier result.
// The query must have an order, and document the field that it sorts by, otherwise it returns opendivdb.ErrInvalidFilter. Only
// the ID and the data in document count, so it does not matter whether it was changed or deleted since. The last call
// counts.
func (q *Query) After(document opendivdb.Document) *Query {
	changed := *q
	changed.wanted.After = &protocol.Start{ID: document.ID, Data: bytes.Clone(document.Data)}
	return &changed
}

// Documents returns the documents that match. It returns opendivdb.ErrInvalidFilter if the filter, order, limit or start
// cannot be applied, for example because a document has a string where the filter has a number.
func (q *Query) Documents(ctx context.Context) ([]opendivdb.Document, error) {
	documents, err := q.documents(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading documents of %s: %w", q.collection, err)
	}
	return documents, nil
}

func (q *Query) documents(ctx context.Context) ([]opendivdb.Document, error) {
	message, err := q.request(protocol.QueryPath)
	if err != nil {
		return nil, err
	}
	var answer protocol.DocumentsAnswer
	if err := q.database.ask(ctx, message, &answer); err != nil {
		return nil, err
	}
	if answer.Documents == nil {
		return nil, errForeignAnswer
	}
	return answer.Restore(), nil
}

// Subscribe returns a Subscription to the documents that match, as soon as the server has accepted it. ctx is only for that: the
// subscription goes on until Unsubscribe or Database.Close is called, or until trying again cannot help, see Subscription.Next. If
// the server has as many subscriptions as it allows, Subscribe returns ErrTooManySubscriptions.
func (q *Query) Subscribe(ctx context.Context) (*Subscription, error) {
	subscription, err := q.subscribe(ctx)
	if err != nil {
		return nil, fmt.Errorf("subscribing to %s: %w", q.collection, err)
	}
	return subscription, nil
}

// request returns the query as a request for one of the two paths that take one.
func (q *Query) request(path string) (request, error) {
	if q.invalid != nil {
		return request{}, q.invalid
	}
	names, err := namesOf(q.collection)
	if err != nil {
		return request{}, err
	}
	var body bytes.Buffer
	if err := protocol.Encode(&body, q.wanted); err != nil {
		return request{}, err
	}
	return request{method: http.MethodPost, path: path, names: names, body: body.Bytes()}, nil
}
