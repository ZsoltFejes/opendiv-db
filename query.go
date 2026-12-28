package opendivdb

// matcher decides which documents belong to the result of a query.
type matcher interface {
	validate() error
	matches(document Document) (bool, error)
}

// everything matches all documents.
type everything struct{}

func (everything) validate() error                { return nil }
func (everything) matches(Document) (bool, error) { return true, nil }

// Query selects documents of one collection. It is safe for concurrent use. Its methods return a new Query and leave the
// old one as it is.
type Query struct {
	repository  *repository
	collection  string
	matcher     matcher
	arrangement arrangement
}

// OrderBy returns a query that sorts the documents by a field at the top level. Documents without the field, or with
// null in it, are left out. Those with the same value are sorted by ID, always ascending. The last call counts.
//
// Numbers are compared exactly, up to about 150 digits, and false comes before true. Texts are compared as times if all
// of them are times in RFC 3339 format. If the documents have different types in the field, or an object or a list, the query returns
// ErrInvalidFilter.
func (q *Query) OrderBy(field string, direction Direction) *Query {
	changed := *q
	changed.arrangement.order = &order{field: field, direction: direction}
	return &changed
}

// Limit returns a query for the first documents only, at most count. A count below 1 is an ErrInvalidFilter. The last
// call counts.
func (q *Query) Limit(count int) *Query {
	changed := *q
	changed.arrangement.limit = &count
	return &changed
}

// After returns a query for the documents that come after document, which is usually the last one of an earlier result.
// The query must have an order, and document the field that it sorts by, otherwise it returns ErrInvalidFilter. Only the
// ID and the data in document count, so it does not matter whether it was changed or deleted since. The last call
// counts.
func (q *Query) After(document Document) *Query {
	changed := *q
	start := document.clone()
	changed.arrangement.after = &start
	return &changed
}

func (q *Query) validate() error {
	if err := q.matcher.validate(); err != nil {
		return err
	}
	return q.arrangement.validate()
}

// Documents returns the documents that match. It returns ErrInvalidFilter if the filter, order, limit or start
// cannot be applied, for example because a document has a string where the filter has a number.
func (q *Query) Documents() ([]Document, error) {
	return q.run(func() error { return nil })
}

// run stops with the error of ended as soon as it returns one.
func (q *Query) run(ended func() error) ([]Document, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	documents, err := q.repository.list(q.collection, ended)
	if err != nil {
		return nil, err
	}
	matching := make([]Document, 0, len(documents))
	for _, document := range documents {
		matches, err := q.matcher.matches(document)
		if err != nil {
			return nil, err
		}
		if matches {
			matching = append(matching, document)
		}
	}
	return q.arrangement.apply(matching)
}

// Subscribe returns a Subscription to the documents that match.
func (q *Query) Subscribe() (*Subscription, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	return newSubscription(q)
}
