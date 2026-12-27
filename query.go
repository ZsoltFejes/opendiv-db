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

// Query selects documents of one collection. It is safe for concurrent use.
type Query struct {
	repository *repository
	collection string
	matcher    matcher
}

// Documents returns the documents that match. It returns ErrInvalidFilter if the filter cannot be applied, for example
// because a document has a string where the filter has a number.
func (q *Query) Documents() ([]Document, error) {
	return q.run(func() error { return nil })
}

// run stops with the error of ended as soon as it returns one.
func (q *Query) run(ended func() error) ([]Document, error) {
	if err := q.matcher.validate(); err != nil {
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
	return matching, nil
}

// Subscribe returns a Subscription to the documents that match.
func (q *Query) Subscribe() (*Subscription, error) {
	if err := q.matcher.validate(); err != nil {
		return nil, err
	}
	return newSubscription(q)
}
