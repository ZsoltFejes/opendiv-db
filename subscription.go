package opendivdb

import (
	"bytes"
	"context"
	"slices"
	"sync"
)

// Subscription returns the result of a query each time it changes. It is safe for concurrent use.
type Subscription struct {
	query *Query
	// changed holds a value if the collection changed since the query last ran.
	changed   chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	stop      func()

	// turn holds a value while a call of Next is active. It guards previous, and unlike a mutex it can be waited for
	// together with a context.
	turn chan struct{}
	// previous is the last result returned. It is nil before the first result and after an error, so that the next
	// result is returned whatever it is.
	previous []Document
}

func newSubscription(query *Query) (*Subscription, error) {
	changed, stop, err := query.repository.listen(query.collection)
	if err != nil {
		return nil, err
	}
	subscription := &Subscription{query: query, changed: changed, closed: make(chan struct{}), stop: stop, turn: make(chan struct{}, 1)}
	subscription.runAgain() // The first call of Next returns the current result.
	return subscription, nil
}

// Next returns the current result of the query on the first call. Later calls wait until the result differs from the one
// returned last, and skip results that were replaced in the meantime. A result differs if a document was added, removed
// or written again, or if the same documents are in another order.
//
// Next returns the error of ctx when ctx ends, ErrSubscriptionClosed after Unsubscribe, and ErrClosed after the database was
// closed. If the query fails, Next returns that error, and the next call waits for another change.
//
// If the folder of the collection was away when the database was opened, for example because its volume is not mounted, Next returns the
// error once. The collection is only opened when somebody uses it, for example with Database.Collections. Until then, the subscription does
// not learn that the folder is back. If the folder goes away while the database is open, Next does not tell and goes on waiting.
// Database.Collections shows the problem. When the folder is there again, it can be necessary to open the database again.
func (s *Subscription) Next(ctx context.Context) ([]Document, error) {
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
	case <-s.closed:
		return nil, s.ended(ctx)
	case <-s.query.repository.lifetime.ended:
		return nil, s.ended(ctx)
	case <-ctx.Done():
		return nil, s.ended(ctx)
	}
	for {
		if err := s.waitForChange(ctx); err != nil {
			return nil, err
		}
		documents, err := s.query.run(func() error { return s.ended(ctx) })
		if ended := s.ended(ctx); err != nil && ended != nil {
			s.runAgain() // The change was not returned, so it is still waiting for the next call.
			return nil, ended
		}
		if err != nil {
			s.previous = nil
			return nil, err
		}
		if s.previous != nil && slices.EqualFunc(documents, s.previous, sameVersion) {
			continue
		}
		s.previous = cloneDocuments(documents)
		return documents, nil
	}
}

// ended returns the reason why Next must not go on, or nil. Unsubscribe comes first, because it cannot be undone.
func (s *Subscription) ended(ctx context.Context) error {
	select {
	case <-s.closed:
		return ErrSubscriptionClosed
	default:
	}
	if err := s.query.repository.lifetime.check(); err != nil {
		return err
	}
	return ctx.Err()
}

// waitForChange asks ended first, because a select with several ready cases picks one at random.
func (s *Subscription) waitForChange(ctx context.Context) error {
	if err := s.ended(ctx); err != nil {
		return err
	}
	select {
	case <-s.changed:
		return nil
	case <-s.closed:
	case <-s.query.repository.lifetime.ended:
	case <-ctx.Done():
	}
	return s.ended(ctx)
}

// runAgain makes the next call of Next run the query without waiting for a change.
func (s *Subscription) runAgain() {
	setFlag(s.changed)
}

// Unsubscribe ends the subscription and every waiting call of Next. It can be called more than once.
func (s *Subscription) Unsubscribe() {
	s.closeOnce.Do(func() {
		s.stop()
		close(s.closed)
	})
}

func sameVersion(first, second Document) bool {
	return first.Collection == second.Collection && first.ID == second.ID && first.UpdatedAt.Equal(second.UpdatedAt) && bytes.Equal(first.Data, second.Data)
}

// cloneDocuments never returns nil.
func cloneDocuments(documents []Document) []Document {
	clones := make([]Document, 0, len(documents))
	for _, document := range documents {
		clones = append(clones, document.clone())
	}
	return clones
}
