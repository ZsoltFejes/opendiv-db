package server

import (
	"context"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// calculationsAtOnce is how many queries can run at the same time. Each needs memory for its whole collection, however short its
// result is, so without a limit, many clients that connect at once could use up all of it. With a lower number, many clients
// wait much longer for each other. With a higher one, the memory grows faster than the time gets shorter.
//
// Queries that run again after a change are not counted, because Subscription.Next waits for the change and runs the query in
// one step.
const calculationsAtOnce = 8

// calculate runs a query as soon as there is a place for it, or returns the error of ctx if that ends before. The query must
// wait only for the database, and not for a change or a client.
func (s *session) calculate(ctx context.Context, query func() ([]opendivdb.Document, error)) ([]opendivdb.Document, error) {
	select {
	case s.calculations <- struct{}{}:
		defer func() { <-s.calculations }()
		return query()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
