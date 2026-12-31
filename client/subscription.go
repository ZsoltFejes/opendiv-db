package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// The pause before connecting again starts with shortestPause and doubles until longestPause. It starts from the beginning after
// a connection that lasted for at least longestPause. A shorter one does not count as a success, because a server that breaks
// off each time would be asked for the complete result every second.
const (
	shortestPause = time.Second
	longestPause  = 10 * time.Second
	// longestRefusal is how long a subscription can be refused without a sign to the program. A connection that broke can occupy
	// its place on the server for another 45 seconds, so a refusal shortly after that means nothing.
	longestRefusal = time.Minute
)

// Subscription returns the result of a query each time it changes. It is safe for concurrent use.
//
// If the connection breaks, the subscription connects again by itself, for as long as that takes. Next waits meanwhile and gives
// no sign of it, and then returns the current result if it differs from the one returned last. A program that has to know
// whether the server can be reached can send another request, for example Database.Collections.
type Subscription struct {
	database   *Database
	collection string
	request    request

	// active ends with Unsubscribe and Close, and with the reason as its cause when connecting again cannot help.
	active       context.Context
	end          context.CancelCauseFunc
	unsubscribed atomic.Bool

	// latest has what arrived last, unless a call of Next has taken it. Only follow puts something into it.
	latest chan outcome
	// turn holds a value while a call of Next is active. It guards returned, and unlike a mutex it can be waited for together
	// with a context.
	turn chan struct{}
	// returned is what Next returned last. It is empty at first.
	returned outcome
}

// outcome is a result or the error of a failed query.
type outcome struct {
	documents []opendivdb.Document // nil only if there is an error
	err       error
	// first says that nothing arrived before on the same connection, so that it does not have to be a change.
	first bool
}

// repeats reports whether Next must not return the outcome after the one that it returned last.
func (o outcome) repeats(returned outcome) bool {
	if o.err != nil {
		return o.first && returned.err != nil && o.err.Error() == returned.err.Error()
	}
	return returned.documents != nil && slices.EqualFunc(o.documents, returned.documents, protocol.SameVersion)
}

func (q *Query) subscribe(ctx context.Context) (*Subscription, error) {
	request, err := q.request(protocol.SubscribePath)
	if err != nil {
		return nil, err
	}
	active, end := context.WithCancelCause(q.database.opened)
	connection, err := q.database.openStream(ctx, active, request)
	if err != nil {
		end(nil)
		return nil, err
	}
	subscription := &Subscription{
		database:   q.database,
		collection: q.collection,
		request:    request,
		active:     active,
		end:        end,
		latest:     make(chan outcome, 1),
		turn:       make(chan struct{}, 1),
	}
	go subscription.follow(connection)
	return subscription, nil
}

// Next returns the current result of the query on the first call. Later calls wait until the result differs from the one
// returned last, and skip results that were replaced in the meantime. A result differs if a document was added, removed
// or written again, or if the same documents are in another order.
//
// An error that is opendivdb.ErrSubscriptionClosed means that the subscription is over, and all later calls return the same. That
// is so after Unsubscribe, after Database.Close, when the error is ErrClosed too, and if trying again cannot help, for example
// because the password or the certificate is refused. The error is also the reason then, such as ErrWrongPassword.
//
// After every other error, the subscription goes on. Next returns the error of ctx when ctx ends. If the query fails, Next
// returns that error, and the next call waits for another change. If the folder of the collection was away when the
// server was started, for example because its volume is not mounted, Next returns the error once, and the subscription only learns
// that the folder is back when somebody uses the collection, for example with Database.Collections.
//
// If the folder goes away while the server runs, Next does not tell and goes on waiting. Database.Collections shows the problem.
// When the folder is there again, it can be necessary to start the server again.
//
// While the server cannot be reached, Next waits without a sign. If the server answers but refuses the subscription for about a
// minute, for example with ErrTooManySubscriptions, Next returns the reason once. The last result can be outdated then. The
// subscription goes on trying, and the next call returns the current result as soon as there is one, also if it did not change.
func (s *Subscription) Next(ctx context.Context) ([]opendivdb.Document, error) {
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
	case <-s.active.Done():
		return nil, s.ended(ctx)
	case <-ctx.Done():
		return nil, s.ended(ctx)
	}
	for {
		// A select with several ready cases picks one at random.
		if err := s.ended(ctx); err != nil {
			return nil, err
		}
		select {
		case latest := <-s.latest:
			if latest.repeats(s.returned) {
				continue
			}
			s.returned = latest
			return cloneDocuments(latest.documents), latest.err
		case <-s.active.Done():
		case <-ctx.Done():
		}
	}
}

// ended returns the reason why Next must not go on, or nil. That of the subscription comes first, because it cannot be undone.
func (s *Subscription) ended(ctx context.Context) error {
	if s.active.Err() == nil {
		return ctx.Err()
	}
	switch {
	case s.unsubscribed.Load():
		return opendivdb.ErrSubscriptionClosed
	case s.database.opened.Err() != nil:
		return isOver(ErrClosed)
	}
	return isOver(context.Cause(s.active))
}

// isOver adds to the reason that the subscription is over, so that a program can tell it from errors that can go away.
func isOver(reason error) error {
	return fmt.Errorf("%w: %w", reason, opendivdb.ErrSubscriptionClosed)
}

// Unsubscribe ends the subscription and every waiting call of Next. It can be called more than once. The server learns about it
// a moment later.
func (s *Subscription) Unsubscribe() {
	s.unsubscribed.Store(true)
	s.end(nil)
}

// follow reads all the time, so that the server never has to wait, and connects again until the subscription ends.
func (s *Subscription) follow(connection *stream) {
	var refused refusals
	for pause := shortestPause; ; pause = min(2*pause, longestPause) {
		if connection != nil {
			connected := time.Now()
			s.read(connection)
			connection.close()
			if time.Since(connected) >= longestPause {
				pause = shortestPause
			}
		}
		select {
		case <-time.After(pause):
		case <-s.active.Done():
			return
		}
		var err error
		if connection, err = s.database.openStream(s.active, s.active, s.request); staysRefused(err) {
			s.end(s.failed(err))
			return
		}
		if refused.areTooMany(err) {
			s.pass(outcome{err: s.failed(err), first: true})
		}
	}
}

// refusals are the attempts to connect again that were refused one after the other.
type refusals struct {
	since    time.Time // zero if there are none
	reported bool
}

// areTooMany takes the error of the latest attempt, or nil. It returns true once when the refusals have lasted for
// longestRefusal. An attempt without an answer ends them, because the server is away then.
func (r *refusals) areTooMany(err error) bool {
	if !errors.As(err, new(refusedError)) {
		*r = refusals{}
		return false
	}
	if r.since.IsZero() {
		r.since = time.Now()
	}
	if r.reported || time.Since(r.since) < longestRefusal {
		return false
	}
	r.reported = true
	return true
}

// read passes on what arrives on a connection, until that breaks, or until only a new one can bring the complete result.
func (s *Subscription) read(connection *stream) {
	// result is what the next difference applies to, or nil. The server knows when there is none, and sends a complete result.
	var result []opendivdb.Document
	// lost says that a complete result could not be read, so that the differences to it are of no use.
	lost := false
	for first := true; ; first = false {
		message, err := connection.next()
		var next []opendivdb.Document
		if err == nil {
			next, err = message.Apply(result)
		}
		switch {
		case err == nil:
			s.pass(outcome{documents: next, first: first})
		case message.Problem != nil:
			s.pass(outcome{err: s.failed(err), first: first})
		case result != nil || lost || !errors.Is(err, protocol.ErrInvalidMessage):
			return
		default:
			// Another connection would bring the same again. The next change is a reason to ask for the complete result.
			s.pass(outcome{err: s.failed(fmt.Errorf("%w: %w", errForeignAnswer, err)), first: first})
		}
		result, lost = next, err != nil && message.Problem == nil
	}
}

// pass replaces what no call of Next has taken yet.
func (s *Subscription) pass(latest outcome) {
	select {
	case <-s.latest:
	default:
	}
	s.latest <- latest
}

func (s *Subscription) failed(err error) error {
	return fmt.Errorf("subscription to %s: %w", s.collection, err)
}

// staysRefused reports whether trying again would bring the same error, because the server refuses exactly this request, or
// because it is not the right server. Everything else can get better: a server that is restarting, too many subscriptions
// because others were faster, or something else that answers in the meantime.
func staysRefused(err error) bool {
	if errors.Is(err, errForeignAnswer) {
		return false
	}
	for _, refusal := range []error{ErrWrongPassword, ErrTooLarge, opendivdb.ErrInvalidFilter, opendivdb.ErrInvalidName, protocol.ErrInvalidMessage} {
		if errors.Is(err, refusal) {
			return true
		}
	}
	return errors.As(err, new(*tls.CertificateVerificationError))
}

// cloneDocuments returns nil only for nil.
func cloneDocuments(documents []opendivdb.Document) []opendivdb.Document {
	clones := slices.Clone(documents)
	for index := range clones {
		clones[index].Data = bytes.Clone(clones[index].Data)
	}
	return clones
}
