package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// subscribe answers with the result of a query, and then with each change of it, until the client leaves or the server stops.
func (s *Server) subscribe(exchange *exchange, names names) error {
	selected, err := s.selected(exchange, names)
	if err != nil {
		return err
	}
	return exchange.follow(selected)
}

// follow takes a place for a subscription and answers with its results. It returns an error only if there is no subscription.
func (e *exchange) follow(selected selection) error {
	places := e.session.subscriptions
	select {
	case places <- struct{}{}:
		defer func() { <-places }()
	default:
		return fmt.Errorf("%w: the server allows %d", protocol.ErrTooManySubscriptions, cap(places))
	}
	subscription, err := selected.Subscribe()
	if err != nil {
		return err
	}
	defer subscription.Unsubscribe()
	first := true
	e.sendResults(func(ctx context.Context) ([]opendivdb.Document, error) {
		if !first {
			return subscription.Next(ctx) // It waits for a change, and must not keep a place meanwhile.
		}
		first = false
		return e.session.calculate(ctx, func() ([]opendivdb.Document, error) { return subscription.Next(ctx) })
	})
	return nil
}

// sendResults sends a message for each result or error of next. It never returns: when the client has left or the server stops,
// it breaks off the answer. An ordinary end would look as if there were nothing more to come.
func (e *exchange) sendResults(next func(ctx context.Context) ([]opendivdb.Document, error)) {
	ctx, cancel := context.WithCancel(e.request.Context())
	defer cancel()
	defer whenEnded(e.session.serving, func() {
		cancel()
		e.breakOff()
	})()

	e.writer.Header().Set("Content-Type", protocol.SubscriptionType)
	answer := &answerWriter{exchange: e, status: http.StatusOK}
	// The client learns that the server has accepted, although the first result can take a while.
	answer.start()
	answer.flush()
	var previous []opendivdb.Document // nil if the client has no result that the next one could be compared with
	for {
		documents, err := next(ctx)
		if ctx.Err() != nil {
			panic(http.ErrAbortHandler)
		}
		if err == nil {
			err = answer.sendNext(protocol.Difference(previous, documents))
		}
		if err != nil {
			_, problem := e.problemOf(err)
			documents = nil
			_ = answer.sendNext(protocol.Message{Problem: &problem}) // A problem can always be encoded.
		}
		if errors.Is(err, opendivdb.ErrClosed) {
			<-ctx.Done() // Each later call would return the same at once.
			panic(http.ErrAbortHandler)
		}
		previous = documents
	}
}

// sendNext sends one of several messages. It returns an error only if the message cannot be encoded, and nothing was sent then.
func (w *answerWriter) sendNext(message protocol.Message) error {
	if err := protocol.Encode(w, message); err != nil && !w.broken {
		return err
	}
	w.flush()
	return nil
}

// flush sends what was written, and takes back the time limit until there is more to send. It breaks off the answer if the
// connection is broken.
func (w *answerWriter) flush() {
	if w.broken || w.controller.Flush() != nil {
		panic(http.ErrAbortHandler)
	}
	w.wait()
}

// whenEnded calls action when ctx ends. After stop has returned, action is not running and will not be called.
func whenEnded(ctx context.Context, action func()) (stop func()) {
	completed := make(chan struct{})
	forget := context.AfterFunc(ctx, func() {
		defer close(completed)
		action()
	})
	return func() {
		if !forget() {
			<-completed
		}
	}
}
