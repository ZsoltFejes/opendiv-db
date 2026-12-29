package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// startOccupied returns a server with a document. All places for calculations are taken for the given time.
func startOccupied(t testing.TB, version string, occupied time.Duration) *setup {
	t.Helper()
	running := prepare(t, nil)
	running.server.routes["/occupy"] = map[string]route{http.MethodGet: {answer: func(exchange *exchange, _ names) error {
		_, _ = exchange.session.calculate(exchange.request.Context(), func() ([]opendivdb.Document, error) {
			time.Sleep(occupied)
			return nil, nil
		})
		exchange.sendNothing()
		return nil
	}}}
	running.start(t)
	running.write(t, "Fruits", "apple", 1)
	for range calculationsAtOnce {
		go func() { _, _ = running.client(t, version).send(newRequest(t, http.MethodGet, "/occupy", nil)) }()
	}
	synctest.Wait()
	return running
}

func (c *client) expectQuery(t testing.TB, name string, want time.Duration) {
	t.Helper()
	started := time.Now()
	received := c.ask(t, http.MethodPost, queryTarget("Fruits"), "{}")
	if took := time.Since(started); took != want || !strings.Contains(received.content, `"apple"`) {
		t.Errorf("%s: the query returned %d %.200s after %v, want the apple after %v", name, received.status, received.content, took, want)
	}
}

func TestCalculationsWaitForEachOther(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		const occupied = 10 * time.Minute // Longer than all limits for reading and writing.
		running := startOccupied(t, version, occupied)
		started := time.Now()
		subscription := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		client := running.client(t, version)
		client.ask(t, http.MethodGet, documentTarget("Fruits", "apple"), "").document(t)
		client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), "2").document(t)
		if took := time.Since(started); took != 0 {
			t.Errorf("accepting a subscription, reading and saving took %v", took)
		}
		client.expectQuery(t, "while all places are taken", occupied)
		subscription.expect(t, "complete 0:apple=2")
		if took := time.Since(started); took != occupied {
			t.Errorf("the first result came after %v", took)
		}
	})
}

// Only calculating needs a place. Sending can take long, and waiting for a change even longer.
func TestSubscriptionsKeepNoPlace(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		running.write(t, "Large", "apple", strings.Repeat("x", 5_000_000)) // More than a client takes without being read.
		for range calculationsAtOnce + 1 {
			running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}").expect(t, "complete 0:apple=1")
			running.client(t, version).subscribe(t, subscribeTarget("Large"), "{}")
		}
		synctest.Wait()
		running.client(t, version).expectQuery(t, "next to subscriptions", 0)
	})
}

// Whoever leaves while waiting does not take a place later, and is no error of the server.
func TestClientsLeaveWhileWaiting(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := startOccupied(t, version, time.Hour)
		kept := running.keepSubscriptions()
		for range calculationsAtOnce + 1 {
			subscription := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			request := newRequest(t, http.MethodPost, queryTarget("Fruits"), strings.NewReader("{}")).WithContext(ctx)
			if _, err := running.client(t, version).send(request); err == nil {
				t.Error("the query got an answer")
			}
			subscription.leave()
		}
		expectUnsubscribed(t, *kept, calculationsAtOnce+1)
		time.Sleep(time.Hour)
		synctest.Wait()
		running.client(t, version).expectQuery(t, "after the others left", 0)
		if lines := running.logged(t, "could not answer"); len(lines) != 0 {
			t.Errorf("the log says %v", lines)
		}
	})
}

func TestStoppingWhileCalculationsWait(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := startOccupied(t, version, 2*time.Second) // Less than requests in progress get when the server stops.
		subscription := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		answered := make(chan string)
		go func() {
			received, err := running.client(t, version).send(newRequest(t, http.MethodPost, queryTarget("Fruits"), strings.NewReader("{}")))
			answered <- fmt.Sprint(received.status, err)
		}()
		synctest.Wait()
		started, stopped := time.Now(), make(chan error)
		go func() { stopped <- running.stop() }()
		if _, err := subscription.content.ReadByte(); err == nil || time.Since(started) != 0 {
			t.Errorf("the subscription ended with %v after %v", err, time.Since(started))
		}
		if got := <-answered; got != "200 <nil>" {
			t.Errorf("the query that was in progress got %s", got)
		}
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
}

// Everything that a waiting request has is ended when the server stops waiting for it.
func TestStoppingCutsWaitingCalculations(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := startOccupied(t, version, 10*time.Second)
		ended := make(chan error)
		go func() {
			_, err := running.client(t, version).send(newRequest(t, http.MethodPost, queryTarget("Fruits"), strings.NewReader("{}")))
			ended <- err
		}()
		synctest.Wait()
		started, stopped := time.Now(), make(chan error)
		go func() { stopped <- running.stop() }()
		if err := <-ended; err == nil || time.Since(started) != stoppingTime {
			t.Errorf("the query ended with %v after %v", err, time.Since(started))
		}
		if err := <-stopped; err != nil {
			t.Error(err)
		}
		if lines := running.logged(t, "could not answer"); len(lines) != 0 {
			t.Errorf("the log says %v", lines)
		}
	})
}

// slowContext makes the database slow, which asks the context of a query for each document whether to go on.
type slowContext struct {
	context.Context
	perDocument time.Duration
	asked       atomic.Int64
}

func (c *slowContext) Err() error {
	c.asked.Add(1)
	select {
	case <-c.Done():
	case <-time.After(c.perDocument):
	}
	return c.Context.Err()
}

// startSlow returns a server with many documents that reads one each second. queries gets each query, whose context is a slowContext.
func startSlow(t testing.TB) (running *setup, queries chan *exchange) {
	t.Helper()
	running = prepare(t, nil)
	queries = make(chan *exchange, 1)
	query := running.server.routes[protocol.QueryPath][http.MethodPost]
	running.server.routes[protocol.QueryPath] = map[string]route{http.MethodPost: {query.parameters, func(exchange *exchange, names names) error {
		exchange.request = exchange.request.WithContext(&slowContext{Context: exchange.request.Context(), perDocument: time.Second})
		queries <- exchange
		return query.answer(exchange, names)
	}}}
	running.start(t)
	for number := range 100 {
		running.write(t, "Fruits", fmt.Sprint("apple", number), number)
	}
	return running, queries
}

// Without an end, clients that ask and leave could take all places for queries that nobody waits for.
func TestClientLeavesDuringQuery(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running, queries := startSlow(t)
		ctx, leave := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() {
			_, err := running.client(t, version).send(newRequest(t, http.MethodPost, queryTarget("Fruits"), strings.NewReader("{}")).WithContext(ctx))
			ended <- err
		}()
		query := <-queries
		time.Sleep(10 * time.Second)
		leave()
		if err := <-ended; err == nil {
			t.Error("the query got an answer")
		}
		synctest.Wait()
		if count := len(query.session.calculations); count != 0 {
			t.Errorf("%d places are still taken after the client has left", count)
		}
		if asked := query.request.Context().(*slowContext).asked.Load(); asked < 5 || asked > 20 {
			t.Errorf("the query asked %d times whether to go on, want about 10", asked)
		}
		if lines := running.logged(t, "could not answer"); len(lines) != 0 {
			t.Errorf("the log says %v", lines)
		}
	})
}

func TestStoppingDuringQuery(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running, queries := startSlow(t)
		ended := make(chan error, 1)
		go func() {
			_, err := running.client(t, version).send(newRequest(t, http.MethodPost, queryTarget("Fruits"), strings.NewReader("{}")))
			ended <- err
		}()
		<-queries
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took != stoppingTime {
			t.Errorf("stopping took %v, want %v", took, stoppingTime)
		}
		if err := <-ended; err == nil {
			t.Error("the query got an answer")
		}
	})
}

func TestCalculateGivesPlacesBack(t *testing.T) {
	running := &session{calculations: make(chan struct{}, 1)}
	for name, query := range map[string]func() ([]opendivdb.Document, error){
		"result": func() ([]opendivdb.Document, error) { return []opendivdb.Document{}, nil },
		"error":  func() ([]opendivdb.Document, error) { return nil, protocol.ErrInvalidMessage },
		"panic":  func() ([]opendivdb.Document, error) { panic("a mistake") },
	} {
		func() {
			defer func() { _ = recover() }()
			_, _ = running.calculate(t.Context(), query)
		}()
		if len(running.calculations) != 0 {
			t.Fatalf("after a %s, the place is still taken", name)
		}
	}
}
