package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func subscribeTarget(collection string) string {
	return protocol.SubscribePath + "?" + url.Values{protocol.CollectionParameter: {collection}}.Encode()
}

// subscriber reads the messages of a subscription, but not through the SDK.
type subscriber struct {
	response *http.Response
	content  *bufio.Reader
	leave    context.CancelFunc
}

// subscribe returns when the server has accepted.
func (c *client) subscribe(t testing.TB, target, query string) *subscriber {
	t.Helper()
	ctx, leave := context.WithCancel(context.Background())
	t.Cleanup(leave)
	request := newRequest(t, http.MethodPost, target, strings.NewReader(query)).WithContext(ctx)
	request.SetBasicAuth("", c.password)
	response, err := c.http.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if kind := response.Header.Get("Content-Type"); response.StatusCode != http.StatusOK || kind != protocol.SubscriptionType {
		content, _ := io.ReadAll(response.Body)
		t.Fatalf("the answer is %s with the type %q: %s", response.Status, kind, content)
	}
	return &subscriber{response: response, content: bufio.NewReader(response.Body), leave: leave}
}

// next returns the next message in a short form.
func (s *subscriber) next(t testing.TB) string {
	t.Helper()
	var message protocol.Message
	if err := protocol.Decode(s.content, &message); err != nil {
		t.Fatalf("instead of a message, there is %v", err)
	}
	var parts []string
	if message.Complete {
		parts = append(parts, "complete")
	}
	if len(message.Removed) > 0 {
		parts = append(parts, fmt.Sprint("removed ", message.Removed))
	}
	for _, changed := range message.Changed {
		parts = append(parts, fmt.Sprintf("%d:%s=%s", changed.Position, changed.Document.ID, changed.Document.Data))
	}
	if message.Problem != nil {
		parts = append(parts, message.Problem.Code)
	}
	return strings.Join(parts, " ")
}

func (s *subscriber) expect(t testing.TB, want string) {
	t.Helper()
	if got := s.next(t); got != want {
		t.Errorf("the message is %q, want %q", got, want)
	}
}

func (s *setup) delete(t testing.TB, collection, id string) {
	t.Helper()
	if err := s.database.Collection(collection).Delete(id); err != nil {
		t.Fatal(err)
	}
}

func TestMessagesOfSubscription(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		number := func(value int) any { return map[string]int{"N": value} }
		running.write(t, "Numbers", "a", number(1))
		running.write(t, "Numbers", "b", number(5))
		query := `{"where":{"field":"N","operator":"\u003e","value":{"type":"integer","text":"0"}},"order_by":{"field":"N","direction":"ascending"},"limit":3}`
		numbers := running.client(t, version).subscribe(t, subscribeTarget("Numbers"), query)
		all := running.client(t, version).subscribe(t, subscribeTarget("Numbers"), "{}")
		none := running.client(t, version).subscribe(t, subscribeTarget("Missing"), "{}")

		none.expect(t, "complete")
		all.expect(t, `complete 0:a={"N":1} 1:b={"N":5}`)
		numbers.expect(t, `complete 0:a={"N":1} 1:b={"N":5}`)
		running.write(t, "Numbers", "c", number(3))
		numbers.expect(t, `1:c={"N":3}`)
		all.expect(t, `2:c={"N":3}`)
		running.write(t, "Numbers", "d", number(0)) // Not in the result.
		all.expect(t, `3:d={"N":0}`)
		running.write(t, "Numbers", "e", number(2)) // The limit pushes out b.
		numbers.expect(t, `removed [b] 1:e={"N":2}`)
		running.delete(t, "Numbers", "a")
		numbers.expect(t, `removed [a] 2:b={"N":5}`)
		running.write(t, "Numbers", "f", map[string]string{"N": "text"})
		numbers.expect(t, "invalid_filter")
		running.delete(t, "Numbers", "f")
		numbers.expect(t, `complete 0:e={"N":2} 1:c={"N":3} 2:b={"N":5}`)
		synctest.Wait()
		if numbers.content.Buffered() != 0 {
			t.Error("there are more messages than changes")
		}
	})
}

// Whether the server accepts must not depend on how long the query takes.
func TestSubscriptionIsAcceptedBeforeTheFirstResult(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		running.server.routes["/slow"] = map[string]route{http.MethodPost: {answer: func(exchange *exchange, _ names) error {
			exchange.sendResults(func(ctx context.Context) ([]opendivdb.Document, error) {
				select {
				case <-time.After(time.Hour):
					return []opendivdb.Document{}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			return nil
		}}}
		running.start(t)
		started := time.Now()
		slow := running.client(t, version).subscribe(t, "/slow", "")
		if took := time.Since(started); took != 0 {
			t.Errorf("the server accepted after %v", took)
		}
		slow.expect(t, "complete")
	})
}

func TestSubscribeRefuses(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, func(config *Config) { config.MaxSubscriptions = 1 })
		client := running.client(t, version)
		filter := `{"where":{"field":"N","operator":"~","value":{"type":"integer","text":"0"}}}`
		for name, test := range map[string]struct {
			target, query string
			want          error
		}{
			"filter":     {subscribeTarget("Fruits"), filter, opendivdb.ErrInvalidFilter},
			"value":      {subscribeTarget("Fruits"), `{"where":{"field":"N","operator":"==","value":{"type":"integer","text":"x"}}}`, opendivdb.ErrInvalidFilter},
			"limit":      {subscribeTarget("Fruits"), `{"limit":0}`, opendivdb.ErrInvalidFilter},
			"collection": {subscribeTarget(".."), "{}", opendivdb.ErrInvalidName},
			"no body":    {subscribeTarget("Fruits"), "", protocol.ErrInvalidMessage},
			"no name":    {protocol.SubscribePath, "{}", protocol.ErrInvalidMessage},
		} {
			// None of them may take the only place.
			expectProblem(t, name, client.ask(t, http.MethodPost, test.target, test.query), http.StatusBadRequest, test.want)
		}
		if received := client.ask(t, http.MethodGet, subscribeTarget("Fruits"), ""); received.status != http.StatusMethodNotAllowed {
			t.Errorf("GET returned %+v", received)
		}
		client.subscribe(t, subscribeTarget("Fruits"), "{}").expect(t, "complete")
		expectProblem(t, "one too many", running.client(t, version).ask(t, http.MethodPost, subscribeTarget("Fruits"), "{}"),
			http.StatusTooManyRequests, protocol.ErrTooManySubscriptions)
	})
}

// However a subscription ends, somebody else can have its place.
func TestPlacesOfSubscriptions(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, func(config *Config) { config.MaxSubscriptions = 2 })
		expectPlaces := func(when string, count int) {
			t.Helper()
			synctest.Wait()
			var open []*subscriber
			for range count {
				open = append(open, running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}"))
			}
			expectProblem(t, when, running.client(t, version).ask(t, http.MethodPost, subscribeTarget("Fruits"), "{}"),
				http.StatusTooManyRequests, protocol.ErrTooManySubscriptions)
			for _, subscriber := range open {
				subscriber.leave()
			}
			synctest.Wait()
		}
		expectPlaces("at the start", 2)
		expectPlaces("after the others left", 2)
		staying := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		staying.expect(t, "complete")
		expectPlaces("next to another one", 1)
		interrupted := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		interrupted.expect(t, "complete")
		running.Interrupt()
		expectPlaces("after a broken connection", 1)
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		running.start(t)
		expectPlaces("after a restart", 2)
	})
}

// keptSelection keeps the subscriptions that the server opens, so that a test can look at them afterwards.
type keptSelection struct {
	selection
	kept *[]*opendivdb.Subscription
}

func (s keptSelection) Subscribe() (*opendivdb.Subscription, error) {
	subscription, err := s.selection.Subscribe()
	*s.kept = append(*s.kept, subscription)
	return subscription, err
}

// keepSubscriptions returns the subscriptions that the server opens from now on.
func (s *setup) keepSubscriptions() *[]*opendivdb.Subscription {
	kept := new([]*opendivdb.Subscription)
	s.server.routes[protocol.SubscribePath] = map[string]route{http.MethodPost: {[]string{protocol.CollectionParameter}, func(exchange *exchange, names names) error {
		selected, err := s.server.selected(exchange, names)
		if err != nil {
			return err
		}
		return exchange.follow(keptSelection{selected, kept})
	}}}
	return kept
}

// expectUnsubscribed checks that the database does not notify the subscriptions any more.
func expectUnsubscribed(t testing.TB, subscriptions []*opendivdb.Subscription, count int) {
	t.Helper()
	synctest.Wait()
	if len(subscriptions) != count {
		t.Errorf("the server opened %d subscriptions, want %d", len(subscriptions), count)
	}
	ended, end := context.WithCancel(t.Context())
	end() // Next does not wait, and says first whether the subscription has ended.
	for index, subscription := range subscriptions {
		if _, err := subscription.Next(ended); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
			t.Errorf("subscription %d: Next returned %v, want ErrSubscriptionClosed", index, err)
		}
	}
}

func TestServerUnsubscribes(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		kept := running.keepSubscriptions()
		running.start(t)
		client := running.client(t, version)
		var open []*subscriber
		for _, collection := range []string{"Fruits", "Fruits", "Numbers"} {
			open = append(open, client.subscribe(t, subscribeTarget(collection), "{}"))
		}
		for _, subscriber := range open {
			subscriber.expect(t, "complete")
			subscriber.leave()
		}
		expectUnsubscribed(t, *kept, 3)
	})
}

// Those who wait and those who do not read end at once. The end must not look like that of a complete answer.
func TestStoppingEndsSubscriptions(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Large", "apple", strings.Repeat("x", 10_000_000)) // More than a client takes without being read.
		waiting := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		waiting.expect(t, "complete")
		deaf := running.client(t, version).subscribe(t, subscribeTarget("Large"), "{}")
		time.Sleep(time.Minute)

		started, ended := time.Now(), make(chan error, 1)
		go func() { ended <- running.stop() }()
		if _, err := waiting.content.ReadByte(); err == nil || err == io.EOF {
			t.Errorf("the subscription ended with %v, want an error that is not the end of an answer", err)
		}
		if took := time.Since(started); took != 0 {
			t.Errorf("the subscription ended after %v", took)
		}
		if err := <-ended; err != nil {
			t.Error(err)
		}
		// HTTP/2 says goodbye and waits a second for the client to close the connection.
		if took := time.Since(started); took > 1100*time.Millisecond {
			t.Errorf("stopping took %v", took)
		}
		if _, err := io.Copy(io.Discard, deaf.content); err == nil {
			t.Error("the message that was cut off looks complete")
		}
		if lines := running.logged(t, "cut off"); len(lines) != 0 {
			t.Errorf("the log says %v", lines)
		}
	})
}

// The server also stops when it cannot accept connections any more.
func TestFailedListenerEndsSubscriptions(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		prepared := prepare(t, nil)
		listener, ended := prepared.Listen(), make(chan error, 1)
		go func() { ended <- prepared.server.Serve(t.Context(), listener) }()
		subscription := prepared.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		subscription.expect(t, "complete")
		started := time.Now()
		listener.Close()
		if err := <-ended; err == nil || time.Since(started) > 1100*time.Millisecond {
			t.Errorf("Serve returned %v after %v", err, time.Since(started))
		}
	})
}

// A client that does not read any more is cut off after a while. Until then, it does not hold back anybody else.
func TestSubscriberThatDoesNotRead(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, func(config *Config) { config.MaxSubscriptions = 2 })
		deaf := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		other := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), `{"where":{"field":"N","operator":"==","value":{"type":"integer","text":"1"}}}`)
		deaf.expect(t, "complete")
		other.expect(t, "complete")
		started := time.Now()
		running.write(t, "Fruits", "large", map[string]any{"N": 0, "Text": strings.Repeat("x", 10_000_000)})
		running.write(t, "Fruits", "apple", map[string]int{"N": 1})
		other.expect(t, `0:apple={"N":1}`)
		if took := time.Since(started); took != 0 {
			t.Errorf("the other one got the message after %v", took)
		}
		full := func() bool {
			return running.client(t, version).ask(t, http.MethodPost, subscribeTarget(".."), "{}").status == http.StatusTooManyRequests
		}
		time.Sleep(longestStandstill - time.Second)
		if !full() {
			t.Error("the client was cut off too early")
		}
		time.Sleep(6 * time.Second) // With HTTP/1.1, net/http tries for 5 seconds to say goodbye.
		synctest.Wait()
		if full() {
			t.Error("the client still has its place")
		}
		if _, err := io.Copy(io.Discard, deaf.content); err == nil {
			t.Error("the message that was cut off looks complete")
		}
		running.delete(t, "Fruits", "apple")
		other.expect(t, "removed [apple]")
	})
}

// Nothing of the time limits for sending and reading may be left while nothing happens.
func TestQuietSubscription(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		fruits := running.client(t, version).subscribe(t, subscribeTarget("Fruits"), "{}")
		time.Sleep(5 * time.Hour)
		fruits.expect(t, "complete")
		for number := range 3 {
			running.write(t, "Fruits", "apple", number)
			fruits.expect(t, fmt.Sprintf("0:apple=%d", number))
			time.Sleep(5 * time.Hour)
		}
		if running.Dialed() != 1 {
			t.Errorf("there were %d connections", running.Dialed())
		}
	})
}

func TestErrorsOfSubscriptionsAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		fruits := running.client(t, http2).subscribe(t, subscribeTarget("Fruits"), "{}")
		fruits.expect(t, "complete 0:apple=1")
		running.write(t, "Fruits", "damaged", secret)
		fruits.expect(t, fmt.Sprintf("1:damaged=%q", secret))
		testdamage.Collection{Folder: filepath.Join(running.folder, "Fruits")}.Document(t, "damaged")
		running.write(t, "Fruits", "apple", 2)
		fruits.expect(t, "unreadable")
		running.delete(t, "Fruits", "damaged")
		fruits.expect(t, "complete 0:apple=2")
		time.Sleep(time.Minute)
		synctest.Wait()
		lines := running.logged(t, "could not answer")
		if len(lines) != 1 || lines[0]["count"] != 1.0 || lines[0]["code"] != "unreadable" || lines[0]["latest_address"] != "client 1" {
			t.Errorf("the log has %v", lines)
		}
	})
}

// JSON can only hold valid UTF-8. The database has no other IDs, but if a result cannot be sent, whoever subscribes learns about it, and the
// message after it is complete.
func TestResultThatCannotBeSent(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		document := func(id string) opendivdb.Document { return opendivdb.Document{ID: id, Data: json.RawMessage("1")} }
		results := [][]opendivdb.Document{{document("a")}, {document("a"), document("b\xff")}, {document("a"), document("c")}}
		running.server.routes["/results"] = map[string]route{http.MethodPost: {answer: func(exchange *exchange, _ names) error {
			exchange.sendResults(func(ctx context.Context) ([]opendivdb.Document, error) {
				if len(results) == 0 {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				result := results[0]
				results = results[1:]
				return result, nil
			})
			return nil
		}}}
		running.start(t)
		received := running.client(t, version).subscribe(t, "/results", "")
		received.expect(t, "complete 0:a=1")
		received.expect(t, "invalid_name")
		received.expect(t, "complete 0:a=1 1:c=1")
	})
}
