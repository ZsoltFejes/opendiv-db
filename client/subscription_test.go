package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

func subscribe(t testing.TB, source interface {
	Subscribe(ctx context.Context) (*Subscription, error)
}) *Subscription {
	t.Helper()
	subscription, err := source.Subscribe(t.Context())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return subscription
}

// expectNext gives Next a minute, and expects documents in the form of note.String. Like expectNextError, it then waits until
// nothing happens any more, so that the test can look at what the server has noted.
func expectNext(t testing.TB, subscription *Subscription, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if documents, err := subscription.Next(ctx); err != nil || (note{documents: documents}).String() != want {
		t.Fatalf("Next returned %.300s, %v, want %.300s", note{documents: documents}, err, want)
	}
	synctest.Wait()
}

// expectNextError gives Next an hour.
func expectNextError(t testing.TB, subscription *Subscription, want error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	if documents, err := subscription.Next(ctx); !errors.Is(err, want) || documents != nil {
		t.Fatalf("Next returned %.300s, %v, want %v", note{documents: documents}, err, want)
	}
	synctest.Wait()
}

func expectNothing(t testing.TB, subscription *Subscription) {
	t.Helper()
	expectNextError(t, subscription, context.DeadlineExceeded)
}

// write changes a document in the database of the server, without a client.
func (s *setup) write(t testing.TB, id string, value any) {
	t.Helper()
	if _, err := s.database.Collection("Fruits").Write(id, value); err != nil {
		t.Fatal(err)
	}
}

func (s *setup) delete(t testing.TB, id string) {
	t.Helper()
	if err := s.database.Collection("Fruits").Delete(id); err != nil {
		t.Fatal(err)
	}
}

func TestServerRestartsDuringSubscription(t *testing.T) {
	for name, waiting := range map[string]bool{"Next is called after it": false, "Next is waiting": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := started(t)
				running.write(t, "apple", 1)
				running.write(t, "pear", 1)
				subscription := subscribe(t, running.connect(t).Collection("Fruits"))
				expectNext(t, subscription, "apple=1 pear=1")
				results := make(chan string, 1)
				next := func() {
					documents, err := subscription.Next(t.Context())
					results <- fmt.Sprintf("%s %v", note{documents: documents}, err)
				}
				if waiting {
					go next()
					synctest.Wait()
				}
				running.stop()
				running.write(t, "apple", 2)
				running.delete(t, "pear")
				running.write(t, "plum", 1)
				time.Sleep(time.Minute)
				running.serve(t, running.database)
				if !waiting {
					go next()
				}
				if got := <-results; got != "apple=2 plum=1 <nil>" {
					t.Errorf("Next returned %s", got)
				}
				expectNothing(t, subscription)

				// Without a change, nobody learns about the restart.
				running.stop()
				time.Sleep(time.Minute)
				running.serve(t, running.database)
				expectNothing(t, subscription)
				running.delete(t, "plum")
				expectNext(t, subscription, "apple=2")
			})
		})
	}
}

func TestQuietSubscriptionStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		subscription := subscribe(t, running.connect(t).Collection("Fruits"))
		expectNext(t, subscription, "")
		for number := range 2 {
			time.Sleep(5 * time.Hour)
			written := time.Now()
			running.write(t, "apple", number)
			expectNext(t, subscription, fmt.Sprintf("apple=%d", number))
			if took := time.Since(written); took != 0 {
				t.Errorf("the change arrived after %v", took)
			}
		}
		if running.Dialed() != 1 {
			t.Errorf("the client connected %d times, want once", running.Dialed())
		}
	})
}

// Both sides have to notice it: the client connects again, and gets the only place, which the server must have given back.
func TestSilentNetworkIsNoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		running.serverConfig.MaxSubscriptions = 1
		running.start(t)
		var silent *testnetwork.SilentConnection
		running.ChangeConnections(func(connection net.Conn) net.Conn {
			silent = testnetwork.CanBeSilent(connection)
			return silent
		})
		subscription := subscribe(t, running.connect(t).Collection("Fruits"))
		expectNext(t, subscription, "")
		time.Sleep(time.Hour)
		silent.Silence()
		before := time.Now()
		running.write(t, "apple", 1)
		expectNext(t, subscription, "apple=1")
		if took := time.Since(before); took < 10*time.Second || took > time.Minute {
			t.Errorf("the change arrived after %v", took)
		}
	})
}

func TestContextOfSubscribeEndsOnlyTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		fruits := running.connect(t).Collection("Fruits")
		starting, cancel := context.WithCancel(context.Background())
		subscription, err := fruits.Subscribe(starting)
		if err != nil {
			t.Fatal(err)
		}
		expectNext(t, subscription, "")
		cancel()
		running.write(t, "apple", 1)
		expectNext(t, subscription, "apple=1")
		running.Interrupt()
		running.write(t, "apple", 2)
		expectNext(t, subscription, "apple=2")

		dialed := running.Dialed()
		if _, err := fruits.Subscribe(starting); !errors.Is(err, context.Canceled) || running.Dialed() != dialed {
			t.Errorf("with a context that has ended, Subscribe returned %v", err)
		}
	})
}

// The server gets the request but does not accept it.
func TestContextEndsStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests, left := 0, 0
		running := foreign(t, func(_ http.ResponseWriter, request *http.Request) {
			requests++
			<-request.Context().Done()
			left++
		}, nil)
		fruits := running.open(t).Collection("Fruits")
		starting, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		before := time.Now()
		if _, err := fruits.Subscribe(starting); !errors.Is(err, context.DeadlineExceeded) || time.Since(before) != time.Second {
			t.Errorf("Subscribe returned %v after %v", err, time.Since(before))
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if requests != 1 || left != 1 {
			t.Errorf("the server got %d requests, and %d have ended", requests, left)
		}
	})
}

// The context ends at the moment at which the server accepts. Either there is no subscription, or it is one that lasts.
func TestContextEndsWithAcceptance(t *testing.T) {
	refused := 0
	for range 200 {
		synctest.Test(t, func(t *testing.T) {
			starting, cancel := context.WithCancel(context.Background())
			requests := 0
			running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
				requests++
				sendLines(writer, `{"complete":true}`)
				cancel()
				<-request.Context().Done()
			}, nil)
			subscription, err := running.open(t).Collection("Fruits").Subscribe(starting)
			if err != nil {
				refused++
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Subscribe returned %v", err)
				}
			} else {
				expectNext(t, subscription, "")
			}
			time.Sleep(time.Minute)
			synctest.Wait()
			if requests != 1 {
				t.Errorf("after Subscribe returned %v, the client sent %d requests", err, requests)
			}
		})
	}
	t.Logf("%d of 200 were refused", refused)
}

func TestRefusedPasswordEndsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		subscription := subscribe(t, running.connect(t).Collection("Fruits"))
		expectNext(t, subscription, "")
		running.stop()
		running.serverConfig.Password = "another password for the server"
		running.serve(t, running.database)
		running.write(t, "apple", 1)
		for range 3 {
			expectNextError(t, subscription, ErrWrongPassword)
		}
		dialed := running.Dialed()
		time.Sleep(time.Hour)
		if running.Dialed() != dialed {
			t.Error("the client still tries the wrong password")
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := subscription.Next(canceled); !errors.Is(err, ErrWrongPassword) {
			t.Errorf("with a context that has ended, Next returned %v", err)
		}
		subscription.Unsubscribe()
		expectNextError(t, subscription, opendivdb.ErrSubscriptionClosed)
	})
}

func TestRefusedCertificateEndsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		database := running.connect(t)
		subscription := subscribe(t, database.Collection("Fruits"))
		expectNext(t, subscription, "")
		running.stop()
		running.certificate, _ = testnetwork.Certificate(t, "db.example")
		running.serve(t, running.database)
		for range 3 {
			_, err := subscription.Next(t.Context())
			if err == nil || !strings.Contains(err.Error(), "unknown authority") {
				t.Fatalf("Next returned %v", err)
			}
		}
		database.Close()
		expectNextError(t, subscription, ErrClosed)
	})
}

// A program can only end its loop or call Next again if the error says whether the subscription is over.
func TestErrorsSayWhetherTheSubscriptionIsOver(t *testing.T) {
	restart := func(t *testing.T, running *setup) {
		running.stop()
		running.serve(t, running.database)
	}
	unchanged := func(ctx context.Context) context.Context { return ctx }
	for name, test := range map[string]struct {
		change  func(t *testing.T, running *setup, database *Database, subscription *Subscription)
		context func(ctx context.Context) context.Context
		isOver  bool
		reason  error // nil if there is no error of its own for it
		text    string
	}{
		"password refused": {func(t *testing.T, running *setup, _ *Database, _ *Subscription) {
			running.serverConfig.Password = "another password for the server"
			restart(t, running)
		}, unchanged, true, ErrWrongPassword, "subscription to Fruits: wrong password: subscription is closed"},
		"certificate refused": {func(t *testing.T, running *setup, _ *Database, _ *Subscription) {
			running.certificate, _ = testnetwork.Certificate(t, "db.example")
			restart(t, running)
		}, unchanged, true, nil, "subscription to Fruits: tls: failed to verify certificate"},
		"Close": {func(_ *testing.T, _ *setup, database *Database, _ *Subscription) {
			database.Close()
		}, unchanged, true, ErrClosed, "connection to the database is closed"},
		"Unsubscribe": {func(_ *testing.T, _ *setup, _ *Database, subscription *Subscription) {
			subscription.Unsubscribe()
		}, unchanged, true, nil, "subscription is closed"},
		"query fails": {func(t *testing.T, running *setup, _ *Database, _ *Subscription) {
			running.write(t, "apple", map[string]string{"N": "text"})
		}, unchanged, false, opendivdb.ErrInvalidFilter, "subscription to Fruits: invalid filter"},
		"too many subscriptions": {func(t *testing.T, running *setup, _ *Database, _ *Subscription) {
			others := running.open(t)
			running.stop()
			running.serve(t, running.database)
			subscribe(t, others.Collection("Fruits"))
		}, unchanged, false, ErrTooManySubscriptions, "subscription to Fruits: too many subscriptions"},
		"context has ended": {func(*testing.T, *setup, *Database, *Subscription) {}, func(ctx context.Context) context.Context {
			ended, cancel := context.WithCancel(ctx)
			cancel()
			return ended
		}, false, context.Canceled, "context canceled"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := newSetup(t)
				running.serverConfig.MaxSubscriptions = 1
				running.start(t)
				database := running.connect(t)
				subscription := subscribe(t, database.Collection("Fruits").Where("N", opendivdb.Greater, 1))
				expectNext(t, subscription, "")
				test.change(t, running, database, subscription)
				_, err := subscription.Next(test.context(t.Context()))
				if err == nil || !strings.HasPrefix(err.Error(), test.text) || test.reason != nil && !errors.Is(err, test.reason) {
					t.Fatalf("Next returned %v, want %q", err, test.text)
				}
				if errors.Is(err, opendivdb.ErrSubscriptionClosed) != test.isOver {
					t.Errorf("%v: matches ErrSubscriptionClosed: %t, want %t", err, !test.isOver, test.isOver)
				}
				if !test.isOver {
					return
				}
				if _, again := subscription.Next(t.Context()); again == nil || again.Error() != err.Error() {
					t.Errorf("the next call returned %v, want %v again", again, err)
				}
			})
		})
	}
}

func TestTooManySubscriptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		running.serverConfig.MaxSubscriptions = 2
		running.start(t)
		fruits := running.connect(t).Collection("Fruits")
		first, second := subscribe(t, fruits), subscribe(t, fruits)
		if _, err := fruits.Subscribe(t.Context()); !errors.Is(err, ErrTooManySubscriptions) {
			t.Errorf("Subscribe returned %v, want ErrTooManySubscriptions", err)
		}
		expectNext(t, first, "")
		expectNext(t, second, "")
		second.Unsubscribe()
		synctest.Wait() // The server learns about it a moment later.
		second = subscribe(t, fruits)
		expectNext(t, second, "")

		// After a restart, somebody else can be faster.
		running.stop()
		others := running.open(t)
		running.serve(t, running.database)
		var fast []*Subscription
		for range 2 {
			fast = append(fast, subscribe(t, others.Collection("Fruits")))
		}
		for _, subscription := range []*Subscription{first, second} {
			expectNextError(t, subscription, ErrTooManySubscriptions)
			expectNothing(t, subscription)
		}
		fast[0].Unsubscribe()
		fast[1].Unsubscribe()
		expectNext(t, first, "")
		expectNext(t, second, "")
		running.write(t, "apple", 1)
		expectNext(t, first, "apple=1")
		expectNext(t, second, "apple=1")
	})
}

func TestOnlyDifferencesAreSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		for number := range 1000 {
			running.write(t, fmt.Sprintf("message %04d", number), map[string]any{"Number": number, "Text": strings.Repeat("x", 100)})
		}
		var connection *testnetwork.CutConnection
		running.ChangeConnections(func(ordinary net.Conn) net.Conn {
			connection = testnetwork.Cut(ordinary, math.MaxInt)
			return connection
		})
		subscription := subscribe(t, running.connect(t).Collection("Fruits").OrderBy("Number", opendivdb.Descending))
		if documents, err := subscription.Next(t.Context()); err != nil || len(documents) != 1000 {
			t.Fatalf("Next returned %d documents, %v", len(documents), err)
		}
		synctest.Wait()
		for name, change := range map[string]func(){
			"one more message": func() { running.write(t, "message 1000", map[string]any{"Number": 1000, "Text": "Hello"}) },
			"one deleted":      func() { running.delete(t, "message 0500") },
		} {
			before := connection.Moved()
			change()
			if _, err := subscription.Next(t.Context()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if moved := connection.Moved() - before; moved > 2000 {
				t.Errorf("%s needed %d bytes", name, moved)
			}
		}
	})
}

// The server must not wait for a program that does not call Next, and other requests must not wait either.
func TestNextIsNotCalled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		fruits := running.connect(t).Collection("Fruits")
		subscription := subscribe(t, fruits)
		const size = 2_000_000 // All results together are more than what can wait on the way to the client.
		for number := range 7 {
			running.write(t, "apple", strings.Repeat(fmt.Sprint(number), size))
			time.Sleep(time.Minute)
			before := time.Now()
			if _, err := fruits.Write(t.Context(), "pear", number); err != nil || time.Since(before) != 0 {
				t.Errorf("Write returned %v after %v", err, time.Since(before))
			}
		}
		synctest.Wait() // Otherwise Next could return the result before the last change.
		expectNext(t, subscription, `apple="`+strings.Repeat("6", size)+`" pear=6`)
		if running.Dialed() != 1 {
			t.Errorf("the client connected %d times", running.Dialed())
		}
	})
}

// All of them share few connections with the ordinary requests, also when they connect again at the same time.
func TestManySubscriptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 450
		running := started(t)
		var connections atomic.Int32 // Without the attempts that fail while there is no server.
		running.ChangeConnections(func(connection net.Conn) net.Conn {
			connections.Add(1)
			return connection
		})
		fruits := running.connect(t).Collection("Fruits")
		subscriptions := make([]*Subscription, count)
		var all sync.WaitGroup
		for index := range subscriptions {
			all.Go(func() {
				var err error
				if subscriptions[index], err = fruits.Limit(1 + index).Subscribe(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		all.Wait()
		if t.Failed() {
			return
		}
		change := func(number int) {
			t.Helper()
			before := time.Now()
			for request := range 150 {
				all.Go(func() {
					if _, err := fruits.Write(t.Context(), fmt.Sprint("fruit ", request), number); err != nil {
						t.Errorf("Write: %v", err)
					}
				})
			}
			all.Wait()
			if took := time.Since(before); took != 0 {
				t.Errorf("the ordinary requests took %v", took)
			}
		}
		expect := func(number int) {
			t.Helper()
			for index, subscription := range subscriptions {
				all.Go(func() {
					ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
					defer cancel()
					for {
						documents, err := subscription.Next(ctx)
						if err != nil {
							t.Errorf("subscription %d: %v", index, err)
							return
						}
						current := slices.IndexFunc(documents, func(document opendivdb.Document) bool { return string(document.Data) != fmt.Sprint(number) }) < 0
						if current && len(documents) == min(1+index, 150) {
							return
						}
					}
				})
			}
			all.Wait()
		}
		change(1)
		expect(1)
		if opened := connections.Swap(0); opened > 20 {
			t.Errorf("the client opened %d connections", opened)
		}
		running.stop()
		running.serve(t, running.database)
		change(2) // While all subscriptions are about to connect again.
		time.Sleep(time.Second)
		change(3)
		expect(3)
		if opened := connections.Load(); opened > 20 {
			t.Errorf("after the restart, the client opened %d connections", opened)
		}
	})
}

func TestCloseEndsSubscriptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		running.serverConfig.MaxSubscriptions = 2
		running.start(t)
		database := running.connect(t)
		waiting, unread := subscribe(t, database.Collection("Fruits")), subscribe(t, database.Collection("Fruits"))
		expectNext(t, waiting, "")
		ended := make(chan error)
		go func() { _, err := waiting.Next(context.Background()); ended <- err }()
		synctest.Wait()
		database.Close()
		if err := <-ended; !errors.Is(err, ErrClosed) {
			t.Errorf("the waiting Next returned %v, want ErrClosed", err)
		}
		expectNextError(t, waiting, ErrClosed)
		expectNextError(t, unread, ErrClosed)
		dialed := running.Dialed()
		time.Sleep(time.Hour)
		if running.IsConnected() || running.Dialed() != dialed {
			t.Error("the client is still connected, or has connected again")
		}
		waiting.Unsubscribe()
		expectNextError(t, waiting, opendivdb.ErrSubscriptionClosed)
		for range 2 { // Both places are free.
			expectNext(t, subscribe(t, running.connect(t).Collection("Fruits")), "")
		}
	})
}

func TestEndWithoutConnection(t *testing.T) {
	for name, end := range map[string]func(database *Database, subscription *Subscription) error{
		"Unsubscribe": func(_ *Database, subscription *Subscription) error {
			subscription.Unsubscribe()
			return opendivdb.ErrSubscriptionClosed
		},
		"Close": func(database *Database, _ *Subscription) error {
			database.Close()
			return ErrClosed
		},
	} {
		for state, change := range map[string]func(t *testing.T, running *setup){
			"between two attempts": func(_ *testing.T, running *setup) { running.stop() },
			"during an attempt":    func(t *testing.T, running *setup) { running.stop(); running.acceptOnly(t) },
		} {
			t.Run(name+" "+state, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					running := started(t)
					database := running.connect(t)
					subscription := subscribe(t, database.Collection("Fruits"))
					expectNext(t, subscription, "")
					change(t, running)
					time.Sleep(20 * time.Second)
					want := end(database, subscription)
					before := time.Now()
					expectNextError(t, subscription, want)
					if took := time.Since(before); took != 0 {
						t.Errorf("Next returned after %v", took)
					}
					synctest.Wait()
					dialed := running.Dialed()
					time.Sleep(time.Hour)
					if running.Dialed() != dialed {
						t.Error("the client has connected again")
					}
				})
			})
		}
	}
}

// attempts has the times at which a client tried to connect.
type attempts struct {
	mutex sync.Mutex
	times []time.Time
}

func (a *attempts) add() {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.times = append(a.times, time.Now())
}

// expect compares the first times, in seconds after the first one, and forgets all of them.
func (a *attempts) expect(t testing.TB, name string, want ...int) {
	t.Helper()
	a.mutex.Lock()
	defer a.mutex.Unlock()
	var got []int
	for _, attempt := range a.times[:min(len(a.times), len(want))] {
		got = append(got, int(attempt.Sub(a.times[0]).Round(time.Second).Seconds()))
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s: the client connected after %v seconds, want %v", name, got, want)
	}
	a.times = nil
}

func TestPausesBetweenAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		var dialed attempts
		database, err := open(running.config, func(ctx context.Context, network, address string) (net.Conn, error) {
			dialed.add()
			return running.Dial(ctx, network, address)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		subscription := subscribe(t, database.Collection("Fruits"))
		expectNext(t, subscription, "")
		for range 2 { // The second time, everything starts from the beginning.
			time.Sleep(time.Minute)
			dialed.expect(t, "connected", 0)
			dialed.add() // The connection breaks now.
			running.stop()
			time.Sleep(50 * time.Second)
			dialed.expect(t, "without a server", 0, 1, 3, 7, 15, 25, 35, 45)
			running.serve(t, running.database)
		}
	})
}

// A server can accept and then break off, for example because each result kills it. It must not be asked every second for ever.
func TestServerThatBreaksOffAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var accepted attempts
		var lasting atomic.Int64
		running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
			accepted.add()
			sendLines(writer, `{"complete":true}`)
			select {
			case <-time.After(time.Duration(lasting.Load())):
				panic(http.ErrAbortHandler)
			case <-request.Context().Done():
			}
		}, nil)
		subscription := subscribe(t, running.open(t).Collection("Fruits"))
		expectNext(t, subscription, "")
		time.Sleep(44 * time.Second)
		accepted.expect(t, "breaking off at once", 0, 1, 3, 7, 15, 25, 35)
		lasting.Store(int64(time.Minute))
		time.Sleep(5 * time.Minute) // The next attempt comes after a second.
		accepted.expect(t, "breaking off after a minute", 0, 61, 122, 183, 244)
	})
}

// sendLines sends messages of a subscription. The answer stays open.
func sendLines(writer http.ResponseWriter, lines ...string) {
	writer.Header().Set("Content-Type", protocol.SubscriptionType)
	for _, line := range lines {
		_, _ = writer.Write([]byte(line + "\n"))
	}
	_ = http.NewResponseController(writer).Flush()
}

// placed returns a document with its position as part of a message.
func placed(position int, id string, value int) string {
	return fmt.Sprintf(`{"position":%d,"document":{"ID":%q,"Collection":"Fruits","Updated_at":"2024-05-01T10:00:00Z","Data":%d}}`, position, id, value)
}

// script is a server that sends the first of some lines for each request, and the next one when more has a value.
type script struct {
	answers  [][]string
	requests int
	// open says how many requests have not ended.
	open int
	more chan struct{}
}

func (s *script) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	lines := s.answers[min(s.requests, len(s.answers)-1)]
	s.requests++
	s.open++
	defer func() { s.open-- }()
	sendLines(writer, lines[0])
	for _, line := range lines[1:] {
		select {
		case <-s.more:
			sendLines(writer, line)
		case <-request.Context().Done():
			return
		}
	}
	<-request.Context().Done()
}

// startScript returns a subscription to a server that follows the script.
func startScript(t testing.TB, answers ...[]string) (*script, *Subscription) {
	t.Helper()
	written := &script{answers: answers, more: make(chan struct{})}
	return written, subscribe(t, foreign(t, written.ServeHTTP, nil).open(t).Collection("Fruits"))
}

// Whatever is wrong with a difference, the client asks for the complete result and does not show the old one for good.
func TestDifferenceThatDoesNotFit(t *testing.T) {
	complete := `{"complete":true,"changed":[` + placed(0, "apple", 1) + `]}`
	for name, difference := range map[string]string{
		"not JSON":         `{"changed":[`,
		"unknown removed":  `{"removed":["pear"]}`,
		"position too far": `{"changed":[` + placed(2, "pear", 1) + `]}`,
		"twice":            `{"changed":[` + placed(1, "pear", 1) + "," + placed(2, "pear", 1) + `]}`,
		"broken complete":  `{"complete":true,"changed":[` + placed(1, "pear", 1) + `]}`,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server, subscription := startScript(t, []string{complete, difference}, []string{`{"complete":true,"changed":[` + placed(0, "plum", 1) + `]}`})
				expectNext(t, subscription, "apple=1")
				before := time.Now()
				server.more <- struct{}{}
				expectNext(t, subscription, "plum=1")
				if took := time.Since(before); took != time.Second || server.requests != 2 {
					t.Errorf("the complete result came after %v and %d requests", took, server.requests)
				}
				expectNothing(t, subscription)
				if server.open != 1 {
					t.Errorf("the client has %d subscriptions on the server", server.open)
				}
			})
		})
	}
}

// Something between the server and the client can end the answer as if it were complete.
func TestAnswerThatEnds(t *testing.T) {
	complete := `{"complete":true,"changed":[` + placed(0, "apple", 1) + "]}\n"
	for length := range len(complete) + 1 {
		synctest.Test(t, func(t *testing.T) {
			requests := 0
			running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
				if requests++; requests > 1 {
					sendLines(writer, strings.TrimSpace(complete))
					<-request.Context().Done()
					return
				}
				writer.Header().Set("Content-Type", protocol.SubscriptionType)
				_, _ = writer.Write([]byte(complete[:length]))
			}, nil)
			subscription := subscribe(t, running.open(t).Collection("Fruits"))
			expectNext(t, subscription, "apple=1")
			expectNothing(t, subscription)
			if requests != 2 {
				t.Errorf("after %d bytes of a message, the client sent %d requests", length, requests)
			}
		})
	}
}

// Asking again would bring the same. The program learns about it, and the next change is another chance.
func TestCompleteResultThatCannotBeRead(t *testing.T) {
	good := `{"complete":true,"changed":[` + placed(0, "plum", 1) + `]}`
	for name, broken := range map[string]string{
		"not JSON":       `{"complete":true,"changed":[`,
		"difference":     `{"changed":[` + placed(0, "pear", 1) + `]}`,
		"wrong position": `{"complete":true,"changed":[` + placed(1, "pear", 1) + `]}`,
	} {
		for change, test := range map[string]struct {
			line     string
			requests int
		}{
			"followed by a difference":      {`{"changed":[` + placed(0, "pear", 2) + `]}`, 2},
			"followed by a complete result": {good, 1},
		} {
			t.Run(name+" "+change, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					server, subscription := startScript(t, []string{broken, test.line}, []string{good})
					expectNextError(t, subscription, errForeignAnswer)
					expectNothing(t, subscription)
					if server.requests != 1 {
						t.Errorf("the client asked %d times for the same", server.requests)
					}
					server.more <- struct{}{}
					expectNext(t, subscription, "plum=1")
					if server.requests != test.requests {
						t.Errorf("the client sent %d requests, want %d", server.requests, test.requests)
					}
				})
			})
		}
	}
	// This is what happens when somebody saves a document that is nested too deeply for Go's decoder.
	t.Run("after a difference", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			server, subscription := startScript(t, []string{good, "broken"}, []string{"broken", "{}"}, []string{`{"complete":true}`})
			expectNext(t, subscription, "plum=1")
			server.more <- struct{}{}
			expectNextError(t, subscription, errForeignAnswer)
			expectNothing(t, subscription)
			if server.requests != 2 {
				t.Errorf("the client sent %d requests, want 2", server.requests)
			}
			server.more <- struct{}{}
			expectNext(t, subscription, "")
		})
	})
	t.Run("again and again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			broken := []string{"broken", "{}"}
			server, subscription := startScript(t, broken, broken, broken, []string{good})
			expectNextError(t, subscription, errForeignAnswer)
			for range 3 {
				expectNothing(t, subscription) // It is the same error as before.
				server.more <- struct{}{}
			}
			expectNext(t, subscription, "plum=1")
		})
	})
}

// A broken connection is no change, so neither a result nor an error is returned again after it.
func TestFailedQueryAndBrokenConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		interrupt := func() {
			running.Interrupt()
			time.Sleep(time.Minute)
		}
		running.write(t, "apple", map[string]int{"N": 5})
		subscription := subscribe(t, running.connect(t).Collection("Fruits").Where("N", opendivdb.Greater, 1))
		expectNext(t, subscription, `apple={"N":5}`)
		interrupt()
		expectNothing(t, subscription)
		running.write(t, "pear", map[string]string{"N": "text"})
		expectNextError(t, subscription, opendivdb.ErrInvalidFilter)
		interrupt()
		expectNothing(t, subscription)
		running.delete(t, "pear")
		expectNext(t, subscription, `apple={"N":5}`)

		// Nobody asks for the result between two errors.
		running.write(t, "pear", map[string]string{"N": "text"})
		expectNextError(t, subscription, opendivdb.ErrInvalidFilter)
		running.write(t, "apple", map[string]int{"N": 6})
		interrupt()
		running.delete(t, "pear")
		interrupt()
		expectNext(t, subscription, `apple={"N":6}`)
		running.write(t, "pear", map[string]string{"N": "text"})
		interrupt()
		expectNextError(t, subscription, opendivdb.ErrInvalidFilter)
	})
}

// The network stands still while the subscription connects again. That is shorter than what the client notices, but longer than
// the server waits for the rest of the request.
func TestPauseWhileConnectingAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		running.write(t, "apple", 1)
		// The connection stands still in the middle of this long request.
		fruits := running.connect(t).Collection("Fruits").Where("Name", opendivdb.NotEqual, strings.Repeat("x", 30_000))
		subscription := subscribe(t, fruits)
		expectNext(t, subscription, "")
		running.write(t, "apple", map[string]string{"Name": "apple"})
		expectNext(t, subscription, `apple={"Name":"apple"}`)
		var paused atomic.Bool
		running.ChangeConnections(func(connection net.Conn) net.Conn {
			if !paused.CompareAndSwap(false, true) {
				return connection
			}
			return newPausingSender(connection, 10_000, 35*time.Second)
		})
		running.Interrupt()
		running.write(t, "apple", map[string]string{"Name": "changed"})
		before := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if documents, err := subscription.Next(ctx); err != nil || (note{documents: documents}).String() != `apple={"Name":"changed"}` {
			t.Errorf("Next returned %v, %v", note{documents: documents}, err)
		}
		if took := time.Since(before); took < 30*time.Second || took > time.Minute {
			t.Errorf("Next returned after %v", took)
		}
	})
}

// While the server is away, something else can answer. What says that the server does not want exactly this request ends the
// subscription, because it would wait for ever otherwise. Everything else can get better.
func TestAnswersWhenConnectingAgain(t *testing.T) {
	for name, test := range map[string]struct {
		answer http.HandlerFunc
		want   error // nil if the client tries again
	}{
		"wrong password":         {failure(http.StatusUnauthorized, "wrong_password"), ErrWrongPassword},
		"invalid filter":         {failure(http.StatusBadRequest, "invalid_filter"), opendivdb.ErrInvalidFilter},
		"invalid name":           {failure(http.StatusBadRequest, "invalid_name"), opendivdb.ErrInvalidName},
		"too large":              {failure(http.StatusRequestEntityTooLarge, "too_large"), ErrTooLarge},
		"no such path":           {failure(http.StatusNotFound, "invalid_message"), protocol.ErrInvalidMessage},
		"too many subscriptions": {failure(http.StatusTooManyRequests, "too_many_subscriptions"), nil},
		"unavailable":            {failure(http.StatusServiceUnavailable, "unavailable"), nil},
		"unknown":                {failure(http.StatusInternalServerError, "unknown"), nil},
		"bad gateway":            {page(http.StatusBadGateway), nil},
		"web page":               {page(http.StatusOK), nil},
		"other login":            {page(http.StatusUnauthorized), nil},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requests := 0
				running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
					switch requests++; {
					case requests == 1:
						sendLines(writer, `{"complete":true}`)
						time.Sleep(time.Second)
						panic(http.ErrAbortHandler)
					case requests < 5 || test.want != nil:
						test.answer(writer, request)
					default:
						sendLines(writer, `{"complete":true,"changed":[`+placed(0, "apple", 1)+`]}`)
						<-request.Context().Done()
					}
				}, nil)
				subscription := subscribe(t, running.open(t).Collection("Fruits"))
				expectNext(t, subscription, "")
				if test.want == nil {
					expectNext(t, subscription, "apple=1")
					return
				}
				expectNextError(t, subscription, test.want)
				expectNextError(t, subscription, test.want)
				if requests != 2 {
					t.Errorf("the server got %d requests, want 2", requests)
				}
			})
		})
	}
}

// failure answers like a server of this project.
func failure(status int, code string) http.HandlerFunc {
	return func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(status)
		fmt.Fprintf(writer, `{"error":{"code":%q,"message":"the message"}}`+"\n", code)
	}
}

// page answers like another web server.
func page(status int) http.HandlerFunc {
	return func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(status)
		fmt.Fprint(writer, "<html></html>")
	}
}

// Who is refused for long must not show an outdated result without a sign, but the subscription does not give up.
func TestRefusedForLong(t *testing.T) {
	var changing atomic.Int64
	for name, test := range map[string]struct {
		answer http.HandlerFunc
		want   string
	}{
		"too many subscriptions": {failure(http.StatusTooManyRequests, "too_many_subscriptions"), "the message"},
		"unavailable":            {failure(http.StatusServiceUnavailable, "unavailable"), "the message"},
		"unknown":                {failure(http.StatusInternalServerError, "unknown"), "the message"},
		"incomplete":             {failure(http.StatusRequestTimeout, "incomplete_message"), "the message"},
		"web page":               {page(http.StatusOK), "not an answer of an opendiv-db server: 200 OK"},
		"another reason each time": {func(writer http.ResponseWriter, request *http.Request) {
			page(http.StatusBadGateway+int(changing.Add(1)%2))(writer, request)
		}, "not an answer of an opendiv-db server"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var accepting atomic.Bool
				var asked atomic.Int64
				accepting.Store(true)
				running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
					asked.Add(1)
					if !accepting.Load() {
						test.answer(writer, request)
						return
					}
					sendLines(writer, `{"complete":true,"changed":[`+placed(0, "apple", 1)+`]}`)
					<-request.Context().Done()
				}, nil)
				subscription := subscribe(t, running.open(t).Collection("Fruits"))
				expectNext(t, subscription, "apple=1")
				for range 2 {
					accepting.Store(false)
					running.Interrupt()
					before := time.Now()
					ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
					defer cancel()
					documents, err := subscription.Next(ctx)
					if err == nil || !strings.Contains(err.Error(), test.want) || documents != nil {
						t.Fatalf("Next returned %v, %v, want %q", note{documents: documents}, err, test.want)
					}
					if took := time.Since(before); took < time.Minute || took > 75*time.Second {
						t.Errorf("Next returned the reason after %v", took)
					}
					asked.Store(0)
					expectNothing(t, subscription)
					if count := asked.Load(); count < 350 || count > 370 {
						t.Errorf("the client tried %d times in an hour", count)
					}
					accepting.Store(true)
					expectNext(t, subscription, "apple=1") // The same as before the error.
				}
			})
		})
	}
}

// Only refusals without anything else in between count.
func TestRefusedNowAndThen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		accept := func(writer http.ResponseWriter, _ *http.Request) {
			sendLines(writer, `{"complete":true,"changed":[`+placed(0, "apple", 1)+`]}`)
			time.Sleep(time.Second)
			panic(http.ErrAbortHandler)
		}
		refuse := failure(http.StatusServiceUnavailable, "unavailable")
		breakOff := func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }
		requests := 0
		running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
			answers := []http.HandlerFunc{accept, refuse, refuse, refuse, refuse, breakOff, refuse, refuse, refuse, refuse}
			requests++
			answers[(requests-1)%len(answers)](writer, request)
		}, nil)
		subscription := subscribe(t, running.open(t).Collection("Fruits"))
		expectNext(t, subscription, "apple=1")
		expectNothing(t, subscription)
	})
}

// Nothing of our protocol is there for a while.
func TestServerIsReplacedForAWhile(t *testing.T) {
	for name, replace := range map[string]func(t *testing.T, running *setup){
		"HTTP/1.1": func(t *testing.T, running *setup) {
			running.serveForeign(t, func(http.ResponseWriter, *http.Request) {}, func(web *http.Server) {
				web.Protocols = new(http.Protocols)
				web.Protocols.SetHTTP1(true)
			})
		},
		"silence": func(t *testing.T, running *setup) { running.acceptOnly(t) },
		"nobody":  func(*testing.T, *setup) {},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := started(t)
				subscription := subscribe(t, running.connect(t).Collection("Fruits"))
				expectNext(t, subscription, "")
				running.stop()
				replace(t, running)
				expectNothing(t, subscription)
				running.stop()
				running.serve(t, running.database)
				running.write(t, "apple", 1)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				if documents, err := subscription.Next(ctx); err != nil || len(documents) != 1 {
					t.Errorf("Next returned %v, %v", documents, err)
				}
			})
		})
	}
}

func TestSubscriptionIsNotPrintedWithPassword(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		subscription := subscribe(t, started(t).connect(t).Collection("Fruits"))
		expectNext(t, subscription, "")
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			if text := fmt.Sprintf(verb, subscription); strings.Contains(text, testPassword) {
				t.Errorf("with %s, it is %s", verb, text)
			}
		}
	})
}
