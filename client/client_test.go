package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

func TestLargestDocument(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const largest = 16_777_216
		running := started(t)
		fruits := running.connect(t).Collection("Fruits")
		text := strings.Repeat("x", largest-2) // The quotes need two bytes.
		saved, err := fruits.Write(t.Context(), "apple", text)
		if err != nil || len(saved.Data) != largest {
			t.Fatalf("Write returned %d bytes, %v", len(saved.Data), err)
		}
		// Whether the answer comes before everything was sent depends on chance.
		for range 10 {
			if _, err := fruits.Write(t.Context(), "apple", text+"x"); !errors.Is(err, ErrTooLarge) {
				t.Errorf("one byte more returned %v, want ErrTooLarge", err)
			}
		}
		if _, err := fruits.WriteIfUnchanged(t.Context(), "apple", saved, text+"x"); !errors.Is(err, ErrTooLarge) {
			t.Errorf("WriteIfUnchanged with one byte more returned %v, want ErrTooLarge", err)
		}
		if _, err := fruits.Add(t.Context(), text+strings.Repeat("x", largest)); !errors.Is(err, ErrTooLarge) {
			t.Errorf("Add with twice as much returned %v, want ErrTooLarge", err)
		}
		if stored, err := running.database.Collection("Fruits").Documents(); err != nil || len(stored) != 1 || !stored[0].UpdatedAt.Equal(saved.UpdatedAt) {
			t.Errorf("the server has %d documents, %v", len(stored), err)
		}
		running.expectData(t, "Fruits", "apple", `"`+text+`"`)
	})
}

// A connection that needs half an hour for the largest document must not be taken for a dead one.
func TestSlowConnection(t *testing.T) {
	const bytesPerSecond = 10_000
	for name, change := range map[string]func(net.Conn) net.Conn{
		"sending":   func(fast net.Conn) net.Conn { return newSlowSender(fast, bytesPerSecond) },
		"receiving": func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, bytesPerSecond) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := started(t)
				running.ChangeConnections(change)
				fruits := running.connect(t).Collection("Fruits")
				text := strings.Repeat("x", 16_777_216-2)
				before := time.Now()
				saved, err := fruits.Write(t.Context(), "apple", text)
				if err != nil || string(saved.Data) != `"`+text+`"` {
					t.Errorf("Write returned %d bytes, %v", len(saved.Data), err)
				}
				if took := time.Since(before); took < 20*time.Minute {
					t.Errorf("it took only %v", took)
				}
				if running.Dialed() != 1 {
					t.Errorf("%d connections were needed", running.Dialed())
				}
			})
		})
	}
}

func TestCountsWithManyClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		var clients sync.WaitGroup
		for range 5 {
			counters := running.connect(t).Collection("Counters")
			clients.Go(func() {
				for range 100 {
					if err := addOne(t.Context(), counters); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		clients.Wait()
		running.expectData(t, "Counters", "visits", "500")
	})
}

// addOne repeats until nobody else was faster.
func addOne(ctx context.Context, counters *Collection) error {
	for {
		previous, err := counters.Document(ctx, "visits")
		var count int
		switch {
		case errors.Is(err, opendivdb.ErrNotFound):
		case err != nil:
			return err
		default:
			if err := previous.DataTo(&count); err != nil {
				return err
			}
		}
		if _, err = counters.WriteIfUnchanged(ctx, "visits", previous, count+1); !errors.Is(err, opendivdb.ErrChanged) {
			return err
		}
	}
}

// The connection breaks after the server saved and before the client knows. If the SDK repeated the change, it would need
// another connection for it.
func TestChangeIsNotRepeated(t *testing.T) {
	ctx := context.Background()
	previous := opendivdb.Document{}
	for name, change := range map[string]func(fruits *Collection) error{
		"Add":   func(fruits *Collection) error { _, err := fruits.Add(ctx, 2); return err },
		"Write": func(fruits *Collection) error { _, err := fruits.Write(ctx, "apple", 2); return err },
		"WriteIfUnchanged": func(fruits *Collection) error {
			_, err := fruits.WriteIfUnchanged(ctx, "apple", previous, 2)
			return err
		},
		"Delete":           func(fruits *Collection) error { return fruits.Delete(ctx, "apple") },
		"DeleteCollection": func(fruits *Collection) error { return fruits.database.DeleteCollection(ctx, "Fruits") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := started(t)
				deaf := make(chan struct{})
				running.ChangeConnections(func(connection net.Conn) net.Conn { return deafConnection{Conn: connection, deaf: deaf} })
				fruits := running.connect(t).Collection("Fruits")
				var err error
				if previous, err = fruits.Write(ctx, "apple", 1); err != nil {
					t.Fatal(err)
				}
				saved, err := running.database.Collection("Fruits").Subscribe()
				if err != nil {
					t.Fatal(err)
				}
				defer saved.Unsubscribe()
				if _, err := saved.Next(ctx); err != nil {
					t.Fatal(err)
				}

				close(deaf)
				ended := make(chan error, 1)
				go func() { ended <- change(fruits) }()
				if _, err := saved.Next(ctx); err != nil && !errors.Is(err, opendivdb.ErrCollectionDeleted) {
					t.Fatal(err)
				}
				synctest.Wait()
				running.Interrupt()
				err = <-ended
				if err == nil || errors.Is(err, opendivdb.ErrChanged) {
					t.Errorf("the change returned %v", err)
				}
				time.Sleep(time.Hour)
				if running.Dialed() != 1 {
					t.Errorf("the client connected %d times, want once", running.Dialed())
				}
			})
		})
	}
}

// The server closes idle connections after two minutes without telling the client, so the client must be faster.
func TestRareChanges(t *testing.T) {
	for _, pause := range []time.Duration{89 * time.Second, 90 * time.Second, 119 * time.Second, 2 * time.Minute, 121 * time.Second} {
		t.Run(pause.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fruits := started(t).connect(t).Collection("Fruits")
				for number := range 200 {
					if _, err := fruits.Write(t.Context(), "apple", number); err != nil {
						t.Fatalf("change %d: %v", number, err)
					}
					time.Sleep(pause)
				}
			})
		})
	}
}

// Without a deadline in the context, only pings show that nobody is there any more.
func TestSilentServerIsNoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		var silent *testnetwork.SilentConnection
		running.ChangeConnections(func(connection net.Conn) net.Conn {
			silent = testnetwork.CanBeSilent(connection)
			return silent
		})
		fruits := running.connect(t).Collection("Fruits")
		silent.Silence()
		before := time.Now()
		_, err := fruits.Write(context.Background(), "apple", strings.Repeat("x", 1<<20))
		if took := time.Since(before); err == nil || took < 40*time.Second || took > time.Minute {
			t.Errorf("Write returned %v after %v", err, took)
		}
		if _, err := fruits.Write(context.Background(), "apple", 1); err != nil {
			t.Errorf("with another connection, Write returned %v", err)
		}
	})
}

// Whoever accepts connections but does not answer must not hold a client for ever.
func TestHandshakeHasLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		listener := running.Listen()
		accepted := make(chan net.Conn, 1)
		go func() {
			connection, err := listener.Accept()
			if err != nil {
				t.Error(err)
			}
			accepted <- connection
		}()
		before := time.Now()
		err := running.open(t).ping(context.Background())
		if took := time.Since(before); err == nil || took < 10*time.Second || took > time.Minute {
			t.Errorf("the client gave up with %v after %v", err, took)
		}
		(<-accepted).Close()
	})
}

// Go tries to connect for one request after the other, so the last one could wait for a very long time.
func TestManyRequestsWithoutConnection(t *testing.T) {
	const count = 100
	for name, test := range map[string]struct {
		dial   func(t *testing.T, running *setup) dialFunc
		reason string
	}{
		"unreachable": {func(*testing.T, *setup) dialFunc {
			return func(ctx context.Context, _, _ string) (net.Conn, error) {
				select {
				case <-time.After(longestDialing):
					// The error of net.Dialer also is a context.DeadlineExceeded.
					return nil, fmt.Errorf("dial tcp: i/o timeout%w", hidden{context.DeadlineExceeded})
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}, "i/o timeout"},
		"silent handshake": {func(t *testing.T, running *setup) dialFunc {
			running.acceptOnly(t)
			return running.Dial
		}, "TLS handshake timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := newSetup(t)
				database, err := open(running.config, test.dial(t, running))
				if err != nil {
					t.Fatal(err)
				}
				started, ended := time.Now(), make(chan error)
				for range count {
					go func() {
						_, err := database.Collection("Fruits").Add(context.Background(), 1)
						ended <- err
					}()
				}
				unreachable := 0
				for range count {
					err := <-ended
					if err == nil || !strings.Contains(err.Error(), test.reason) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
						t.Errorf("Add returned %v", err)
					}
					if errors.Is(err, errUnreachable) {
						unreachable++
					}
				}
				if took := time.Since(started); took > time.Minute || unreachable < count-2 {
					t.Errorf("after %v, %d requests said that the server cannot be reached", took, unreachable)
				}

				// The own context of a request still counts.
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if _, err := database.Collections(ctx); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errUnreachable) {
					t.Errorf("with a deadline, Collections returned %v", err)
				}
				database.Close()
			})
		})
	}
}

// The first connection has room for only one request, and there is no other one.
func TestWaitingForRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(_ http.ResponseWriter, request *http.Request) { <-request.Context().Done() }, func(web *http.Server) {
			web.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: 1}
		})
		database := running.open(t)
		first := make(chan error, 1)
		go func() { first <- database.ping(context.Background()) }()
		synctest.Wait()
		running.acceptOnly(t)
		started, ended := time.Now(), make(chan error)
		for range 20 {
			go func() { ended <- database.ping(context.Background()) }()
		}
		for range 20 {
			if err := <-ended; err == nil || time.Since(started) > time.Minute {
				t.Errorf("a request without room ended with %v after %v", err, time.Since(started))
			}
		}
		select {
		case err := <-first:
			t.Errorf("the request with a connection ended with %v", err)
		default:
		}
		database.Close()
		<-first
	})
}

// Each connection comes late and has room for only 100 requests, so the others wait for the next one.
func TestWaitingWhileOthersGetConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(_ http.ResponseWriter, request *http.Request) { <-request.Context().Done() }, func(web *http.Server) {
			web.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: 100}
		})
		database, err := open(running.config, func(ctx context.Context, network, address string) (net.Conn, error) {
			time.Sleep(25 * time.Second)
			return running.Dial(ctx, network, address)
		})
		if err != nil {
			t.Fatal(err)
		}
		const count = 1000
		ended := make(chan error, count)
		for range count {
			go func() { ended <- database.ping(context.Background()) }()
		}
		time.Sleep(longestWait + time.Second)
		if len(ended) != count-200 {
			t.Errorf("%d requests have ended, want all but the 200 with a connection", len(ended))
		}
		database.Close()
		for range count {
			if err := <-ended; !errors.Is(err, errUnreachable) && !errors.Is(err, ErrClosed) {
				t.Errorf("a request ended with %v", err)
			}
		}
		time.Sleep(time.Minute) // The last attempt to connect does not look at its context.
	})
}

// A request that was refused needs a connection again, and then the time counts again.
func TestWaitingAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		refused := running.refuseRequests(t)
		database := running.open(t)
		ended := make(chan error)
		for range 20 {
			go func() { ended <- database.ping(context.Background()) }()
		}
		time.Sleep(time.Second)
		if refused.Load() < 20 {
			t.Errorf("the server refused only %d requests", refused.Load())
		}
		running.acceptOnly(t)
		running.Interrupt()
		started := time.Now()
		for range 20 {
			if err := <-ended; err == nil || time.Since(started) > 70*time.Second {
				t.Errorf("a request ended with %v after %v", err, time.Since(started))
			}
		}
	})
}

// hidden is an error without a text.
type hidden struct{ error }

func (hidden) Error() string   { return "" }
func (e hidden) Unwrap() error { return e.error }

func TestContextEndsRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(_ http.ResponseWriter, request *http.Request) { <-request.Context().Done() }, nil)
		fruits := running.open(t).Collection("Fruits")

		withDeadline, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		before := time.Now()
		if _, err := fruits.Document(withDeadline, "apple"); !errors.Is(err, context.DeadlineExceeded) || time.Since(before) != time.Second {
			t.Errorf("after the deadline, Document returned %v after %v", err, time.Since(before))
		}

		half := foreign(t, answerHalf, nil).open(t).Collection("Fruits")
		withDeadline, cancel = context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := half.Document(withDeadline, "apple"); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("after half of the answer, Document returned %v", err)
		}

		canceled, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		if _, err := fruits.Write(canceled, "apple", 1); !errors.Is(err, context.Canceled) {
			t.Errorf("Write returned %v, want context.Canceled", err)
		}
	})
}

// answerHalf sends the start of a document and then nothing until the client leaves.
func answerHalf(writer http.ResponseWriter, request *http.Request) {
	_, _ = writer.Write([]byte(`{"ID":`))
	_ = http.NewResponseController(writer).Flush()
	<-request.Context().Done()
}

// If something else breaks at the moment at which the context ends, the error says both.
func TestContextEndsWithAnotherError(t *testing.T) {
	database := newSetup(t).open(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := database.interrupted(ctx, syscall.ECONNRESET); !errors.Is(err, context.Canceled) || !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("the error is %v", err)
	}
	if err := database.interrupted(t.Context(), syscall.ECONNRESET); err != syscall.ECONNRESET {
		t.Errorf("before the end of the context, the error is %v", err)
	}
}

// A half answer says nothing about the change, but a complete one counts, whatever happens to the connection after it.
func TestConnectionBreaksDuringAnswer(t *testing.T) {
	const complete = `{"ID":"apple","Collection":"Fruits","Updated_at":"2024-05-01T10:00:00Z","Data":1}` + "\n"
	for length := range len(complete) + 1 {
		synctest.Test(t, func(t *testing.T) {
			running := foreign(t, func(writer http.ResponseWriter, _ *http.Request) {
				_, _ = writer.Write([]byte(complete[:length]))
				_ = http.NewResponseController(writer).Flush()
				panic(http.ErrAbortHandler)
			}, nil)
			_, err := running.open(t).Collection("Fruits").Write(t.Context(), "apple", 1)
			if length == len(complete) && err != nil || length < len(complete) && (err == nil || errors.Is(err, errForeignAnswer)) {
				t.Errorf("after %d of %d bytes, Write returned %v", length, len(complete), err)
			}
		})
	}
}

// The server allows 100 requests on each connection at the same time. A client with more needs more connections, but not one for
// each request, because the server has a limit for connections too. What the server refuses is sent again, but nothing twice.
func TestManyRequestsAtOnce(t *testing.T) {
	// The number depends on how busy the machine is. This is a tenth of what the server accepts.
	const mostConnections = 100
	t.Run("short", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := started(t)
			fruits := running.open(t).Collection("Fruits")
			var requests sync.WaitGroup
			for range 3000 {
				requests.Go(func() {
					if _, err := fruits.Add(t.Context(), 1); err != nil {
						t.Error(err)
					}
				})
			}
			requests.Wait()
			if documents, err := running.database.Collection("Fruits").Documents(); err != nil || len(documents) != 3000 {
				t.Errorf("the server saved %d documents, %v", len(documents), err)
			}
			if running.Dialed() > mostConnections {
				t.Errorf("the client connected %d times", running.Dialed())
			}
		})
	})
	t.Run("long", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var waiting atomic.Int32
			running := foreign(t, func(_ http.ResponseWriter, request *http.Request) {
				waiting.Add(1)
				<-request.Context().Done()
			}, func(web *http.Server) { web.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: 100} })
			database := running.open(t)
			var requests sync.WaitGroup
			for range 1000 {
				requests.Go(func() { _, _ = database.Collections(t.Context()) })
			}
			time.Sleep(time.Minute)
			if waiting.Load() != 1000 || running.Dialed() > mostConnections {
				t.Errorf("%d requests are at the server, and the client connected %d times", waiting.Load(), running.Dialed())
			}
			database.Close()
			requests.Wait()
		})
	})
}

// Whatever happens to connections and requests, a later request gets through.
func TestBrokenConnectionsWithManyRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		running.ChangeConnections(func(connection net.Conn) net.Conn {
			return testnetwork.Cut(connection, 1000+rand.IntN(100_000))
		})
		fruits := running.open(t).Collection("Fruits")
		for round := range 100 {
			var requests sync.WaitGroup
			for range 1 + rand.IntN(150) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(1000))*time.Millisecond)
				requests.Go(func() {
					defer cancel()
					_, _ = fruits.Write(ctx, "apple", 1)
				})
			}
			requests.Wait()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			attempts := 0
			for ; attempts < 100; attempts++ { // The connection can be cut during this request too.
				if _, err := fruits.Write(ctx, "apple", 1); err == nil {
					break
				}
			}
			cancel()
			if attempts == 100 {
				t.Fatalf("round %d: no request gets through any more", round)
			}
		}
	})
}

func TestServerRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		fruits := running.connect(t).Collection("Fruits")
		running.stop()
		if _, err := fruits.Write(t.Context(), "apple", 1); !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("without a server, Write returned %v", err)
		}
		running.serve(t, running.database)
		if _, err := fruits.Write(t.Context(), "apple", 2); err != nil {
			t.Errorf("after the restart, Write returned %v", err)
		}
		if text := fruits.database.unreachable().Error(); strings.Contains(text, syscall.ECONNREFUSED.Error()) {
			t.Errorf("after the restart, the last attempt still counts as failed: %s", text)
		}
		running.expectData(t, "Fruits", "apple", "2")
	})
}

// If the context has ended already, nothing may be changed any more.
func TestContextThatEndedBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		fruits := running.connect(t).Collection("Fruits")
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := fruits.Write(t.Context(), "apple", 1); err != nil {
			t.Fatal(err)
		}
		for range 100 { // Whether the transport notices it in time depends on chance.
			if err := fruits.Delete(canceled, "apple"); !errors.Is(err, context.Canceled) {
				t.Errorf("Delete returned %v, want context.Canceled", err)
			}
		}
		synctest.Wait()
		running.expectData(t, "Fruits", "apple", "1")
	})
}

func TestClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Query().Get("id") == "half" {
				answerHalf(writer, request)
			}
			<-request.Context().Done()
		}, nil)
		database := running.open(t)
		fruits := database.Collection("Fruits")
		ended := make(chan error)
		for range 5 {
			go func() { _, err := fruits.Add(context.Background(), 1); ended <- err }()
			go func() { _, err := fruits.Document(context.Background(), "half"); ended <- err }()
		}
		synctest.Wait()
		for range 2 {
			go func() {
				if err := database.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
		}
		for range 10 {
			if err := <-ended; !errors.Is(err, ErrClosed) {
				t.Errorf("a request in progress ended with %v, want ErrClosed", err)
			}
		}
		synctest.Wait() // The connection is closed in the same moment, but maybe after the last request has ended.
		if running.IsConnected() {
			t.Error("the connection is still open")
		}
		dialed := running.Dialed()
		for name, err := range everyMethod(context.Background(), database) {
			if !errors.Is(err, ErrClosed) || !errors.Is(err, opendivdb.ErrClosed) {
				t.Errorf("%s after Close returned %v, want ErrClosed", name, err)
			}
		}
		if running.Dialed() != dialed {
			t.Error("a request after Close connected again")
		}
	})
}

// If the server refuses a request, net/http tries it again after a while.
func TestCloseWhileRequestIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		refused := running.refuseRequests(t)
		database := running.open(t)
		ended := make(chan error, 1)
		go func() { ended <- database.ping(context.Background()) }()
		time.Sleep(10 * time.Second)
		if count := refused.Load(); count < 3 {
			t.Fatalf("the server refused only %d requests", count)
		}
		closed := time.Now()
		database.Close()
		if err := <-ended; !errors.Is(err, ErrClosed) || time.Since(closed) != 0 {
			t.Errorf("the request ended with %v after %v, want ErrClosed", err, time.Since(closed))
		}
	})
}

func TestFailedConnectLeavesNothingOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(http.ResponseWriter, *http.Request) {}, nil)
		if database, err := connect(t.Context(), running.config, running.Dial); !errors.Is(err, errForeignAnswer) || database != nil {
			t.Errorf("connect returned %v", err)
		}
		synctest.Wait()
		if running.IsConnected() {
			t.Error("the connection is still open")
		}
	})
}

func TestCloseWhileConnecting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		running.Listen() // Nobody accepts.
		database := running.open(t)
		ended := make(chan error)
		go func() { ended <- database.ping(context.Background()) }()
		synctest.Wait()
		database.Close()
		if err := <-ended; !errors.Is(err, ErrClosed) {
			t.Errorf("the request ended with %v, want ErrClosed", err)
		}
	})
}

// everyMethod calls each method that uses the network and returns the errors.
func everyMethod(ctx context.Context, database *Database) map[string]error {
	fruits := database.Collection("Fruits")
	errs := make(map[string]error)
	_, errs["listing collections"] = database.Collections(ctx)
	_, errs["writing document Fruits/"] = fruits.Add(ctx, 1)
	_, errs["writing document Fruits/apple"] = fruits.Write(ctx, "apple", 1)
	_, errs["writing document Fruits/pear"] = fruits.WriteIfUnchanged(ctx, "pear", opendivdb.Document{}, 1)
	_, errs["reading document Fruits/apple"] = fruits.Document(ctx, "apple")
	_, errs["reading documents of Fruits"] = fruits.Documents(ctx)
	errs["deleting document Fruits/apple"] = fruits.Delete(ctx, "apple")
	_, errs["subscribing to Fruits"] = fruits.Subscribe(ctx)
	errs[`deleting collection "Fruits"`] = database.DeleteCollection(ctx, "Fruits")
	errs[`restoring collection "Fruits"`] = database.RestoreCollection(ctx, "Fruits")
	_, errs["listing deleted collections"] = database.DeletedCollections(ctx)
	return errs
}

func TestErrorsSayWhatFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := newSetup(t).open(t) // There is no server.
		for name, err := range everyMethod(t.Context(), database) {
			if !errors.Is(err, syscall.ECONNREFUSED) || !strings.HasPrefix(err.Error(), name) {
				t.Errorf("the error is %v, want %q and connection refused", err, name)
			}
		}
	})
}

func TestErrorSaysOnceWhatFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const text = `deleting collection "Fruits": drive is full`
		database := foreign(t, func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusInternalServerError)
			_ = protocol.Encode(writer, protocol.Failure{Problem: protocol.Problem{Code: "unknown", Message: text}})
		}, nil).open(t)
		if err := database.DeleteCollection(t.Context(), "Fruits"); err == nil || err.Error() != text {
			t.Errorf("the error is %v, want %s", err, text)
		}
	})
}

// Something else can be at the address, or between the server and the client.
func TestForeignAnswers(t *testing.T) {
	answer := func(status int, content string) http.HandlerFunc {
		return func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(status)
			_, _ = writer.Write([]byte(content))
		}
	}
	for name, handler := range map[string]http.HandlerFunc{
		"web page":              answer(http.StatusOK, "<html>Welcome</html>"),
		"empty":                 answer(http.StatusOK, ""),
		"other JSON":            answer(http.StatusOK, "{}"),
		"other status":          answer(http.StatusAccepted, "{}"),
		"page about an error":   answer(http.StatusBadGateway, "<html>Bad Gateway</html>"),
		"empty error":           answer(http.StatusNotFound, ""),
		"other JSON with error": answer(http.StatusUnauthorized, `{"error":{}}`),
		"endless error": func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusBadGateway)
			for {
				if _, err := writer.Write([]byte(strings.Repeat("x", 1000))); err != nil {
					return
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				database := foreign(t, handler, nil).open(t)
				errs := everyMethod(t.Context(), database)
				errs["connecting"] = database.ping(t.Context())
				for method, err := range errs {
					if err == nil || !strings.Contains(err.Error(), "not an answer of an opendiv-db server") || errors.Is(err, opendivdb.ErrNotFound) {
						t.Errorf("%s returned %v", method, err)
					}
				}
			})
		})
	}
}

// The password is sent with every request, so it must not go where somebody else says.
func TestRedirectsAreNotFollowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests []string
		running := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
			requests = append(requests, request.Host+request.URL.Path)
			http.Redirect(writer, request, "https://other.example/v1/ping", http.StatusTemporaryRedirect)
		}, nil)
		err := running.open(t).ping(t.Context())
		if err == nil || !strings.Contains(err.Error(), "307 Temporary Redirect") || len(requests) != 1 {
			t.Errorf("the client returned %v after the requests %q", err, requests)
		}
	})
}

// HTTP/1.1 has no pings, so a client could wait for ever.
func TestOldHTTPIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests := 0
		count := func(http.ResponseWriter, *http.Request) { requests++ }
		running := foreign(t, count, func(web *http.Server) {
			web.Protocols = new(http.Protocols)
			web.Protocols.SetHTTP1(true)
		})
		err := running.open(t).ping(t.Context())
		if err == nil || !strings.Contains(err.Error(), "HTTP/2") || requests != 0 {
			t.Errorf("the client returned %v after %d requests", err, requests)
		}
	})
}

func TestInvalidNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		database := running.open(t)
		long := strings.Repeat("x", 100_000)
		for _, name := range []string{"\xff", "a\xffb", strings.Repeat("x", 1025), long} {
			_, idErr := database.Collection("Fruits").Write(t.Context(), name, 1)
			_, readErr := database.Collection("Fruits").Document(t.Context(), name)
			_, changeErr := database.Collection("Fruits").WriteIfUnchanged(t.Context(), name, opendivdb.Document{}, 1)
			deleteErr := database.Collection("Fruits").Delete(t.Context(), name)
			_, collectionErr := database.Collection(name).Add(t.Context(), 1)
			_, listErr := database.Collection(name).Documents(t.Context())
			_, subscribeErr := database.Collection(name).Subscribe(t.Context())
			for operation, err := range map[string]error{"Write": idErr, "Document": readErr, "WriteIfUnchanged": changeErr, "Delete": deleteErr, "Add": collectionErr, "Documents": listErr, "Subscribe": subscribeErr} {
				if !errors.Is(err, opendivdb.ErrInvalidName) {
					t.Errorf("%s with %.10q returned %.200v, want ErrInvalidName", operation, name, err)
				}
			}
		}
		if running.Dialed() != 0 {
			t.Error("something was sent")
		}
	})
}

// The longest password still fits into the header of a request together with the longest names.
func TestLongestNamesAndPassword(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		running.serverConfig.Password = strings.Repeat("x", 1024)
		running.config.Password = running.serverConfig.Password
		running.start(t)
		database := running.connect(t)
		apple, err := database.Collection("Fruits").Write(t.Context(), "apple", 1)
		if err != nil {
			t.Fatal(err)
		}
		longest := strings.Repeat("\U0001f34e", longestName/4) // Each byte needs three in a request.
		apples := database.Collection(longest)
		_, readErr := apples.Document(t.Context(), longest)
		_, writeErr := apples.Write(t.Context(), longest, 1)
		_, changeErr := apples.WriteIfUnchanged(t.Context(), longest, apple, 1)
		_, listErr := apples.OrderBy("Number", opendivdb.Ascending).Documents(t.Context())
		// The database answers itself, which it can only if the header is not too long. It finds nothing in a collection that no disk can have,
		// and refuses the name when it has to create the folder.
		for operation, result := range map[string]struct{ got, want error }{
			"Document":         {readErr, opendivdb.ErrNotFound},
			"Write":            {writeErr, opendivdb.ErrInvalidName},
			"WriteIfUnchanged": {changeErr, opendivdb.ErrChanged},
			"Documents":        {listErr, nil},
		} {
			if !errors.Is(result.got, result.want) || result.got != nil && strings.Contains(result.got.Error(), "too long for the server") {
				t.Errorf("%s returned %v, want %v", operation, result.got, result.want)
			}
		}
		longestOfDisk := database.Collection(strings.Repeat("\U0001f34e", 63))
		written, err := longestOfDisk.Write(t.Context(), longest, 1)
		if err != nil {
			t.Fatalf("the longest names: %v", err)
		}
		if _, err := longestOfDisk.WriteIfUnchanged(t.Context(), longest, written, 2); err != nil {
			t.Errorf("changing the document with the longest names: %v", err)
		}
	})
}

// Another server in between can have a lower limit for the length of names.
func TestNamesAreTooLongForServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := foreign(t, func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusRequestHeaderFieldsTooLarge)
		}, nil)
		database := running.open(t)
		if _, err := database.Collection("Fruits").Document(t.Context(), "apple"); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Document returned %v, want ErrInvalidName", err)
		}
		if err := database.ping(t.Context()); err == nil || errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("a request without a name returned %v", err)
		}
	})
}

func TestConnectRefusesAddress(t *testing.T) {
	for _, address := range []string{"", "db.example", ":7500", "db.example:", "https://db.example:7500", "db.example:7500/v1", "user@db.example:7500", "db example:7500"} {
		if database, err := Connect(t.Context(), Config{Address: address, Password: testPassword}); err == nil || database != nil || !strings.Contains(err.Error(), "address") {
			t.Errorf("Connect to %q returned %v", address, err)
		}
	}
}

func TestQueriesAreCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		numbers := started(t).connect(t).Collection("Numbers")
		for number := range 5 {
			if _, err := numbers.Write(t.Context(), fmt.Sprint(number), map[string]int{"N": number}); err != nil {
				t.Fatal(err)
			}
		}
		where := numbers.Where("N", opendivdb.Greater, 0)
		ordered := where.OrderBy("N", opendivdb.Descending)
		limited := ordered.Limit(2)
		start := opendivdb.Document{ID: "3", Data: json.RawMessage(`{"N":3}`)}
		after := limited.After(start)
		copy(start.Data, `{"N":9}`)
		limited.OrderBy("N", opendivdb.Ascending)
		limited.Limit(1)
		limited.After(opendivdb.Document{ID: "1", Data: json.RawMessage(`{"N":1}`)})
		for want, query := range map[string]*Query{"[1 2 3 4]": where, "[4 3 2 1]": ordered, "[4 3]": limited, "[2 1]": after} {
			documents, err := query.Documents(t.Context())
			if got := fmt.Sprint(idsOf(documents)); err != nil || got != want {
				t.Errorf("the documents are %s, %v, want %s", got, err, want)
			}
		}
	})
}

func idsOf(documents []opendivdb.Document) []string {
	ids := make([]string, 0, len(documents))
	for _, document := range documents {
		ids = append(ids, document.ID)
	}
	return ids
}
