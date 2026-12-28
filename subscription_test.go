package opendivdb_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

type subscriber interface {
	Subscribe() (*opendivdb.Subscription, error)
}

func subscribe(t *testing.T, source subscriber) *opendivdb.Subscription {
	t.Helper()
	subscription, err := source.Subscribe()
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return subscription
}

func expectResult(t *testing.T, subscription *opendivdb.Subscription, want ...string) []opendivdb.Document {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	documents, err := subscription.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if got := ids(documents); !slices.Equal(got, want) {
		t.Fatalf("Next returned %v, want %v", got, want)
	}
	return documents
}

// expectNoResult must run in a synctest bubble, where the minute passes at once if Next has nothing to do.
func expectNoResult(t *testing.T, subscription *opendivdb.Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if documents, err := subscription.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Next returned %v, %v, want no result", ids(documents), err)
	}
}

func TestSubscriptionReturnsEveryChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		subscription := subscribe(t, fruits)
		expectResult(t, subscription)
		expectNoResult(t, subscription)
		write(t, fruits, "apple", 1)
		expectResult(t, subscription, "apple")
		expectNoResult(t, subscription)
		write(t, fruits, "apple", 1)
		expectResult(t, subscription, "apple")
		write(t, fruits, "pear", 1)
		expectResult(t, subscription, "apple", "pear")
		if err := fruits.Delete("apple"); err != nil {
			t.Fatal(err)
		}
		expectResult(t, subscription, "pear")
		expectNoResult(t, subscription)
	})
}

func TestSubscriptionStartsWithCurrentResult(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "apple", 1)
	expectResult(t, subscribe(t, fruits), "apple")
}

func TestSubscriptionToQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		fruits := database.Collection("Fruits")
		write(t, fruits, "apple", fruit{Count: 5})
		subscription := subscribe(t, fruits.Where("Count", ">", 3))
		expectResult(t, subscription, "apple")

		write(t, fruits, "pear", fruit{Count: 1})
		write(t, database.Collection("Vegetables"), "carrot", fruit{Count: 5})
		if err := fruits.Delete("missing"); err != nil {
			t.Fatal(err)
		}
		expectNoResult(t, subscription)

		write(t, fruits, "apple", fruit{Count: 2})
		expectResult(t, subscription)
		write(t, fruits, "pear", fruit{Count: 4})
		expectResult(t, subscription, "pear")
	})
}

func TestSlowSubscriberGetsLatestResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		subscription := subscribe(t, fruits)
		expectResult(t, subscription)
		for number := range 10 {
			write(t, fruits, "apple", number)
		}
		if got := string(expectResult(t, subscription, "apple")[0].Data); got != "9" {
			t.Errorf("Next returned version %s, want 9", got)
		}
		expectNoResult(t, subscription)
	})
}

func TestSubscriptionNeverGoesBackwards(t *testing.T) {
	const last = 500
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "apple", 0)
	subscription := subscribe(t, fruits)
	var writer sync.WaitGroup
	writer.Go(func() {
		for number := range last {
			if _, err := fruits.Write("apple", number+1); err != nil {
				t.Errorf("Write: %v", err)
			}
		}
	})
	defer writer.Wait()
	for previous := -1; previous < last; {
		var number int
		if err := expectResult(t, subscription, "apple")[0].DataTo(&number); err != nil {
			t.Fatal(err)
		}
		if number <= previous {
			t.Fatalf("Next returned version %d after %d", number, previous)
		}
		previous = number
	}
}

func TestSubscriptionContinuesAfterError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		write(t, fruits, "apple", fruit{Count: 5})
		subscription := subscribe(t, fruits.Where("Count", ">", 3))
		expectResult(t, subscription, "apple")

		write(t, fruits, "pear", map[string]string{"Count": "many"})
		if _, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrInvalidFilter) {
			t.Fatalf("Next returned %v, want ErrInvalidFilter", err)
		}
		expectNoResult(t, subscription)

		if err := fruits.Delete("pear"); err != nil {
			t.Fatal(err)
		}
		expectResult(t, subscription, "apple")
		expectNoResult(t, subscription)
	})
}

func TestChangingReturnedDocumentsIsNoChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		write(t, fruits, "apple", "original")
		subscription := subscribe(t, fruits)
		documents := expectResult(t, subscription, "apple")
		copy(documents[0].Data, "changed")
		documents[0].ID = "changed"
		if err := fruits.Delete("missing"); err != nil {
			t.Fatal(err)
		}
		expectNoResult(t, subscription)
	})
}

func TestNextStopsWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		subscription := subscribe(t, fruits)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		// Repeated because a random choice between the result and the ended context would sometimes pass.
		for range 50 {
			if _, err := subscription.Next(canceled); !errors.Is(err, context.Canceled) {
				t.Fatalf("Next returned %v, want context.Canceled", err)
			}
		}
		expectResult(t, subscription)

		// The second reader waits for the first one, and both must stop.
		waiting, cancel := context.WithCancel(t.Context())
		var readers sync.WaitGroup
		for range 2 {
			readers.Go(func() {
				if _, err := subscription.Next(waiting); !errors.Is(err, context.Canceled) {
					t.Errorf("Next returned %v, want context.Canceled", err)
				}
			})
		}
		synctest.Wait()
		cancel()
		readers.Wait()
		write(t, fruits, "apple", 1)
		expectResult(t, subscription, "apple")
	})
}

// contextWithHook calls hook when it is asked for its error for the given time, which happens while a query runs.
type contextWithHook struct {
	context.Context
	callsLeft int
	hook      func()
}

func (c *contextWithHook) Err() error {
	if c.callsLeft--; c.callsLeft == 0 {
		c.hook()
	}
	return c.Context.Err()
}

func TestNextStopsDuringQuery(t *testing.T) {
	const documentCount, callsBeforeHook = 20, 10
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	want := make([]string, 0, documentCount)
	for number := range documentCount {
		id := fmt.Sprintf("%02d", number)
		want = append(want, id)
		write(t, fruits, id, number)
	}
	subscription := subscribe(t, fruits)

	canceled, cancel := context.WithCancel(t.Context())
	if _, err := subscription.Next(&contextWithHook{canceled, callsBeforeHook, cancel}); !errors.Is(err, context.Canceled) {
		t.Errorf("Next returned %v, want context.Canceled", err)
	}
	expectResult(t, subscription, want...) // The result that was not returned must not be lost.

	write(t, fruits, "00", "changed")
	unsubscribing := &contextWithHook{t.Context(), callsBeforeHook, subscription.Unsubscribe}
	if _, err := subscription.Next(unsubscribing); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
		t.Errorf("Next returned %v, want ErrSubscriptionClosed", err)
	}
}

func TestParallelNextReturnsEveryResultOnce(t *testing.T) {
	const last = 300
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	subscription := subscribe(t, fruits)
	expectResult(t, subscription)
	var mutex sync.Mutex
	returned := map[string]int{}
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				documents, err := subscription.Next(t.Context())
				if errors.Is(err, opendivdb.ErrSubscriptionClosed) {
					return
				}
				if err != nil || len(documents) != 1 {
					t.Errorf("Next returned %v, %v", documents, err)
					return
				}
				version := string(documents[0].Data)
				mutex.Lock()
				returned[version]++
				mutex.Unlock()
				if version == strconv.Itoa(last) {
					subscription.Unsubscribe()
				}
			}
		})
	}
	for number := range last {
		write(t, fruits, "apple", number+1)
	}
	readers.Wait()
	for version, count := range returned {
		if count > 1 {
			t.Errorf("version %s was returned %d times", version, count)
		}
	}
}

func TestUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fruits := open(t, opendivdb.Config{}).Collection("Fruits")
		subscription, other := subscribe(t, fruits), subscribe(t, fruits)
		expectResult(t, subscription)
		expectResult(t, other)
		var callers sync.WaitGroup
		for range 2 {
			callers.Go(func() {
				if _, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
					t.Errorf("waiting Next returned %v, want ErrSubscriptionClosed", err)
				}
			})
		}
		synctest.Wait()
		for range 4 {
			callers.Go(subscription.Unsubscribe)
		}
		callers.Wait()

		write(t, fruits, "apple", 1)
		if _, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
			t.Errorf("Next returned %v, want ErrSubscriptionClosed", err)
		}
		expectResult(t, other, "apple")
	})
}

func TestUnsubscribeDropsWaitingResult(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	// Repeated because a random choice between the reasons to return would often pass.
	for range 50 {
		subscription := subscribe(t, fruits)
		subscription.Unsubscribe()
		for name, ctx := range map[string]context.Context{"active": t.Context(), "ended": canceled} {
			if _, err := subscription.Next(ctx); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
				t.Fatalf("Next with an %s context returned %v, want ErrSubscriptionClosed", name, err)
			}
		}
	}
}

func TestSubscribeRejectsInvalidQuery(t *testing.T) {
	database := open(t, opendivdb.Config{})
	if _, err := database.Collection("Fruits").Where("Count", "~", 1).Subscribe(); !errors.Is(err, opendivdb.ErrInvalidFilter) {
		t.Errorf("Subscribe returned %v, want ErrInvalidFilter", err)
	}
	if _, err := database.Collection("..").Subscribe(); !errors.Is(err, opendivdb.ErrInvalidName) {
		t.Errorf("Subscribe returned %v, want ErrInvalidName", err)
	}
}

func TestSubscriptionToSimilarCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, names := range similarNames {
			database := open(t, opendivdb.Config{})
			collection := database.Collection(names[0])
			write(t, collection, "apple", 1)
			subscription := subscribe(t, collection)
			expectResult(t, subscription, "apple")
			write(t, database.Collection(names[1]), "pear", 1)
			documents, err := collection.Documents()
			if err != nil {
				t.Fatal(err)
			}
			if len(documents) == 2 {
				expectResult(t, subscription, "apple", "pear")
			}
			expectNoResult(t, subscription)
		}
	})
}

func TestConcurrentSubscriptions(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for number := range 50 {
				subscription, err := fruits.Subscribe()
				if err != nil {
					t.Errorf("Subscribe: %v", err)
					return
				}
				if _, err := fruits.Write("apple", number); err != nil {
					t.Errorf("Write: %v", err)
				}
				if _, err := subscription.Next(t.Context()); err != nil {
					t.Errorf("Next: %v", err)
				}
				subscription.Unsubscribe()
			}
		})
	}
	workers.Wait()
}
