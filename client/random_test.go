package client

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
)

var (
	firstSeed = flag.Uint64("first-seed", 1, "seed of the first run of TestRandomChangesArrive")
	seedCount = flag.Uint64("seeds", 10, "number of runs of TestRandomChangesArrive, each with and without broken connections")
)

// After each pause, every subscriber has the result that the package returns. For more runs:
//
//	go test ./client -run TestRandomChangesArrive -first-seed 1 -seeds 200
func TestRandomChangesArrive(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seedCount; seed++ {
		for name, interrupted := range map[string]bool{"ordinary": false, "interrupted": true} {
			t.Run(fmt.Sprintf("%s seed %d", name, seed), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { changeAtRandom(t, rand.New(rand.NewPCG(seed, 0)), interrupted) })
			})
		}
	}
}

// selection is a collection or a query.
type selection interface {
	Documents() ([]opendivdb.Document, error)
	Subscribe() (anySubscription, error)
}

var randomSelections = map[string]func(numbers anyCollection) selection{
	"all":             func(numbers anyCollection) selection { return numbers },
	"filter":          func(numbers anyCollection) selection { return numbers.Where("N", opendivdb.Greater, 2) },
	"order":           func(numbers anyCollection) selection { return numbers.OrderBy("N", opendivdb.Descending) },
	"limit":           func(numbers anyCollection) selection { return numbers.Limit(4) },
	"order and limit": func(numbers anyCollection) selection { return numbers.OrderBy("N", opendivdb.Ascending).Limit(3) },
	"all of it at once": func(numbers anyCollection) selection {
		start := opendivdb.Document{ID: "document 5", Data: json.RawMessage(`{"N":4}`)}
		return numbers.Where("N", opendivdb.NotEqual, 1).OrderBy("N", opendivdb.Descending).After(start).Limit(3)
	},
}

// listener calls Next all the time and keeps what it returned last.
type listener struct {
	mutex sync.Mutex
	last  note
}

func (l *listener) listen(t *testing.T, name string, subscription anySubscription) {
	for {
		documents, err := subscription.Next(context.Background())
		if errors.Is(err, opendivdb.ErrSubscriptionClosed) {
			return
		}
		l.mutex.Lock()
		if err == nil && reflect.DeepEqual(documents, l.last.documents) {
			t.Errorf("%s: Next returned %s twice", name, note{documents: documents})
		}
		l.last = note{documents: documents, err: err}
		l.mutex.Unlock()
	}
}

func (l *listener) latest() note {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.last
}

func changeAtRandom(t *testing.T, random *rand.Rand, interrupted bool) {
	running := started(t)
	var clients []*Database
	for range 3 {
		clients = append(clients, running.connect(t))
	}
	embedded := embeddedDatabase{running.database}.Collection("Numbers")
	listeners := make(map[string]*listener)
	for name, selected := range randomSelections {
		numbers := remoteDatabase{clients[len(listeners)%len(clients)], t.Context()}.Collection("Numbers")
		subscription, err := selected(numbers).Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		listeners[name] = new(listener)
		go listeners[name].listen(t, name, subscription)
		defer subscription.Unsubscribe()
	}

	expectSame := func(step int) {
		t.Helper()
		if interrupted {
			running.ChangeConnections(nil)
			time.Sleep(25 * time.Second) // Longer than the longest pause between two attempts.
		}
		synctest.Wait()
		for name, selected := range randomSelections {
			documents, err := selected(embedded).Documents()
			want, got := note{documents: documents, err: err}, listeners[name].latest()
			if got.String() != want.String() || err == nil && !reflect.DeepEqual(got.documents, want.documents) {
				t.Errorf("step %d, %s: the subscriber has %s, want %s", step, name, got, want)
			}
		}
	}
	for step := range 80 {
		numbers := clients[random.IntN(len(clients))].Collection("Numbers")
		id := fmt.Sprint("document ", random.IntN(10))
		var err error
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		switch action := random.IntN(20); {
		case action < 10:
			_, err = numbers.Write(ctx, id, map[string]int{"N": random.IntN(6)})
		case action < 11:
			_, err = numbers.Write(ctx, id, map[string]int{"M": 1})
		case action < 12 && random.IntN(3) == 0: // Filters and orders fail until it is gone.
			_, err = numbers.Write(ctx, id, map[string]string{"N": "text"})
		case action < 16:
			err = numbers.Delete(ctx, id)
		case action < 18:
			time.Sleep(time.Duration(random.IntN(3000)) * time.Millisecond)
		default:
			expectSame(step)
		}
		cancel()
		if err != nil && !interrupted {
			t.Fatal(err)
		}
		if !interrupted {
			continue
		}
		switch action := random.IntN(20); {
		case action < 3:
			limit := 1 + random.IntN(20_000)
			running.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, limit) })
			running.Interrupt()
		case action < 4:
			running.stop()
			if _, err := embedded.Write(id, map[string]int{"N": random.IntN(6)}); err != nil {
				t.Fatal(err)
			}
			running.serve(t, running.database)
		}
	}
	expectSame(80)
}
