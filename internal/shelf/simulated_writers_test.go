package shelf_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const writerCount = 8

// writers has the documents of several users who write at the same time. Each document has a counter and only one user.
type writers struct {
	mutex sync.Mutex
	// order has all writes in the order in which the shelf announced them.
	order []counter
	// attempts has the last value that was tried for each document. One of them can count although it was not announced.
	attempts map[string]int
	// confirmed is how many writes of the order must be there after a power failure.
	confirmed int
	// problem is the first error that must not happen.
	problem error
}

type counter struct {
	id    string
	value int
}

// announce is called by the shelf after each write.
func (w *writers) announce(id string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.order = append(w.order, counter{id, w.attempts[id]})
}

func (w *writers) attempt(id string, value int) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.attempts[id] = value
}

// announced returns the number of writes until now.
func (w *writers) announced() int {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return len(w.order)
}

// confirm notes that everything up to a write must be on the drive.
func (w *writers) confirm(count int) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.confirmed = max(w.confirmed, count)
}

// confirmOwn notes that the last write of a document must be on the drive, and with it all earlier ones.
func (w *writers) confirmOwn(id string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for index := len(w.order) - 1; index >= 0; index-- {
		if w.order[index].id == id {
			w.confirmed = max(w.confirmed, index+1)
			return
		}
	}
}

func (w *writers) fail(err error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if w.problem == nil {
		w.problem = err
	}
}

// use lets all writers work until the program is stopped or each has written enough. One more flushes meanwhile, and one lets the shelf
// split and clean its files.
func (w *writers) use(s *shelf.Shelf, state map[string]int, seed uint64, work *replacements) {
	var group sync.WaitGroup
	for user := range writerCount {
		group.Go(func() {
			random := rand.New(rand.NewPCG(seed, uint64(user)))
			values := map[string]int{}
			for range 40 {
				id := fmt.Sprintf("document %d of user %d", random.IntN(2), user)
				value := max(values[id], state[id]) + 1
				w.attempt(id, value)
				if _, err := s.Write(id, []byte(fmt.Sprint(value))); err != nil {
					if !isExpected(err) {
						w.fail(fmt.Errorf("Write returned %w", err))
					}
					return
				}
				values[id] = value
				w.confirmOwn(id)
				if document, err := s.Read(id); err == nil && string(document.Data) != fmt.Sprint(value) {
					w.fail(fmt.Errorf("%s is %s right after writing %d", id, document.Data, value))
				}
			}
		})
	}
	group.Go(func() {
		for range 40 {
			count := w.announced()
			if err := s.Flush(); err != nil {
				if !isExpected(err) {
					w.fail(fmt.Errorf("Flush returned %w", err))
				}
				return
			}
			w.confirm(count)
		}
	})
	group.Go(func() {
		journal := s.JournalNumber()
		for range 40 {
			work.countJournal(s, &journal)
			if err := work.maintain(s); err != nil {
				if !isExpected(err) {
					w.fail(fmt.Errorf("Maintain returned %w", err))
				}
				return
			}
			runtime.Gosched()
		}
	})
	group.Wait()
}

// explain returns how many writes of the order lead from one state to another. All of them and the unfinished one are one more.
func (w *writers) explain(before, after map[string]int, earliest int) (count int, err error) {
	state := maps.Clone(before)
	for index := 0; ; index++ {
		if index >= earliest && maps.Equal(state, after) {
			return index, nil
		}
		if index == len(w.order) {
			break
		}
		state[w.order[index].id] = w.order[index].value
	}
	for id, value := range w.attempts {
		unfinished := maps.Clone(state)
		if unfinished[id] = value; maps.Equal(unfinished, after) {
			return len(w.order) + 1, nil
		}
	}
	return 0, fmt.Errorf("no order of the writes leads to %v, which needs at least %d of %d writes", after, earliest, len(w.order))
}

// Eight goroutines share the flushes. After a crash, the state must be the one after a write, and no confirmed write may be missing.
func TestCrashesWithManyWriters(t *testing.T) {
	t.Parallel()
	var count crashes
	rounds := simulate(t, func(seed uint64) error {
		w, err := newWorld(seed, 3, &count.replacements)
		if err != nil {
			return err
		}
		state := map[string]int{}
		var users *writers
		w.settings.FlushWrites = true
		w.settings.Changed = func(id string) { users.announce(id) }
		w.settings.NeedsWork = nil
		isPowerFailure := false
		for phase := range 5 {
			users = &writers{attempts: map[string]int{}}
			s, err := w.open(&count, &isPowerFailure)
			if err != nil {
				return err
			}
			w.disk.StopAfter(w.random.IntN(500))
			users.use(s, state, seed+uint64(phase), w.work)
			if users.problem != nil {
				return users.problem
			}
			earliest := len(users.order)
			if isPowerFailure = w.random.IntN(3) > 0; isPowerFailure {
				count.powerFailures.Add(1)
				earliest = users.confirmed
			} else {
				count.kills.Add(1)
			}
			w.interrupt(isPowerFailure)
			if s, err = w.open(&count, &isPowerFailure); err != nil {
				return err
			}
			if isPowerFailure {
				earliest = users.confirmed
			}
			w.disk.StopAfter(-1)
			after, err := readCounters(s)
			if err != nil {
				return err
			}
			reached, err := users.explain(state, after, earliest)
			if err != nil {
				return fmt.Errorf("power failure %t: %w", isPowerFailure, err)
			}
			switch {
			case reached < len(users.order):
				count.unconfirmedLost.Add(1)
			case reached > len(users.order):
				count.unfinished.Add(1)
			}
			state = after
			w.disk.Restart()
			isPowerFailure = false
		}
		return nil
	})
	t.Logf("RESULT many writers: %d rounds, %v", rounds, &count)
	count.expectSome(t, rounds)
}

func readCounters(s *shelf.Shelf) (map[string]int, error) {
	found := map[string]int{}
	err := s.Scan(func() error { return nil }, func(document shelf.Document) error {
		var value int
		if _, err := fmt.Sscan(string(document.Data), &value); err != nil {
			return fmt.Errorf("document %s has %q: %w", document.ID, document.Data, err)
		}
		found[document.ID] = value
		return nil
	})
	return found, err
}
