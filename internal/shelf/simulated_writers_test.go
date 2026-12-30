package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// writerCount is the number of users of each collection.
const writerCount = 5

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
	// isClosed says that one of the users closed the collection.
	isClosed bool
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

// retract notes that the last try for a document failed and was taken back, so it can never count.
func (w *writers) retract(id string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	delete(w.attempts, id)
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

// isEnd reports whether an error means that nothing can be changed any more. The error must come from what the simulation does.
func (w *writers) isEnd(name string, err error) bool {
	if errors.Is(err, shelf.ErrClosed) && w.isClosing() {
		return true
	}
	if !isExpected(err) {
		w.fail(fmt.Errorf("%s returned %w", name, err))
		return true
	}
	return errors.Is(err, shelf.ErrUnavailable) || errors.Is(err, simulated.ErrStopped)
}

func (w *writers) isClosing() bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.isClosed
}

// close closes the collection while the others use it. Everything that was announced before must be on the drive then.
func (w *writers) close(s *shelf.Shelf) error {
	w.mutex.Lock()
	w.isClosed = true
	w.mutex.Unlock()
	err := s.Close()
	if err == nil {
		w.confirm(w.announced())
	}
	return err
}

// use lets all writers work until the program is stopped or each has written enough. One more flushes meanwhile, and one lets the shelf
// split and clean its files, and closes it after some rounds if rounds is not negative.
func (w *writers) use(s *shelf.Shelf, state map[string]int, seed uint64, work *crashes, rounds int) {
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
					if errors.Is(err, shelf.ErrClosed) {
						w.retract(id)
					}
					if w.isEnd("Write", err) {
						return
					}
					w.retract(id)
					continue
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
				w.isEnd("Flush", err)
				return
			}
			w.confirm(count)
		}
	})
	group.Go(func() {
		journal := s.JournalNumber()
		for round := range 40 {
			if round == rounds {
				if err := w.close(s); err == nil {
					work.closes.Add(1)
				} else {
					w.isEnd("Close", err)
				}
				return
			}
			work.countJournal(s, &journal)
			if err := work.maintain(s); err != nil && w.isEnd("Maintain", err) {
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

// crowd is a collection that many users change at the same time.
type crowd struct {
	folder string
	state  map[string]int
	users  *writers
	shelf  *shelf.Shelf
}

// start opens the collection as a part of a program, which can have others with the same budget.
func (c *crowd) start(w *world, budget *shelf.Budget) (err error) {
	settings := w.settings
	settings.Budget, settings.FlushWrites, settings.NeedsWork = budget, true, nil
	settings.Changed = func(id string) { c.users.announce(id) }
	c.shelf, err = shelf.Open(w.disk, c.folder, settings)
	return err
}

// check compares the collection after a crash with what its users did.
func (c *crowd) check(count *crashes, isPowerFailure bool) error {
	earliest := len(c.users.order)
	if isPowerFailure {
		earliest = c.users.confirmed
	}
	after, err := readCounters(c.shelf)
	if err != nil {
		return err
	}
	reached, err := c.users.explain(c.state, after, earliest)
	if err != nil {
		return fmt.Errorf("%s, power failure %t: %w", c.folder, isPowerFailure, err)
	}
	switch {
	case reached < len(c.users.order):
		count.unconfirmedLost.Add(1)
	case reached > len(c.users.order):
		count.unfinished.Add(1)
	}
	c.state = after
	return nil
}

// takeTurns returns a function that gives other goroutines time to do something in the middle of an operation of the disk. If a share of the
// operations fails, there are also short times in which most of those of the others do.
func takeTurns(d *simulated.Disk, failures float64) func() {
	wait := func() { time.Sleep(time.Duration(rand.IntN(50)) * time.Microsecond) }
	return func() {
		switch choice := rand.IntN(400); {
		case choice < 3 && failures > 0:
			d.SetFailures(0.5)
			wait()
			d.SetFailures(failures)
		case choice < 50:
			wait()
		case choice < 150:
			runtime.Gosched()
		}
	}
}

// In two collections with the same budget, several goroutines share the flushes, and the drive fails sometimes. After a crash, the state of
// each must be the one after a write, and no confirmed write may be missing.
func TestCrashesWithManyWriters(t *testing.T) {
	t.Parallel()
	var count crashes
	rounds := simulate(t, func(seed uint64) error {
		w, err := newWorld(seed, 3, &count.replacements)
		if err != nil {
			return err
		}
		crowds := []*crowd{{folder: folder, state: map[string]int{}}, {folder: "db/Other", state: map[string]int{}}}
		start := func() error {
			budget := shelf.NewBudget(w.memoryLimit, w.openFiles)
			for _, one := range crowds {
				if err := one.start(w, budget); err != nil {
					return err
				}
			}
			return nil
		}
		isPowerFailure := false
		for phase := range uint64(5) {
			for _, one := range crowds {
				one.users = &writers{attempts: map[string]int{}}
			}
			failures := []float64{0, 0, 0.002, 0.02}[w.random.IntN(4)]
			w.disk.SetFailures(failures)
			if err := w.openAll(&count, &isPowerFailure, start); err != nil {
				return err
			}
			w.disk.StopAfter(w.random.IntN(800))
			w.disk.SetReadFailures([]float64{0, 0, 0.02}[w.random.IntN(3)])
			w.disk.SetMeanwhile(takeTurns(w.disk, failures))
			rounds := []int{-1, -1}
			for index := range crowds { // While others use the disk, nobody else may use its random numbers.
				if w.random.IntN(4) == 0 {
					rounds[index] = w.random.IntN(40)
				}
			}
			var group sync.WaitGroup
			for index, one := range crowds {
				group.Go(func() { one.users.use(one.shelf, one.state, seed+phase+uint64(index)<<32, &count, rounds[index]) })
			}
			group.Wait()
			w.disk.SetMeanwhile(nil)
			w.disk.SetReadFailures(0)
			for _, one := range crowds {
				if err := one.users.problem; err != nil {
					return fmt.Errorf("%s: %w", one.folder, err)
				}
			}
			if isPowerFailure = w.random.IntN(3) > 0; isPowerFailure {
				count.powerFailures.Add(1)
			} else {
				count.kills.Add(1)
			}
			w.interrupt(isPowerFailure)
			if err := w.openAll(&count, &isPowerFailure, start); err != nil {
				return err
			}
			w.disk.StopAfter(-1)
			for _, one := range crowds {
				if err := one.check(&count, isPowerFailure); err != nil {
					return err
				}
			}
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
