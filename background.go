package opendivdb

import (
	"fmt"
	"sync"
	"time"
)

const (
	// flushDelay is how long a write can be on the way to the drive without FlushWrites.
	flushDelay = time.Second
	// maintenanceRetry is how long a collection is left alone after its maintenance failed, for example because the drive is full. The time
	// doubles with each failure in a row, up to longestRetry, because some collections refuse changes until the database is opened again.
	maintenanceRetry = time.Second
	longestRetry     = time.Minute
)

// worker does something for one collection after another, in the goroutine that calls run.
type worker struct {
	do func(collection string) error
	// delay is the time between a request and the work.
	delay time.Duration
	// retryAfter is the time until the next attempt after the first error in a row. If it is 0, there is none.
	retryAfter time.Duration
	// requested holds a value if there may be a request that run has not seen.
	requested chan struct{}

	mutex sync.Mutex
	// due is when to do the work for each collection that has some.
	due map[string]time.Time
	// pauses has the time after the last attempt for each collection whose last attempt failed.
	pauses map[string]time.Duration
}

func newWorker(do func(collection string) error, delay, retryAfter time.Duration) *worker {
	return &worker{
		do:         do,
		delay:      delay,
		retryAfter: retryAfter,
		requested:  make(chan struct{}, 1),
		due:        make(map[string]time.Time),
		pauses:     make(map[string]time.Duration),
	}
}

// request asks for the work. It does nothing if that is still to come for the collection, or if nobody calls run any more. It never waits
// for the work, so the caller can hold a lock that the work needs.
func (w *worker) request(collection string) { w.requestIn(collection, w.delay) }

// requestIn does the same as request with another delay. If the work is still to come for the collection, but later, it comes earlier now.
func (w *worker) requestIn(collection string, delay time.Duration) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	wanted := time.Now().Add(delay)
	if due, found := w.due[collection]; found && (!due.After(wanted) || w.pauses[collection] > 0) {
		return
	}
	w.due[collection] = wanted
	setFlag(w.requested)
}

// run works until stopped is closed. What is due then stays undone.
func (w *worker) run(stopped <-chan struct{}) {
	for {
		var wait <-chan time.Time
		if collection, due, found := w.next(); found {
			wait = time.After(time.Until(due))
			select {
			case <-stopped:
				return
			case <-w.requested: // Another collection can be due earlier.
				continue
			case <-wait:
			}
			w.work(collection)
			continue
		}
		select {
		case <-stopped:
			return
		case <-w.requested:
		}
	}
}

// next returns the collection whose work is due first.
func (w *worker) next() (collection string, due time.Time, found bool) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for candidate, itsDue := range w.due {
		if !found || itsDue.Before(due) {
			collection, due, found = candidate, itsDue, true
		}
	}
	return collection, due, found
}

func (w *worker) work(collection string) {
	// From here on, a request can be about something that this round does not see.
	w.mutex.Lock()
	delete(w.due, collection)
	w.mutex.Unlock()
	err := w.doSafely(collection)
	if w.retryAfter == 0 {
		return
	}
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if err == nil {
		delete(w.pauses, collection)
		return
	}
	w.pauses[collection] = min(max(w.retryAfter, 2*w.pauses[collection]), longestRetry)
	// This also takes the place of a request that came meanwhile, or an error that comes back at once would keep the drive busy.
	w.due[collection] = time.Now().Add(w.pauses[collection])
}

// doSafely returns a panic as an error, because it would end the whole program in a goroutine of this package. The collection refuses changes
// after it.
func (w *worker) doSafely(collection string) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("panic: %v", cause)
		}
	}()
	return w.do(collection)
}
