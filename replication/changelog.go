package replication

import (
	"container/list"
	"sync"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// changeLog numbers changes in their order. It has each document once, with the number of its latest change, and forgets the
// oldest changes when there are too many. It is safe for concurrent use.
type changeLog struct {
	limit int

	mutex sync.Mutex
	// changes has a numberedChange for each changed document, in the order of their numbers.
	changes *list.List
	places  map[opendivdb.DocumentName]*list.Element
	// last is the number of the latest change, and forgotten that of the latest one that was forgotten.
	last, forgotten uint64
	// waiting is closed and replaced when something is added.
	waiting chan struct{}
}

type numberedChange struct {
	number uint64
	opendivdb.Change
}

func newChangeLog(limit int) *changeLog {
	return &changeLog{
		limit:   limit,
		changes: list.New(),
		places:  make(map[opendivdb.DocumentName]*list.Element),
		waiting: make(chan struct{}),
	}
}

func (l *changeLog) add(changes []opendivdb.Change) {
	if len(changes) == 0 {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	for _, change := range changes {
		l.last++
		if place, found := l.places[change.DocumentName]; found {
			l.changes.Remove(place)
		}
		l.places[change.DocumentName] = l.changes.PushBack(numberedChange{number: l.last, Change: change})
		if l.changes.Len() > l.limit {
			oldest := l.changes.Remove(l.changes.Front()).(numberedChange)
			delete(l.places, oldest.DocumentName)
			l.forgotten = oldest.number
		}
	}
	close(l.waiting)
	l.waiting = make(chan struct{})
}

// after returns the changes after a number, at most limit of them. more reports whether there are others. If changes after this
// number were forgotten or the number does not exist yet, known is false.
func (l *changeLog) after(number uint64, limit int) (changes []numberedChange, more, known bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if number < l.forgotten || number > l.last {
		return nil, false, false
	}
	var first *list.Element
	for place := l.changes.Back(); place != nil && place.Value.(numberedChange).number > number; place = place.Prev() {
		first = place
	}
	for place := first; place != nil; place = place.Next() {
		if len(changes) == limit {
			return changes, true, true
		}
		changes = append(changes, place.Value.(numberedChange))
	}
	return changes, false, true
}

// latest returns the number of the latest change.
func (l *changeLog) latest() uint64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.last
}

// changed returns a channel that is closed when the next changes are added. Whoever waits for changes must call it before
// after, so that no change is missed in between.
func (l *changeLog) changed() <-chan struct{} {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.waiting
}
