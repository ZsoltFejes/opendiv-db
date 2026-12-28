package replication

import (
	"container/list"
	"sync"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// changeLog numbers the names of changed documents in the order of the changes. It has each name once, with the number of its
// latest change, and forgets the oldest names when there are too many. It is safe for concurrent use.
type changeLog struct {
	limit int

	mutex sync.Mutex
	// names has a numberedName for each changed document, in the order of their numbers.
	names  *list.List
	places map[opendivdb.DocumentName]*list.Element
	// last is the number of the latest change, and forgotten that of the latest one whose name was forgotten.
	last, forgotten uint64
	// waiting is closed and replaced when something is added.
	waiting chan struct{}
}

type numberedName struct {
	number uint64
	name   opendivdb.DocumentName
}

func newChangeLog(limit int) *changeLog {
	return &changeLog{
		limit:   limit,
		names:   list.New(),
		places:  make(map[opendivdb.DocumentName]*list.Element),
		waiting: make(chan struct{}),
	}
}

func (l *changeLog) add(names []opendivdb.DocumentName) {
	if len(names) == 0 {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	for _, name := range names {
		l.last++
		if place, found := l.places[name]; found {
			l.names.Remove(place)
		}
		l.places[name] = l.names.PushBack(numberedName{number: l.last, name: name})
		if l.names.Len() > l.limit {
			oldest := l.names.Remove(l.names.Front()).(numberedName)
			delete(l.places, oldest.name)
			l.forgotten = oldest.number
		}
	}
	close(l.waiting)
	l.waiting = make(chan struct{})
}

// after returns the names that changed after a number, at most limit of them. more reports whether there are others. If names
// after this number were forgotten or the number does not exist yet, known is false.
func (l *changeLog) after(number uint64, limit int) (names []numberedName, more, known bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if number < l.forgotten || number > l.last {
		return nil, false, false
	}
	var first *list.Element
	for place := l.names.Back(); place != nil && place.Value.(numberedName).number > number; place = place.Prev() {
		first = place
	}
	for place := first; place != nil; place = place.Next() {
		if len(names) == limit {
			return names, true, true
		}
		names = append(names, place.Value.(numberedName))
	}
	return names, false, true
}

// latest returns the number of the latest change.
func (l *changeLog) latest() uint64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.last
}

// changed returns a channel that is closed when the next names are added. Whoever waits for changes must call it before
// after, so that no change is missed in between.
func (l *changeLog) changed() <-chan struct{} {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.waiting
}
