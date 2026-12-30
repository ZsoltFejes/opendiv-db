package replication

import (
	"container/list"
	"slices"
	"sync"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// changeLog numbers changes in their order. It has each document once, with the number of its latest change, and forgets the oldest changes
// when there are too many, and all when a collection arrives. While somebody waits until a backup has reached a number, documents can be in
// it more than once, see hold. It is safe for concurrent use.
type changeLog struct {
	limit int

	mutex sync.Mutex
	// changes has the values of type numberedChange in the order of their numbers, and places the latest one of each document.
	changes *list.List
	places  map[opendivdb.DocumentName]*list.Element
	// last is the number of the latest change, and forgotten that of the latest one that was forgotten.
	last, forgotten uint64
	// holders is how many calls of hold were not released, and held the highest number that they returned.
	holders int
	held    uint64
	// waiting is closed and replaced when something is added.
	waiting chan struct{}
}

type numberedChange struct {
	number uint64
	opendivdb.DocumentName
}

func newChangeLog(limit int) *changeLog {
	return &changeLog{
		limit:   limit,
		changes: list.New(),
		places:  make(map[opendivdb.DocumentName]*list.Element),
		waiting: make(chan struct{}),
	}
}

func (l *changeLog) add(changed []opendivdb.DocumentName) {
	if len(changed) == 0 {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	for _, name := range changed {
		l.last++
		if place, found := l.places[name]; found && place.Value.(numberedChange).number > l.held {
			l.changes.Remove(place)
		}
		l.places[name] = l.changes.PushBack(numberedChange{number: l.last, DocumentName: name})
		if l.changes.Len() > l.limit {
			place := l.changes.Front()
			oldest := l.changes.Remove(place).(numberedChange)
			if l.places[oldest.DocumentName] == place {
				delete(l.places, oldest.DocumentName)
			}
			l.forgotten = oldest.number
		}
	}
	if slices.ContainsFunc(changed, func(name opendivdb.DocumentName) bool { return name.ID == "" }) {
		l.forgetAll()
	}
	close(l.waiting)
	l.waiting = make(chan struct{})
}

// forgetAll makes all numbers so far unknown. It is called with the mutex held after a collection arrived, because the changes do not say
// what is in it, so every backup has to compare again.
func (l *changeLog) forgetAll() {
	l.changes.Init()
	clear(l.places)
	l.forgotten = l.last
}

// hold returns the number of the latest change, and until release is called, no change up to it moves to a later number. So a
// backup that has reached the number has stored all those documents. Otherwise, one that changes again could move away from a
// backup that is still on its way, which would then reach the number without any version of it.
//
// A document that changes again is in the log twice meanwhile, and both count towards the limit. So with more changes than half
// the limit on their way, holding can make the log forget changes that a slow backup has not seen. It then has to compare.
func (l *changeLog) hold() (number uint64, release func()) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.holders++
	l.held = l.last
	return l.last, l.release
}

func (l *changeLog) release() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.holders--; l.holders > 0 {
		return
	}
	var next *list.Element
	for place := l.changes.Front(); place != nil && place.Value.(numberedChange).number <= l.held; place = next {
		next = place.Next()
		if l.places[place.Value.(numberedChange).DocumentName] != place {
			l.changes.Remove(place)
		}
	}
	l.held = 0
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
