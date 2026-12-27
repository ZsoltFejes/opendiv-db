package opendivdb

import (
	"strings"
	"sync"
)

// changeNotices tells listeners that a document of a collection was written or deleted.
type changeNotices struct {
	mutex sync.Mutex
	// listeners are grouped by collection key, so that a write only looks at the listeners of its own collection.
	listeners map[string]map[chan struct{}]struct{}
}

func newChangeNotices() *changeNotices {
	return &changeNotices{listeners: make(map[string]map[chan struct{}]struct{})}
}

// listen returns a channel that holds a value if the collection changed since the last receive, and a function that ends
// the notices.
func (c *changeNotices) listen(collection string) (changed chan struct{}, stop func()) {
	key := collectionKey(collection)
	changed = make(chan struct{}, 1)
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.listeners[key] == nil {
		c.listeners[key] = make(map[chan struct{}]struct{})
	}
	c.listeners[key][changed] = struct{}{}
	return changed, func() { c.remove(key, changed) }
}

func (c *changeNotices) remove(key string, changed chan struct{}) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	delete(c.listeners[key], changed)
	if len(c.listeners[key]) == 0 {
		delete(c.listeners, key)
	}
}

func (c *changeNotices) announce(collection string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for changed := range c.listeners[collectionKey(collection)] {
		select {
		case changed <- struct{}{}:
		default: // The listener has not looked at an earlier change yet and will see this one with it.
		}
	}
}

// collectionKey returns the same key for names that differ only in case, because some disks store them in the same
// folder.
func collectionKey(collection string) string {
	return strings.ToLower(collection)
}
