package opendivdb

import (
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/names"
)

// changeNotices tells listeners that a document of a collection was written or deleted.
type changeNotices struct {
	mutex sync.Mutex
	// listeners are grouped by collection key, so that a write only looks at the listeners of its own collection.
	listeners map[string]map[chan struct{}]struct{}
	// watchers get every change.
	watchers map[*Changes]struct{}
}

func newChangeNotices() *changeNotices {
	return &changeNotices{listeners: make(map[string]map[chan struct{}]struct{}), watchers: make(map[*Changes]struct{})}
}

// listen returns a channel that holds a value if the collection changed since the last receive, and a function that ends
// the notices.
func (c *changeNotices) listen(collection string) (changed chan struct{}, stop func()) {
	key := names.Key(collection)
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

func (c *changeNotices) watch(watcher *Changes) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.watchers[watcher] = struct{}{}
}

func (c *changeNotices) unwatch(watcher *Changes) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	delete(c.watchers, watcher)
}

func (c *changeNotices) announce(change Change) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for changed := range c.listeners[names.Key(change.Collection)] {
		setFlag(changed)
	}
	for watcher := range c.watchers {
		watcher.add(change)
	}
}

// setFlag never waits. If the flag is already set, its reader has not looked at an earlier change yet and will see this one
// with it.
func setFlag(changed chan struct{}) {
	select {
	case changed <- struct{}{}:
	default:
	}
}
