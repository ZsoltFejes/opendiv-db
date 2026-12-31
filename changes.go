package opendivdb

import "sync"

// changeNotices tells listeners that a document of a collection was written or deleted, or that the collection itself is in another state.
type changeNotices struct {
	mutex sync.Mutex
	// listeners are grouped by collection, so that a write only looks at the listeners of its own collection.
	listeners map[string]map[chan struct{}]struct{}
}

func newChangeNotices() *changeNotices {
	return &changeNotices{listeners: make(map[string]map[chan struct{}]struct{})}
}

// listen returns a channel that holds a value if the collection changed since the last receive, and a function that ends
// the notices.
func (c *changeNotices) listen(collection string) (changed chan struct{}, stop func()) {
	changed = make(chan struct{}, 1)
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.listeners[collection] == nil {
		c.listeners[collection] = make(map[chan struct{}]struct{})
	}
	c.listeners[collection][changed] = struct{}{}
	return changed, func() { c.remove(collection, changed) }
}

func (c *changeNotices) remove(collection string, changed chan struct{}) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	delete(c.listeners[collection], changed)
	if len(c.listeners[collection]) == 0 {
		delete(c.listeners, collection)
	}
}

// announce is called for each change of a document before the call that made it returns, and when everybody finds the collection in another
// state, for example because it was deleted. The storage calls it with a lock held, so it never waits and never uses the storage.
func (c *changeNotices) announce(collection string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for changed := range c.listeners[collection] {
		setFlag(changed)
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
