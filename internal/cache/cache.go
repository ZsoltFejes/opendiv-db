// Package cache keeps recently used values in memory.
package cache

import (
	"container/list"
	"sync"
	"time"
)

// Cache holds a limited number of values and drops the ones that were not used for longest. It is safe for concurrent use.
type Cache[Value any] struct {
	limit   int
	timeout time.Duration

	mutex   sync.Mutex
	entries map[string]*list.Element
	// byUse is ordered from most to least recently used. Every use restarts the same timeout, so this is also the order
	// in which entries expire, last one first.
	byUse *list.List
}

type entry[Value any] struct {
	key     string
	value   Value
	expires time.Time
}

// New returns a Cache for at most limit values, each dropped when it was not used for timeout.
func New[Value any](limit int, timeout time.Duration) *Cache[Value] {
	return &Cache[Value]{limit: limit, timeout: timeout, entries: make(map[string]*list.Element), byUse: list.New()}
}

// Get returns the value stored for key and restarts its timeout.
func (c *Cache[Value]) Get(key string) (Value, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.dropExpired()
	element, found := c.entries[key]
	if !found {
		var none Value
		return none, false
	}
	used := element.Value.(*entry[Value])
	used.expires = time.Now().Add(c.timeout)
	c.byUse.MoveToFront(element)
	return used.value, true
}

// Put stores value for key and replaces what was there before.
func (c *Cache[Value]) Put(key string, value Value) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.dropExpired()
	if element, found := c.entries[key]; found {
		c.drop(element)
	}
	c.entries[key] = c.byUse.PushFront(&entry[Value]{key: key, value: value, expires: time.Now().Add(c.timeout)})
	for c.byUse.Len() > c.limit {
		c.drop(c.byUse.Back())
	}
}

// Remove drops the value stored for key.
func (c *Cache[Value]) Remove(key string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if element, found := c.entries[key]; found {
		c.drop(element)
	}
}

// Len returns the number of stored values.
func (c *Cache[Value]) Len() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.byUse.Len()
}

// dropExpired is called with the mutex held.
func (c *Cache[Value]) dropExpired() {
	now := time.Now()
	for element := c.byUse.Back(); element != nil && !element.Value.(*entry[Value]).expires.After(now); element = c.byUse.Back() {
		c.drop(element)
	}
}

// drop is called with the mutex held.
func (c *Cache[Value]) drop(element *list.Element) {
	delete(c.entries, element.Value.(*entry[Value]).key)
	c.byUse.Remove(element)
}
