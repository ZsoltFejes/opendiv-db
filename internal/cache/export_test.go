package cache

// Len returns the number of stored values, including expired ones that were not dropped yet.
func (c *Cache[Value]) Len() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.byUse.Len()
}
