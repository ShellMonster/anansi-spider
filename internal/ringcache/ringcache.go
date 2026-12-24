package ringcache

import "sync"

const defaultCapacity = 512

// Cache is a thread-safe bounded string-keyed cache with O(1) FIFO ring
// eviction. It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	mu      sync.RWMutex
	cap     int
	entries map[string]V
	ring    []string
	head    int
	count   int
}

// New creates a bounded ring Cache holding at most capacity entries.
// When capacity <= 0, defaultCapacity (512) is used.
func New[V any](capacity int) *Cache[V] {
	if capacity <= 0 {
		capacity = defaultCapacity
	}
	return &Cache[V]{
		cap: capacity,
	}
}

// Get returns the cached value for key if present.
func (c *Cache[V]) Get(key string) (V, bool) {
	c.mu.RLock()
	v, ok := c.entries[key]
	c.mu.RUnlock()
	return v, ok
}

// Put inserts (key, val) if key is not already present, evicting the oldest
// inserted entry when the cache is at capacity. Returns the stored value
// (preserving the existing value on concurrent duplicate insert).
func (c *Cache[V]) Put(key string, val V) V {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.entries[key]; ok {
		return existing
	}
	limit := c.cap
	if limit <= 0 {
		limit = defaultCapacity
		c.cap = limit
	}
	if c.entries == nil {
		c.entries = make(map[string]V, limit)
	}
	if len(c.ring) != limit {
		c.ring = make([]string, limit)
	}
	if c.count == limit {
		evicted := c.ring[c.head]
		delete(c.entries, evicted)
		c.ring[c.head] = key
		c.head = (c.head + 1) % limit
	} else {
		idx := (c.head + c.count) % limit
		c.ring[idx] = key
		c.count++
	}
	c.entries[key] = val
	return val
}

// Len returns the number of entries currently stored in the cache.
func (c *Cache[V]) Len() int {
	c.mu.RLock()
	n := len(c.entries)
	c.mu.RUnlock()
	return n
}

// Reset clears all entries from the cache while keeping its configured capacity.
func (c *Cache[V]) Reset() {
	c.mu.Lock()
	c.entries = nil
	c.ring = nil
	c.head = 0
	c.count = 0
	c.mu.Unlock()
}
