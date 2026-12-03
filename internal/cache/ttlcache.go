// Package cache provides a bounded in-memory TTL cache.
package cache

import (
	"container/heap"
	"container/list"
	"sync"
	"time"
)

type Stats struct {
	Hits    uint64 `json:"hits"`
	Misses  uint64 `json:"misses"`
	Entries int    `json:"entries"`
}

type TTLCache[K comparable, V any] struct {
	mu           sync.Mutex
	max          int
	items        map[K]*entry[K, V]
	recency      list.List
	expiry       expirations[K, V]
	hits, misses uint64
	now          func() time.Time
}

type entry[K comparable, V any] struct {
	key     K
	value   V
	expires time.Time
	index   int
	element *list.Element
}

// New creates a cache that evicts the least recently used live key at capacity.
// A nonpositive capacity disables storage.
func New[K comparable, V any](maxEntries int) *TTLCache[K, V] {
	return &TTLCache[K, V]{max: maxEntries, items: make(map[K]*entry[K, V]), now: time.Now}
}

func (c *TTLCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictExpired(c.now())
	if item := c.items[key]; item != nil {
		c.hits++
		c.recency.MoveToFront(item.element)
		return item.value, true
	}
	c.misses++
	var zero V
	return zero, false
}

func (c *TTLCache[K, V]) Set(key K, value V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.max <= 0 {
		return
	}
	now := c.now()
	c.evictExpired(now)
	if item := c.items[key]; item != nil {
		if ttl <= 0 {
			c.remove(item)
			return
		}
		item.value, item.expires = value, now.Add(ttl)
		c.recency.MoveToFront(item.element)
		heap.Fix(&c.expiry, item.index)
		return
	}
	if ttl <= 0 {
		return
	}
	if len(c.items) >= c.max {
		c.remove(c.recency.Back().Value.(*entry[K, V]))
	}
	item := &entry[K, V]{key: key, value: value, expires: now.Add(ttl)}
	item.element = c.recency.PushFront(item)
	c.items[key] = item
	heap.Push(&c.expiry, item)
}

func (c *TTLCache[K, V]) Delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := c.items[key]; item != nil {
		c.remove(item)
	}
}

func (c *TTLCache[K, V]) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictExpired(c.now())
	return Stats{Hits: c.hits, Misses: c.misses, Entries: len(c.items)}
}

func (c *TTLCache[K, V]) evictExpired(now time.Time) {
	for len(c.expiry) > 0 && !now.Before(c.expiry[0].expires) {
		c.remove(c.expiry[0])
	}
}

func (c *TTLCache[K, V]) remove(item *entry[K, V]) {
	heap.Remove(&c.expiry, item.index)
	c.recency.Remove(item.element)
	delete(c.items, item.key)
}

type expirations[K comparable, V any] []*entry[K, V]

func (q expirations[K, V]) Len() int           { return len(q) }
func (q expirations[K, V]) Less(i, j int) bool { return q[i].expires.Before(q[j].expires) }
func (q expirations[K, V]) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index, q[j].index = i, j
}
func (q *expirations[K, V]) Push(value any) {
	item := value.(*entry[K, V])
	item.index = len(*q)
	*q = append(*q, item)
}
func (q *expirations[K, V]) Pop() any {
	i := len(*q) - 1
	item := (*q)[i]
	(*q)[i] = nil
	*q = (*q)[:i]
	return item
}
