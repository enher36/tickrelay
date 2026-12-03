package cache

import (
	"sync"
	"testing"
	"time"
)

func TestTTLCacheExpiryAndLRU(t *testing.T) {
	now := time.Unix(1, 0)
	c := New[string, int](2)
	c.now = func() time.Time { return now }
	c.Set("a", 1, 10*time.Second)
	c.Set("b", 2, time.Second)
	if got, ok := c.Get("a"); got != 1 || !ok {
		t.Fatalf("a = %d, %v", got, ok)
	}
	c.Set("c", 3, time.Second)
	if _, ok := c.Get("b"); ok {
		t.Fatal("least recently used item survived")
	}
	c.Set("a", 4, 10*time.Second)
	now = now.Add(time.Second)
	c.Set("d", 5, 10*time.Second)
	if _, ok := c.Get("c"); ok {
		t.Fatal("expired item survived")
	}
	if got, ok := c.Get("a"); got != 4 || !ok {
		t.Fatalf("updated item = %d, %v", got, ok)
	}
	c.Set("a", 4, 0)
	c.Delete("unknown")
	if got := c.Stats(); got != (Stats{Hits: 2, Misses: 2, Entries: 1}) {
		t.Fatalf("stats = %+v", got)
	}
	now = now.Add(10 * time.Second)
	if c.Stats().Entries != 0 {
		t.Fatal("Stats counted expired items")
	}
}

func TestTTLCacheConcurrent(t *testing.T) {
	c := New[int, int](5)
	var wg sync.WaitGroup
	for worker := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				c.Set(worker, worker, time.Minute)
				if got, ok := c.Get(worker); ok && got != worker {
					t.Errorf("worker %d got %d", worker, got)
				}
				c.Delete(worker)
			}
		}()
	}
	wg.Wait()
	stats := c.Stats()
	if stats.Entries != 0 || stats.Hits+stats.Misses != 1000 {
		t.Fatalf("final stats = %+v", stats)
	}
}
