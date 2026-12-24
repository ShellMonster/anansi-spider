package ringcache

import (
	"fmt"
	"sync"
	"testing"
)

func TestCacheCapacityAndFIFO(t *testing.T) {
	c := New[int](3)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)
	if got := c.Len(); got != 3 {
		t.Fatalf("Len() = %d, want 3", got)
	}
	// Duplicate Put preserves existing value without evicting.
	if got := c.Put("b", 99); got != 2 {
		t.Fatalf("duplicate Put = %d, want 2", got)
	}
	c.Put("d", 4)
	if _, ok := c.Get("a"); ok {
		t.Fatal("expected oldest key 'a' to be evicted")
	}
	for k, want := range map[string]int{"b": 2, "c": 3, "d": 4} {
		if got, ok := c.Get(k); !ok || got != want {
			t.Fatalf("Get(%q) = (%d, %v), want (%d, true)", k, got, ok, want)
		}
	}
	c.Reset()
	if got := c.Len(); got != 0 {
		t.Fatalf("Len() after Reset = %d, want 0", got)
	}
}

func TestCacheConcurrentRace(t *testing.T) {
	c := New[int](64)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				k := fmt.Sprintf("k-%d-%d", id%4, i%100)
				c.Put(k, i)
				_, _ = c.Get(k)
			}
		}(g)
	}
	wg.Wait()
	if c.Len() > 64 {
		t.Fatalf("Len() = %d, exceeds cap 64", c.Len())
	}
}
