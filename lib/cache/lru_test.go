package cache

import (
	"sync"
	"testing"
)

func TestEvictionAndClear(t *testing.T) {
	c := New(2)
	evictions := 0
	c.OnEvicted = func(key Key, _ interface{}) {
		if _, ok := c.Get(key); ok {
			t.Errorf("evicted key still present: %v", key)
		}
		evictions++
	}
	c.Add("a", 1)
	c.Add("b", 2)
	c.Get("a")
	c.Add("c", 3)
	if _, ok := c.Get("b"); ok {
		t.Fatal("incorrect eviction order")
	}
	c.Clear()
	if c.Len() != 0 || evictions != 3 {
		t.Fatalf("len=%d evictions=%d", c.Len(), evictions)
	}
	c.Add("a", 5)
	if v, ok := c.Get("a"); !ok || v != 5 {
		t.Fatal("cache not reusable after clear")
	}
}

func TestConcurrentCache(t *testing.T) {
	c := New(16)
	var wg sync.WaitGroup
	for n := 0; n < 12; n++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				c.Add(j%32, i)
				c.Get((i + j) % 32)
				if j%3 == 0 {
					c.Remove((j + 8) % 32)
				}
				if j%65 == 0 {
					c.Clear()
				}
				if c.Len() > 16 {
					t.Error("overflow")
					return
				}
			}
		}(n)
	}
	wg.Wait()
}
