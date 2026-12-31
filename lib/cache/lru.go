package cache

import (
	"container/list"
	"sync"
)

// Cache is an LRU cache. It is safe for concurrent access.
type Cache struct {
	// MaxEntries is the maximum number of cache entries before
	// an item is evicted. Zero means no limit.
	MaxEntries int

	//Execute this callback function when an element is culled
	OnEvicted func(key Key, value interface{})

	mu    sync.Mutex
	ll    *list.List
	cache map[Key]*list.Element
}

// A Key may be any value that is comparable. See http://golang.org/ref/spec#Comparison_operators
type Key interface{}

type entry struct {
	key   Key
	value interface{}
}

// New creates a new Cache.
// If maxEntries is 0, the cache has no length limit.
// that eviction is done by the caller.
func New(maxEntries int) *Cache {
	return &Cache{
		MaxEntries: maxEntries,
		ll:         list.New(),
		cache:      make(map[Key]*list.Element),
	}
}

// Both the map and its list must be changed under the same lock. Invoke
// callbacks afterwards so an eviction can safely call back into the cache.
func (c *Cache) Add(key Key, value interface{}) {
	c.mu.Lock()
	if ele, ok := c.cache[key]; ok {
		c.ll.MoveToFront(ele)
		ele.Value.(*entry).value = value
		c.mu.Unlock()
		return
	}
	c.cache[key] = c.ll.PushFront(&entry{key, value})
	var evicted *entry
	if c.MaxEntries > 0 && c.ll.Len() > c.MaxEntries {
		evicted = c.remove(c.ll.Back())
	}
	c.mu.Unlock()
	c.notify(evicted)
}

func (c *Cache) Get(key Key) (interface{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele := c.cache[key]; ele != nil {
		c.ll.MoveToFront(ele)
		return ele.Value.(*entry).value, true
	}
	return nil, false
}

func (c *Cache) Remove(key Key) {
	c.mu.Lock()
	old := c.remove(c.cache[key])
	c.mu.Unlock()
	c.notify(old)
}

func (c *Cache) RemoveOldest() {
	c.mu.Lock()
	old := c.remove(c.ll.Back())
	c.mu.Unlock()
	c.notify(old)
}

func (c *Cache) remove(e *list.Element) *entry {
	if e == nil {
		return nil
	}
	kv := c.ll.Remove(e).(*entry)
	delete(c.cache, kv.key)
	return kv
}

func (c *Cache) notify(e *entry) {
	if e != nil && c.OnEvicted != nil {
		c.OnEvicted(e.key, e.value)
	}
}

func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

func (c *Cache) Clear() {
	c.mu.Lock()
	old := c.ll
	c.ll, c.cache = list.New(), make(map[Key]*list.Element)
	c.mu.Unlock()
	if c.OnEvicted != nil {
		for ele := old.Back(); ele != nil; ele = ele.Prev() {
			c.notify(ele.Value.(*entry))
		}
	}
}
