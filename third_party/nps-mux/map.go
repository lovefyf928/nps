package nps_mux

import "sync"

type connMap struct {
	mu      sync.RWMutex
	streams map[int32]*conn
}

func NewConnMap() *connMap {
	return &connMap{streams: make(map[int32]*conn)}
}

func (m *connMap) Get(id int32) (*conn, bool) {
	m.mu.RLock()
	c, ok := m.streams[id]
	m.mu.RUnlock()
	return c, ok
}

// Never publish a stream after the map is closed.
func (m *connMap) Set(id int32, c *conn) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.streams == nil || m.streams[id] != nil {
		return false
	}
	m.streams[id] = c
	return true
}

func (m *connMap) Close() {
	m.mu.Lock()
	active := m.streams
	m.streams = nil
	m.mu.Unlock()
	for _, c := range active {
		c.Close()
	}
}

func (m *connMap) Delete(id int32) {
	m.mu.Lock()
	delete(m.streams, id)
	m.mu.Unlock()
}
