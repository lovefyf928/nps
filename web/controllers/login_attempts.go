package controllers

import (
	"container/list"
	"sync"
	"time"
)

const (
	maxLoginFailures = 10
	loginCooldown    = time.Minute
)

var ipRecord = newLoginAttempts(16384)

// Reserve a slot before checking credentials. Do not hold the lock during
// authentication or session I/O. Only idle records are eligible for eviction.
type loginAttempts struct {
	mu      sync.Mutex
	entries map[string]*loginRecord
	idle    list.List // oldest failed attempt first
	max     int
}

type loginRecord struct {
	ip          string
	failures    int
	pending     int
	lastFailure time.Time
	queued      *list.Element
}

func newLoginAttempts(max int) *loginAttempts {
	return &loginAttempts{entries: make(map[string]*loginRecord), max: max}
}

func (a *loginAttempts) remove(r *loginRecord) {
	if r.queued != nil {
		a.idle.Remove(r.queued)
		r.queued = nil
	}
	delete(a.entries, r.ip)
}

func (a *loginAttempts) begin(ip string, now time.Time) *loginRecord {
	a.mu.Lock()
	defer a.mu.Unlock()
	for e := a.idle.Front(); e != nil; e = a.idle.Front() {
		old := e.Value.(*loginRecord)
		if now.Sub(old.lastFailure) < loginCooldown {
			break
		}
		a.remove(old)
	}
	r := a.entries[ip]
	if r == nil {
		if len(a.entries) >= a.max {
			old := a.idle.Front()
			if old == nil {
				return nil
			}
			a.remove(old.Value.(*loginRecord))
		}
		r = &loginRecord{ip: ip}
		a.entries[ip] = r
	}
	if now.Sub(r.lastFailure) >= loginCooldown {
		r.failures = 0
	}
	if r.failures+r.pending >= maxLoginFailures {
		return nil
	}
	if r.queued != nil {
		a.idle.Remove(r.queued)
		r.queued = nil
	}
	r.pending++
	return r
}

func (a *loginAttempts) finish(r *loginRecord, success bool, now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// A successful login may already have cleared this batch.
	if a.entries[r.ip] != r {
		return
	}
	if success {
		a.remove(r)
		return
	}
	r.pending--
	r.failures++
	if now.After(r.lastFailure) {
		r.lastFailure = now
	}
	if r.pending == 0 {
		r.queued = a.idle.PushBack(r)
	}
}
