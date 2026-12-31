package rate

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"
)

// Rate shares a byte budget between both directions of all client streams.
// Keep the 64-bit atomics first for alignment on 32-bit targets.
type Rate struct {
	NowRate int64
	bytes   int64
	limit   int64

	mu      sync.Mutex
	last    time.Time
	tokens  float64
	changed chan struct{}

	meter     *time.Timer
	measuring bool
}

func NewRate(bytesPerSecond int64) *Rate {
	s := new(Rate)
	s.SetLimit(bytesPerSecond)
	return s
}

// Only clients with traffic need a speed timer, including unlimited clients.
func (s *Rate) Start() {
	s.mu.Lock()
	s.measuring = true
	s.mu.Unlock()
}

func (s *Rate) Stop() {
	s.mu.Lock()
	s.measuring = false
	if s.meter != nil {
		s.meter.Stop()
		s.meter = nil
	}
	atomic.StoreInt64(&s.bytes, 0)
	atomic.StoreInt64(&s.NowRate, 0)
	s.mu.Unlock()
}

func (s *Rate) record(size int64) {
	if size <= 0 || atomic.AddInt64(&s.bytes, size) != size {
		return
	}
	s.mu.Lock()
	if s.measuring && s.meter == nil {
		s.meter = time.AfterFunc(time.Second, s.sample)
	}
	s.mu.Unlock()
}

func (s *Rate) sample() {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := atomic.SwapInt64(&s.bytes, 0)
	atomic.StoreInt64(&s.NowRate, n)
	if s.meter != nil && n > 0 {
		s.meter.Reset(time.Second)
	} else {
		s.meter = nil
	}
}

func (s *Rate) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct{ NowRate int64 }{atomic.LoadInt64(&s.NowRate)})
}

// SetLimit also updates existing streams. Wake pending reservations so they
// use the new budget, without leaving waiters attached to a stopped ticker.
func (s *Rate) SetLimit(bytesPerSecond int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.changed != nil {
		if atomic.LoadInt64(&s.limit) == bytesPerSecond {
			return
		}
		close(s.changed)
	}
	s.changed = make(chan struct{})
	s.tokens = 0
	s.last = time.Now()
	atomic.StoreInt64(&s.limit, bytesPerSecond)
}

func (s *Rate) refill(now time.Time, limit float64) {
	s.tokens += now.Sub(s.last).Seconds() * limit
	s.last = now
	if s.tokens > 2*limit {
		s.tokens = 2 * limit
	}
}

func (s *Rate) ReturnBucket(size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens += float64(size)
	s.refill(time.Now(), float64(atomic.LoadInt64(&s.limit)))
}

// Reserve under one lock, then wait outside it. Debt represents bytes already
// reserved by other streams. Even a write larger than the burst can complete.
func (s *Rate) reserve(size int64) (time.Duration, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := float64(atomic.LoadInt64(&s.limit))
	if limit <= 0 {
		return 0, nil
	}
	s.refill(time.Now(), limit)
	s.tokens -= float64(size)
	if s.tokens >= 0 {
		return 0, nil
	}
	return time.Duration(-s.tokens / limit * float64(time.Second)), s.changed
}

func (s *Rate) wait(size int64, closed <-chan struct{}) bool {
	for size > 0 && atomic.LoadInt64(&s.limit) != 0 {
		delay, changed := s.reserve(size)
		if delay <= 0 {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			return true
		case <-changed:
			timer.Stop()
		case <-closed:
			timer.Stop()
			s.mu.Lock()
			if s.changed == changed {
				s.tokens += float64(size)
			}
			s.mu.Unlock()
			return false
		}
	}
	return true
}

func (s *Rate) Get(size int64) {
	s.wait(size, nil)
	s.record(size)
}
