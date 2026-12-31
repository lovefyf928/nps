package rate

import (
	"encoding/json"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUnlimitedStillMeasuresTraffic(t *testing.T) {
	r := NewRate(0)
	r.Start()
	defer r.Stop()
	if r.meter != nil {
		t.Fatal("idle client started a timer")
	}
	const n = 64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() { defer wg.Done(); r.Get(1 << 20) }()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("unlimited client waited for a refill")
	}
	r.sample()
	data, err := json.Marshal(r)
	if err != nil || string(data) != `{"NowRate":67108864}` {
		t.Fatalf("meter: %s, %v", data, err)
	}
	r.sample()
	if atomic.LoadInt64(&r.NowRate) != 0 {
		t.Fatal("idle meter did not reset")
	}
}

func TestReservationsShareOneBudget(t *testing.T) {
	r := NewRate(1024)
	// A read larger than the two-second burst must make progress.
	const n = 8
	var wg sync.WaitGroup
	wg.Add(n)
	delays := make(chan time.Duration, n)
	for i := 0; i < n; i++ {
		go func() { defer wg.Done(); d, _ := r.reserve(3072); delays <- d }()
	}
	wg.Wait()
	close(delays)
	var max time.Duration
	for d := range delays {
		if d > max {
			max = d
		}
	}
	if max < 23*time.Second || max > 24*time.Second {
		t.Fatalf("expected about 24 s of reservations, got %v", max)
	}
}

func TestRateChangeAndConnectionCloseWakeWaiters(t *testing.T) {
	for _, closeConn := range []bool{false, true} {
		r := NewRate(1)
		client, server := net.Pipe()
		wrapped := NewRateConn(client, r)
		defer wrapped.Close()
		defer server.Close()
		result := make(chan error, 1)
		go func() { _, err := wrapped.Write([]byte("token")); result <- err }()
		waitUntil := time.Now().Add(time.Second)
		for {
			r.mu.Lock()
			reserved := r.tokens < 0
			r.mu.Unlock()
			if reserved {
				break
			}
			if time.Now().After(waitUntil) {
				t.Fatal("write was not throttled")
			}
			time.Sleep(time.Millisecond)
		}
		if closeConn {
			wrapped.Close()
		} else {
			r.SetLimit(0)
			server.SetReadDeadline(time.Now().Add(time.Second))
			buf := make([]byte, 5)
			if _, err := io.ReadFull(server, buf); err != nil || string(buf) != "token" {
				t.Fatalf("read: %q %v", buf, err)
			}
		}
		select {
		case err := <-result:
			if (err != nil) != closeConn {
				t.Fatalf("close=%v, write error=%v", closeConn, err)
			}
			if closeConn {
				if d, _ := r.reserve(1); d > time.Second {
					t.Fatalf("closed connection left a reservation: %v", d)
				}
			}
		case <-time.After(time.Second):
			t.Fatal("write stayed blocked")
		}
	}
}

func BenchmarkUnlimited(b *testing.B) {
	r := NewRate(0)
	r.Start()
	defer r.Stop()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.Get(32 << 10)
		}
	})
}
