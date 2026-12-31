package client

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"ehang.io/nps/lib/file"
)

func TestRetryHonorsClose(t *testing.T) {
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetDeadline(time.Now().Add(3 * time.Second))
	c := NewRPClient(l.Addr().String(), "test", "tcp", "", nil, 0)
	done := make(chan struct{})
	go func() { c.Start(); close(done) }()
	p, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	p.SetDeadline(time.Now().Add(time.Second))
	if _, err = io.ReadFull(p, make([]byte, 3)); err != nil {
		t.Fatal(err)
	}
	p.Close()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Close(); CurrentStatus() }()
	}
	wg.Wait()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("client remained in retry delay after Close")
	}
	if CurrentStatus() != 0 {
		t.Fatal("client status not cleared")
	}
}

func TestHealthCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan bool, 1)
	go func() {
		result <- checkTarget(ctx, &file.Health{HealthCheckTimeout: 10, HttpHealthUrl: "/health"}, server.Listener.Addr().String())
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("check did not start")
	}
	cancel()
	select {
	case online := <-result:
		if online {
			t.Fatal("canceled check marked online")
		}
	case <-time.After(time.Second):
		t.Fatal("check did not stop when the client closed")
	}
}

func TestHealthSuccess(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer origin.Close()
	for _, kind := range []string{"tcp", "http"} {
		h := &file.Health{HealthCheckType: kind, HttpHealthUrl: "/health", HealthCheckTimeout: 2}
		if !checkTarget(context.Background(), h, origin.Listener.Addr().String()) {
			t.Errorf("%s health check failed", kind)
		}
	}
}
