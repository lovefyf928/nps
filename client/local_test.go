package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ehang.io/nps-mux"
	"ehang.io/nps/lib/conn"
)

type countedCloser struct{ closes atomic.Int32 }

func (c *countedCloser) Close() error {
	c.closes.Add(1)
	return nil
}

func TestConcurrentLocalServiceShutdown(t *testing.T) {
	g, other := newLocalGroup(), newLocalGroup()
	defer g.close()
	defer other.close()
	peer := new(countedCloser)
	other.track(peer)
	var services [32]countedCloser
	var wg sync.WaitGroup
	for i := range services {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.track(&services[i])
		}()
	}
	g.close()
	wg.Wait()
	g.close()
	for i := range services {
		if count := services[i].closes.Load(); count != 1 {
			t.Fatalf("service %d closed %d times", i, count)
		}
	}
	if peer.closes.Load() != 0 || other.ctx.Err() != nil {
		t.Fatal("shutdown affected a separate configuration")
	}
	CloseLocalServer()
	if peer.closes.Load() != 1 {
		t.Fatal("standalone service not shut down")
	}
}

func TestDirectSessionReplacement(t *testing.T) {
	pair := func() (*nps_mux.Mux, *nps_mux.Mux) {
		a, b := net.Pipe()
		first, second := nps_mux.NewMux(a, "kcp", 0), nps_mux.NewMux(b, "kcp", 0)
		t.Cleanup(func() { first.Close(); second.Close() })
		return first, second
	}
	old, _ := pair()
	current, remote := pair()
	b := new(p2pBridge)
	if _, err := b.SendLinkInfo(0, nil, nil); !errors.Is(err, errNoPeer) {
		t.Fatal("expected relay fallback for an unconnected visitor")
	}
	b.active.Store(old)
	b.active.Store(current)
	b.retire(old)
	if current.IsClosed() || b.active.Load() != current {
		t.Fatal("stale failure retired the new session")
	}
	result := make(chan error, 1)
	go func() {
		c, err := remote.Accept()
		if err == nil {
			defer c.Close()
			var info *conn.Link
			info, err = conn.NewConn(c).GetLinkInfo()
			if err == nil && info.Host != "fixture.test:8080" {
				err = errors.New("wrong target")
			}
		}
		result <- err
	}()
	stream, err := b.SendLinkInfo(0, conn.NewLink("tcp", "fixture.test:8080", false, false, "", false), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("link information not delivered")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.monitor(ctx, nil, nil)
	if b.active.Load() != nil || !current.IsClosed() {
		t.Fatal("stopped monitor retained the peer connection")
	}
}
