package bridge

import (
	"sync"
	"testing"

	"ehang.io/nps/lib/conn"
)

func TestReplacementSurvivesStaleReader(t *testing.T) {
	b := new(Bridge)
	first, active := new(conn.Conn), new(conn.Conn)
	b.attach(1, NewClient(nil, nil, active, "current"))
	b.delClient(1, first)
	v, ok := b.Client.Load(1)
	if !ok || v.(*Client).ClientVersion() != "current" {
		t.Fatal("previous signal disconnected replacement")
	}
}

func TestConcurrentAttachAndSend(t *testing.T) {
	b := new(Bridge)
	b.attach(1, NewClient(nil, nil, nil, "test"))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 100; k++ {
				b.attach(1, NewClient(nil, nil, nil, "test"))
				if _, err := b.SendLinkInfo(1, new(conn.Link), nil); err == nil {
					t.Error("should not send with no tunnel")
				}
			}
		}()
	}
	wg.Wait()
}
