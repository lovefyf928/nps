package tool

import (
	"sync"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v3/net"
)

func TestNetworkRates(t *testing.T) {
	s := new(statsCache)
	now := time.Now()
	m := make(map[string]interface{})
	for i, test := range []struct{ sent, recv, sendRate, recvRate uint64 }{
		{100, 200, 0, 0}, {400, 600, 150, 200}, {10, 20, 0, 0},
	} {
		s.networkRates(m, net.IOCountersStat{BytesSent: test.sent, BytesRecv: test.recv}, now.Add(time.Duration(2*i)*time.Second))
		if m["io_send"] != test.sendRate || m["io_recv"] != test.recvRate {
			t.Errorf("sample %d: %v", i, m)
		}
	}
}

func TestConcurrentSystemInfo(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if SystemInfo()["time"] == nil {
				t.Error("missing timestamp")
			}
		}()
	}
	wg.Wait()
}
