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

func TestPortAllowlist(t *testing.T) {
	old := ports
	defer func() { ports = old }()
	for _, tc := range []struct {
		spec string
		port int
		want bool
	}{
		{"", 8000, true}, {" ", 8000, true},
		{"9001-9003, 10001", 9003, true}, {"9001-9003, 10001", 10001, true},
		{"9001-9003", 9004, false}, {"1-65535", 65535, true},
		{"2000-1000", 8000, false}, {"65536", 8000, false},
		{"8000,bad", 8000, false}, {"1-65535,1", 8000, false},
	} {
		ports = portAllowlist(tc.spec)
		if got := PortAllowed(tc.port, "tcp"); got != tc.want {
			t.Errorf("spec %q, port %d: got %v", tc.spec, tc.port, got)
		}
	}
}
