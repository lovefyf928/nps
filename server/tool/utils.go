package tool

import (
	"math"
	"strings"
	"sync"
	"time"

	"ehang.io/nps/lib/common"
	"github.com/astaxie/beego"
	"github.com/astaxie/beego/logs"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/load"
	"github.com/shirou/gopsutil/v3/mem"
	"github.com/shirou/gopsutil/v3/net"
)

var (
	ports       map[int]bool
	systemStats statsCache
	historyMu   sync.RWMutex
	history     []map[string]interface{}
)

func StartSystemInfo() {
	if b, err := beego.AppConfig.Bool("system_info_display"); err == nil && b {
		go collectHistory()
	}
}

func InitAllowPort() {
	ports = portAllowlist(beego.AppConfig.String("allow_ports"))
	if ports != nil && len(ports) == 0 {
		logs.Error("Invalid allow_ports setting. No listening ports will be allowed.")
	}
}

// nil means no restriction was configured. An invalid explicit list permits
// no ports, and a large configured range still takes one lookup per bind.
func portAllowlist(value string) map[int]bool {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parsed := common.GetPorts(value)
	allowed := make(map[int]bool, len(parsed))
	for _, p := range parsed {
		allowed[p] = true
	}
	return allowed
}

func PortAllowed(p int, m string) bool {
	if m == "p2p" || m == "secret" {
		return true
	}
	return p >= 0 && p <= 65535 && (ports == nil || ports[p])
}

func TestServerPort(p int, m string) (b bool) {
	if m == "p2p" || m == "secret" {
		return true
	}
	if !PortAllowed(p, m) {
		return false
	}
	if m == "udp" {
		b = common.TestUdpPort(p)
	} else {
		b = common.TestTcpPort(p)
	}
	return
}

// Publish immutable samples. Concurrent dashboard requests share the same
// sample and never sleep waiting for a second network counter reading.
type statsCache struct {
	mu     sync.Mutex
	at     time.Time
	lastIO net.IOCountersStat
	ioAt   time.Time
	values map[string]interface{}
}

func SystemInfo() map[string]interface{} {
	s := &systemStats
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if now.Sub(s.at) < time.Second {
		return s.values
	}
	m := map[string]interface{}{"time": now.Format("15:04:05")}
	if percentages, err := cpu.Percent(0, true); err == nil && len(percentages) > 0 {
		var total float64
		for _, p := range percentages {
			total += p
		}
		m["cpu"] = math.Round(total / float64(len(percentages)))
	}
	if loads, err := load.Avg(); err == nil && loads != nil {
		m["load"] = loads.String()
		m["load1"], m["load5"], m["load15"] = loads.Load1, loads.Load5, loads.Load15
	}
	if swap, err := mem.SwapMemory(); err == nil && swap != nil {
		m["swap_mem"] = math.Round(swap.UsedPercent)
	}
	if virtual, err := mem.VirtualMemory(); err == nil && virtual != nil {
		m["virtual_mem"] = math.Round(virtual.UsedPercent)
	}
	if counters, err := net.ProtoCounters(nil); err == nil {
		for _, v := range counters {
			m[v.Protocol] = v.Stats["CurrEstab"]
		}
	}
	if io, err := net.IOCounters(false); err == nil && len(io) > 0 {
		s.networkRates(m, io[0], time.Now())
	}
	s.at, s.values = now, m
	return m
}

func (s *statsCache) networkRates(m map[string]interface{}, current net.IOCountersStat, now time.Time) {
	elapsed := now.Sub(s.ioAt).Seconds()
	rate := func(before, after uint64) uint64 {
		if s.ioAt.IsZero() || elapsed <= 0 || after < before {
			return 0
		}
		return uint64(float64(after-before) / elapsed)
	}
	m["io_send"] = rate(s.lastIO.BytesSent, current.BytesSent)
	m["io_recv"] = rate(s.lastIO.BytesRecv, current.BytesRecv)
	s.lastIO, s.ioAt = current, now
}

func collectHistory() {
	interval := time.Second
	for {
		time.Sleep(interval)
		values := SystemInfo()
		historyMu.Lock()
		if len(history) >= 1440 {
			history = history[1:]
		}
		history = append(history, values)
		if len(history) >= 10 {
			interval = time.Minute
		}
		historyMu.Unlock()
	}
}

func SystemHistory() []map[string]interface{} {
	historyMu.RLock()
	defer historyMu.RUnlock()
	if len(history) < 10 {
		return nil
	}
	samples := make([]map[string]interface{}, 10)
	for i := range samples {
		samples[i] = history[i*(len(history)/10)]
	}
	return samples
}
