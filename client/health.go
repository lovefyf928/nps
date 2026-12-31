package client

import (
	"context"
	"net"
	"net/http"
	"strings"
	"time"

	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
)

// Each configured check belongs to its connection. Do not overlap checks
// that take longer than one interval, or keep a previous client's signal.
func watchHealth(ctx context.Context, h *file.Health, signal *conn.Conn) {
	ticker := time.NewTicker(time.Duration(h.HealthCheckInterval) * time.Second)
	defer ticker.Stop()
	targets := strings.Split(h.HealthCheckTarget, ",")
	failures := make(map[string]int)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, addr := range targets {
			online := checkTarget(ctx, h, addr)
			if ctx.Err() != nil {
				return
			}
			if online {
				if failures[addr] >= h.HealthMaxFail {
					signal.SendHealthInfo(addr, "1")
				}
				failures[addr] = 0
			} else {
				failures[addr]++
				if failures[addr]%h.HealthMaxFail == 0 {
					signal.SendHealthInfo(addr, "0")
				}
			}
		}
	}
}

func checkTarget(ctx context.Context, h *file.Health, addr string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(h.HealthCheckTimeout)*time.Second)
	defer cancel()
	if h.HealthCheckType == "tcp" {
		var dialer net.Dialer
		c, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return false
		}
		c.Close()
		return true
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+h.HttpHealthUrl, nil)
	if err != nil {
		return false
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	res.Body.Close()
	return res.StatusCode == http.StatusOK
}
