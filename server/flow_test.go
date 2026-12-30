package server

import (
	"sync"
	"testing"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/file"
)

func sampleClients(count, perClient int) *file.JsonDb {
	db := new(file.JsonDb)
	for i := 0; i < count; i++ {
		c := file.NewClient("", false, false)
		c.Id = i
		c.Flow.FlowLimit = 1
		db.Clients.Store(i, c)
		for j := 0; j < perClient; j++ {
			id := i*perClient + j
			db.Tasks.Store(id, &file.Tunnel{Id: id, Client: c, Flow: &file.Flow{InletFlow: 1, ExportFlow: 2}})
			db.Hosts.Store(id, &file.Host{Id: id, Client: c, Flow: &file.Flow{InletFlow: 3, ExportFlow: 4}})
		}
	}
	return db
}

func TestClientTotals(t *testing.T) {
	db := sampleClients(3, 4)
	var online sync.Map
	online.Store(1, bridge.NewClient(nil, nil, nil, "test"))
	refreshClients(db, &online)
	for i := 0; i < 3; i++ {
		c, _ := db.GetClient(i)
		if f := c.Flow.Snapshot(); f.InletFlow != 16 || f.ExportFlow != 24 || f.FlowLimit != 1 {
			t.Errorf("client %d totals: %+v", i, f)
		}
		if c.IsConnect != (i == 1) || (c.IsConnect && c.Version != "test") {
			t.Errorf("client %d: online=%t version=%q", i, c.IsConnect, c.Version)
		}
	}
	db.Hosts.Delete(1)
	online.Delete(1)
	refreshClients(db, &online)
	c, _ := db.GetClient(0)
	if f := c.Flow.Snapshot(); f.InletFlow != 13 || f.ExportFlow != 20 {
		t.Errorf("stale totals: %+v", f)
	}
	if c, _ := db.GetClient(1); c.IsConnect {
		t.Error("client still online")
	}
}

func BenchmarkClientTotals(b *testing.B) {
	db := sampleClients(256, 8)
	var online sync.Map
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		refreshClients(db, &online)
	}
}
