package file

import (
	"sync"
	"testing"

	"ehang.io/nps/lib/crypt"
)

func TestTunnelQuotaConcurrentRegistration(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	client := NewClient("primary", true, false)
	client.Id, client.MaxTunnelNum = 1, 1
	var wg sync.WaitGroup
	for i := 1; i <= 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_ = db.NewTask(&Tunnel{Id: id, Mode: "tcp", Client: client, NoStore: true})
		}(i)
	}
	wg.Wait()
	keys := GetMapKeys(&db.JsonDb.Tasks, false, "", "")
	if len(keys) != 1 {
		t.Fatalf("got %d tunnels for a quota of one", len(keys))
	}
	other := NewClient("other", true, false)
	other.Id = 2
	if err := db.NewTask(&Tunnel{Id: 33, Mode: "tcp", Client: other, NoStore: true}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(&Tunnel{Id: 33, Mode: "tcp", Client: client, NoStore: true}); err == nil {
		t.Fatal("exceeded client quota on edit")
	}
	if err := db.DelTask(keys[0]); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(&Tunnel{Id: 33, Mode: "tcp", Client: client, NoStore: true}); err != nil {
		t.Fatal(err)
	}
}

func TestRelayKeysAndP2PFallback(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	for i, mode := range []string{"secret", "p2p"} {
		task := &Tunnel{Id: i + 1, Mode: mode, Password: " \t", NoStore: true}
		if err := db.NewTask(task); err == nil {
			t.Fatalf("%s accepted a blank password", mode)
		}
		task.Password = mode + "-fixture"
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		if db.GetTaskByMd5Password(crypt.Md5(task.Password)) != task {
			t.Fatalf("relay missing for %s", mode)
		}
	}
	if err := db.UpdateTask(&Tunnel{Id: 2, Mode: "p2p", Password: "secret-fixture", NoStore: true}); err == nil {
		t.Fatal("duplicate secret on edit")
	}
	if err := db.NewTask(&Tunnel{Id: 3, Mode: "tcp", NoStore: true}); err != nil {
		t.Fatal(err)
	}
	if db.GetTaskByMd5Password(crypt.Md5("")) != nil {
		t.Fatal("ordinary tunnel selected for secret relay")
	}
}
