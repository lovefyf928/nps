package file

import (
	"encoding/json"
	"io/ioutil"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestSharedConnectionLimit(t *testing.T) {
	for _, max := range []int{0, 1, 7} {
		c := NewClient("", false, false)
		c.MaxConn = max
		start := make(chan struct{})
		var wg sync.WaitGroup
		const clients = 128
		wg.Add(clients)
		for i := 0; i < clients; i++ {
			go func() {
				defer wg.Done()
				<-start
				c.GetConn()
				c.Flow.Add(1, 2)
				if _, err := json.Marshal(c); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()
		want := max
		if max == 0 {
			want = clients
		}
		if int(c.ConnCount()) != want {
			t.Fatalf("limit=%d acquired=%d", max, c.ConnCount())
		}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot Client
		if err := json.Unmarshal(raw, &snapshot); err != nil {
			t.Fatal(err)
		}
		if int(snapshot.ConnCount()) != want || snapshot.Flow.InletFlow != clients || snapshot.Flow.ExportFlow != 2*clients {
			t.Fatalf("inconsistent client snapshot: %s", raw)
		}
		for i := 0; i < want; i++ {
			c.AddConn()
		}
		if c.ConnCount() != 0 || !c.GetConn() {
			t.Fatal("connections were not released")
		}
	}
}

func TestFlowSort(t *testing.T) {
	var clients sync.Map
	for i, in := range []int64{3, 3, 4, 1} {
		clients.Store(i, &Client{Id: i, Flow: &Flow{InletFlow: in}})
	}
	for _, tc := range []struct {
		key, order string
		want       []int
	}{
		{"InletFlow", "desc", []int{3, 0, 1, 2}},
		{"InletFlow", "asc", []int{2, 0, 1, 3}},
		{"unknown", "desc", []int{0, 1, 2, 3}},
	} {
		if got := GetMapKeys(&clients, true, tc.key, tc.order); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("sort %s %s: got %v want %v", tc.key, tc.order, got, tc.want)
		}
	}
}

func TestTransientRecordsSkipPersistence(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	// The conf directory deliberately does not exist until the persistent
	// records are written. A transient connection must not touch the disk.
	transient := NewClient("transient", true, false)
	if err := db.NewClient(transient); err != nil {
		t.Fatal(err)
	}
	task := &Tunnel{Id: 1, Mode: "tcp", Client: transient, NoStore: true}
	if err := db.NewTask(task); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := db.NewHost(&Host{Id: 1, Host: "transient.test", Scheme: "all", Client: transient, NoStore: true}); err != nil {
		t.Fatal(err)
	}
	db.DelHost(1)
	db.DelTask(1)
	db.DelClient(transient.Id)
	if err := os.Mkdir(filepath.Join(db.JsonDb.RunPath, "conf"), 0700); err != nil {
		t.Fatal(err)
	}
	client := NewClient("stored", false, false)
	if err := db.NewClient(client); err != nil {
		t.Fatal(err)
	}
	if err := db.NewTask(&Tunnel{Id: 2, Mode: "tcp", Target: &Target{TargetStr: "localhost"}, Client: client}); err != nil {
		t.Fatal(err)
	}
	if err := db.NewHost(&Host{Id: 2, Host: "stored.test", Scheme: "all", Client: client}); err != nil {
		t.Fatal(err)
	}
	restored := NewJsonDb(db.JsonDb.RunPath)
	restored.LoadClientFromJsonFile()
	restored.LoadTaskFromJsonFile()
	restored.LoadHostFromJsonFile()
	if _, ok := restored.Tasks.Load(2); !ok {
		t.Error("stored task missing")
	}
	if _, ok := restored.Hosts.Load(2); !ok {
		t.Error("stored host missing")
	}
	db.DelHost(2)
	db.DelTask(2)
	db.DelClient(client.Id)
	for _, name := range []string{restored.HostFilePath, restored.TaskFilePath, restored.ClientFilePath} {
		if data, err := ioutil.ReadFile(name); err != nil || len(data) != 0 {
			t.Errorf("deleting final entry: %s bytes=%d error=%v", name, len(data), err)
		}
	}
}
