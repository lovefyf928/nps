package file

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"ehang.io/nps/lib/common"
)

func newDiskDB(t *testing.T) *DbUtils {
	t.Helper()
	jsonDB := NewJsonDb(t.TempDir())
	if err := os.Mkdir(filepath.Dir(jsonDB.ClientFilePath), 0700); err != nil {
		t.Fatal(err)
	}
	return &DbUtils{JsonDb: jsonDB}
}

func TestPartialLoadKeepsOriginalFile(t *testing.T) {
	db := newDiskDB(t).JsonDb
	for _, tc := range []struct {
		path  string
		data  string
		load  func()
		store func() error
	}{
		{db.ClientFilePath, `{"Id":1,"VerifyKey":"fixture"}` + "\n*#*null", db.LoadClientFromJsonFile, db.StoreClientsToJsonFile},
		{db.TaskFilePath, `{"Id":1,"Client":{"Id":1}}` + "\n*#*{", db.LoadTaskFromJsonFile, db.StoreTasksToJsonFile},
		{db.HostFilePath, `{"Id":1,"Client":{"Id":1}}` + "\n*#*{}", db.LoadHostFromJsonFile, db.StoreHostToJsonFile},
	} {
		if err := os.WriteFile(tc.path, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		tc.load()
		if err := tc.store(); err == nil {
			t.Fatal("a partial load must prevent a subsequent overwrite")
		}
		data, err := os.ReadFile(tc.path)
		if err != nil || string(data) != tc.data {
			t.Fatal("original file was changed")
		}
	}
	client, err := db.GetClient(1)
	if err != nil || client.Cnf == nil || client.Flow == nil {
		t.Fatal("missing optional client fields not initialized")
	}
	task, ok := db.Tasks.Load(1)
	if !ok || task.(*Tunnel).Flow == nil || task.(*Tunnel).Target == nil {
		t.Fatal("valid task not restored")
	}
	host, ok := db.Hosts.Load(1)
	if !ok || host.(*Host).Flow == nil || host.(*Host).Target == nil {
		t.Fatal("valid host not restored")
	}
}

func TestFailedStorageDoesNotPublishNewRecords(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	c := NewClient("fixture", false, false)
	if err := db.NewClient(c); err == nil {
		t.Fatal("a missing directory must be reported")
	}
	if err := db.NewTask(&Tunnel{Id: 1, Client: c}); err == nil {
		t.Fatal("could not persist task but operation succeeded")
	}
	if err := db.NewHost(&Host{Id: 1, Host: "storage.test", Client: c}); err == nil {
		t.Fatal("could not persist host but operation succeeded")
	}
	for _, table := range []*sync.Map{&db.JsonDb.Clients, &db.JsonDb.Tasks, &db.JsonDb.Hosts} {
		if _, ok := table.Load(1); ok {
			t.Fatal("failed record is still present")
		}
	}
}

func TestConcurrentStoragePreservesRecordFormat(t *testing.T) {
	db := newDiskDB(t)
	if err := db.NewClient(NewClient("fixture", false, false)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := db.JsonDb.StoreClientsToJsonFile(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	path := db.JsonDb.ClientFilePath
	b, err := os.ReadFile(path)
	if err != nil || !bytes.HasSuffix(b, []byte("\n"+common.CONN_DATA_SEQ)) {
		t.Fatal("on-disk separator changed")
	}
	if info, err := os.Stat(path); err != nil || (!common.IsWindows() && info.Mode().Perm() != 0600) {
		t.Fatal("expected owner-only records")
	}
	if list, err := os.ReadDir(filepath.Dir(path)); err != nil || len(list) != 1 {
		t.Fatal("unexpected files after saving")
	}
}
