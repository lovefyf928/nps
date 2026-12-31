package file

import (
	"regexp"
	"strings"
	"sync"
	"testing"
)

func TestGeneratedClientCredentials(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	format := regexp.MustCompile("^[a-z0-9]{16}$")
	for i := 0; i < 32; i++ {
		c := NewClient("", true, false)
		if err := db.NewClient(c); err != nil {
			t.Fatal(err)
		}
		if !format.MatchString(c.VerifyKey) || c.Id <= 0 {
			t.Fatal("generated key or ID has an unexpected format")
		}
	}
	if err := db.NewClient(NewClient(" \t", true, false)); err == nil {
		t.Fatal("accepted a blank client key")
	}
}

func TestConcurrentRegistrationReservesIdentity(t *testing.T) {
	for _, byName := range []bool{false, true} {
		db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c := NewClient("same-key", true, false)
				if byName {
					c.VerifyKey, c.WebUserName = "", "same-user"
				}
				_ = db.NewClient(c)
			}()
		}
		wg.Wait()
		if got := len(GetMapKeys(&db.JsonDb.Clients, false, "", "")); got != 1 {
			t.Fatalf("byName=%v, registered %d copies", byName, got)
		}
	}
}

func TestDuplicateTaskErrorOmitsKey(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	const key = "fixture-key"
	if err := db.NewTask(&Tunnel{Id: 1, Mode: "secret", Password: key, NoStore: true}); err != nil {
		t.Fatal(err)
	}
	err := db.NewTask(&Tunnel{Id: 2, Mode: "secret", Password: key, NoStore: true})
	if err == nil || strings.Contains(err.Error(), key) {
		t.Fatal("expected a duplicate key error with no credentials")
	}
}

func TestEditClientPreservesIdentityAndCounters(t *testing.T) {
	db := newDiskDB(t)
	c := NewClient("original", false, false)
	c.MaxConn, c.WebUserName = 3, "original"
	if err := db.NewClient(c); err != nil {
		t.Fatal(err)
	}
	c.Flow.Add(20, 30)
	limiter := c.Rate
	next := NewClient("edited", false, false)
	next.WebUserName, next.WebPassword = "edited", "fixture"
	next.MaxConn, next.RateLimit = 9, 10
	if err := db.EditClient(c.Id, next, false, false); err != nil {
		t.Fatal(err)
	}
	if c.VerifyKey != "original" || c.WebUserName != "original" || c.MaxConn != 3 || c.RateLimit != 0 || c.WebPassword != "fixture" {
		t.Fatal("ordinary client settings changed administrator fields")
	}
	if err := db.EditClient(c.Id, next, true, false); err != nil {
		t.Fatal(err)
	}
	if c.VerifyKey != "edited" || c.WebUserName != "edited" || c.MaxConn != 9 || c.RateLimit != 10 || c.Rate != limiter || c.Flow.Snapshot().InletFlow != 20 {
		t.Fatal("edit did not preserve counters and the live limiter")
	}
	next.VerifyKey = " "
	if err := db.EditClient(c.Id, next, true, true); err == nil || c.VerifyKey != "edited" {
		t.Fatal("blank key edit should be rejected")
	}
	if err := db.SetClientStatus(c.Id, false); err != nil {
		t.Fatal(err)
	}
	restored := NewJsonDb(db.JsonDb.RunPath)
	restored.LoadClientFromJsonFile()
	if got, err := restored.GetClient(c.Id); err != nil || got.Status || got.VerifyKey != "edited" {
		t.Fatal("client state was not retained across restart")
	}
}

func TestConcurrentClientCreateAndEdit(t *testing.T) {
	db := &DbUtils{JsonDb: NewJsonDb(t.TempDir())}
	c := NewClient("first", true, false)
	if err := db.NewClient(c); err != nil {
		t.Fatal(err)
	}
	next := NewClient("second", true, false)
	next.WebUserName = "second"
	var wg sync.WaitGroup
	wg.Add(2)
	var edit, add error
	go func() { defer wg.Done(); edit = db.EditClient(c.Id, next, true, false) }()
	go func() {
		defer wg.Done()
		newcomer := NewClient("second", true, false)
		newcomer.WebUserName = "second"
		add = db.NewClient(newcomer)
	}()
	wg.Wait()
	if (edit == nil) == (add == nil) {
		t.Fatal("expected exactly one client to reserve the requested credentials")
	}
}
