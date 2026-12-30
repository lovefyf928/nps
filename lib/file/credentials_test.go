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
