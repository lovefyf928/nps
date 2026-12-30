package file

import (
	"net/http"
	"net/url"
	"sync"
	"testing"
)

func TestRoutePrecedence(t *testing.T) {
	db := &DbUtils{JsonDb: new(JsonDb)}
	for _, h := range []*Host{
		{Id: 1, Host: "app.test", Scheme: "all"},
		{Id: 2, Host: "app.test", Scheme: "https", Location: "/api"},
		{Id: 3, Host: "*.test", Scheme: "all"},
		{Id: 4, Host: "*.test", Scheme: "all", Location: "/api/v1"},
		{Id: 5, Host: "app.test", Scheme: "all", Location: "/api/v1/data", IsClose: true},
	} {
		h.NoStore = true
		if err := db.NewHost(h); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		host, scheme, uri string
		want              int
	}{
		{"app.test:80", "http", "/api", 1},
		{"app.test", "https", "/api?a=1", 2},
		{"app.test", "https", "/api/v1/data", 4},
		{"other.test", "https", "/", 3},
		{"other.invalid", "https", "/", 0},
	} {
		r := &http.Request{URL: &url.URL{Scheme: tc.scheme}, RequestURI: tc.uri}
		h, err := db.GetInfoByHost(tc.host, r)
		if tc.want == 0 {
			if h != nil || err == nil {
				t.Errorf("unexpected match for %+v", tc)
			}
		} else if err != nil || h.Id != tc.want {
			t.Errorf("route %+v got %v, %v", tc, h, err)
		}
	}
}

func TestRouteReplacement(t *testing.T) {
	db := &DbUtils{JsonDb: new(JsonDb)}
	r := &http.Request{URL: &url.URL{Scheme: "http"}, RequestURI: "/"}
	initial := &Host{Id: 1, Host: "old.test", Scheme: "all", NoStore: true}
	if err := db.NewHost(initial); err != nil {
		t.Fatal(err)
	}
	first, err := db.GetInfoByHost("old.test", r)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				for _, name := range []string{"old.test", "new.test"} {
					h, err := db.GetInfoByHost(name, r)
					if err == nil && (h.Host != name || h.Flow != initial.Flow || !h.NoStore) {
						t.Errorf("inconsistent route for %s", name)
						return
					}
				}
			}
		}()
	}
	for i := 0; i < 100; i++ {
		for _, name := range []string{"old.test", "new.test"} {
			if err := db.UpdateHost(&Host{Id: 1, Host: name, Scheme: "all"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	wg.Wait()
	if first.Host != "old.test" {
		t.Error("previously published host mutated")
	}
	if _, err := db.GetInfoByHost("old.test", r); err == nil {
		t.Error("old host still matched")
	}
	if _, err := db.GetInfoByHost("new.test", r); err != nil {
		t.Fatal(err)
	}
	if err := db.DelHost(1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GetInfoByHost("new.test", r); err == nil {
		t.Error("deleted host still matched")
	}
	if err := db.UpdateHost(&Host{Id: 1, Host: "stale.test"}); err == nil {
		t.Error("edit recreated a deleted host")
	}
}
