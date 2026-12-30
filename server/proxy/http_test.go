package proxy

import (
	"bufio"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
)

type loopbackBridge struct {
	dials      int32
	blockCache int32
}

func (b *loopbackBridge) CheckHTTPAccess(_ int, _ string) error {
	if atomic.LoadInt32(&b.blockCache) != 0 {
		return fmt.Errorf("blocked")
	}
	return nil
}

func (b *loopbackBridge) SendLinkInfo(id int, link *conn.Link, _ *file.Tunnel) (net.Conn, error) {
	if !strings.HasPrefix(link.Host, "127.0.0.1:") || link.ConnType != "tcp" {
		return nil, fmt.Errorf("unexpected link")
	}
	if err := b.CheckHTTPAccess(id, link.RemoteAddr); err != nil {
		return nil, err
	}
	atomic.AddInt32(&b.dials, 1)
	return net.DialTimeout("tcp", link.Host, 2*time.Second)
}

type httpTest struct {
	s      *httpServer
	bridge *loopbackBridge
	c      net.Conn
	reader *bufio.Reader
}

func newHTTPTest(t *testing.T, cache, addOrigin bool) *httpTest {
	t.Helper()
	b := new(loopbackBridge)
	s := NewHttp(nil, nil, 0, 0, cache, 10, addOrigin)
	s.bridge = b
	s.db = &file.DbUtils{JsonDb: new(file.JsonDb)}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := s.NewServer(0, "http")
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	c, err := net.DialTimeout("tcp", l.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(10 * time.Second))
	return &httpTest{s, b, c, bufio.NewReader(c)}
}

func (x *httpTest) add(t *testing.T, id int, name string, handler http.HandlerFunc) *file.Host {
	t.Helper()
	backend := httptest.NewServer(handler)
	t.Cleanup(backend.Close)
	c := file.NewClient("", false, false)
	c.Id, c.MaxConn = id, 1
	h := &file.Host{Id: id, Host: name, Scheme: "all", NoStore: true, Client: c, Target: &file.Target{TargetStr: backend.Listener.Addr().String()}}
	if err := x.s.db.NewHost(h); err != nil {
		t.Fatal(err)
	}
	return h
}

func (x *httpTest) response(t *testing.T, method string, want int) string {
	t.Helper()
	r, err := http.ReadResponse(x.reader, &http.Request{Method: method})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	data, err := ioutil.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != want {
		t.Fatalf("got %d, want %d: %s", r.StatusCode, want, data)
	}
	return string(data)
}

func waitReleased(t *testing.T, c *file.Client) {
	t.Helper()
	until := time.Now().Add(2 * time.Second)
	for c.ConnCount() != 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if n := c.ConnCount(); n != 0 {
		t.Fatalf("client %d: %d connections after close", c.Id, n)
	}
}

func TestHTTPPipelineAndRouteSwitch(t *testing.T) {
	x := newHTTPTest(t, false, true)
	a := x.add(t, 1, "a.test", func(w http.ResponseWriter, r *http.Request) {
		body, _ := ioutil.ReadAll(r.Body)
		fmt.Fprintf(w, "%s %s %s %s %s", r.Method, r.Host, r.RequestURI, r.Header.Get("X-Forwarded-For"), body)
	})
	b := x.add(t, 2, "b.test", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "second") })
	_, err := io.WriteString(x.c, "POST /hello?x=1 HTTP/1.1\r\nHost: a.test\r\nContent-Length: 3\r\n\r\nabc"+
		"HEAD / HTTP/1.1\r\nHost: a.test\r\n\r\n"+
		"PATCH /two HTTP/1.1\r\nHost: a.test\r\n\r\n"+
		"GET / HTTP/1.1\r\nHost: b.test\r\nConnection: close\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ method, want string }{
		{"POST", "POST a.test /hello?x=1 127.0.0.1 abc"},
		{"HEAD", ""},
		{"PATCH", "PATCH a.test /two 127.0.0.1 "},
		{"GET", "second"},
	} {
		if got := x.response(t, tt.method, 200); got != tt.want {
			t.Fatalf("%s: got %q want %q", tt.method, got, tt.want)
		}
	}
	waitReleased(t, a.Client)
	waitReleased(t, b.Client)
	if n := atomic.LoadInt32(&x.bridge.dials); n != 2 {
		t.Fatalf("expected two links, got %d", n)
	}
	if f := a.Flow.Snapshot(); f.InletFlow == 0 || f.ExportFlow == 0 {
		t.Errorf("missing flow: %+v", f)
	}
}

func TestHTTPPerRequestCredentials(t *testing.T) {
	x := newHTTPTest(t, true, false)
	h := x.add(t, 1, "test.local", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Forwarded-For") != "" {
			t.Error("unexpected origin header")
		}
		io.WriteString(w, "ok")
	})
	h.Client.Lock()
	h.Client.Cnf = &file.Config{U: "test", P: "secret"}
	h.Client.Unlock()
	req, _ := http.NewRequest("GET", "http://test.local/x.css", nil)
	req.SetBasicAuth("test", "secret")
	if err := req.Write(x.c); err != nil {
		t.Fatal(err)
	}
	if got := x.response(t, "GET", 200); got != "ok" {
		t.Fatal(got)
	}
	req.Header.Del("Authorization")
	req.Close = true
	if err := req.Write(x.c); err != nil {
		t.Fatal(err)
	}
	x.response(t, "GET", 401)
	waitReleased(t, h.Client)
}

func TestHTTPUpgrade(t *testing.T) {
	x := newHTTPTest(t, false, false)
	h := x.add(t, 1, "ws.test", func(w http.ResponseWriter, r *http.Request) {
		c, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(5 * time.Second))
		io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		io.Copy(c, rw.Reader)
	})
	io.WriteString(x.c, "GET /socket HTTP/1.1\r\nHost: ws.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
	x.response(t, "GET", 101)
	if h.Client.ConnCount() != 1 {
		t.Fatal("released upgraded connection early")
	}
	io.WriteString(x.c, "ping")
	buf := make([]byte, 4)
	if _, err := io.ReadFull(x.reader, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("echo: %q, %v", buf, err)
	}
	x.c.Close()
	waitReleased(t, h.Client)
}

func TestHTTPCacheScope(t *testing.T) {
	x := newHTTPTest(t, true, false)
	var count int32
	x.add(t, 1, "static.test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=60")
		if strings.HasPrefix(r.RequestURI, "/private") {
			w.Header().Set("Cache-Control", "private, max-age=30")
		}
		if strings.HasPrefix(r.RequestURI, "/state") {
			w.Header().Set("Set-Cookie", "test=1")
		}
		fmt.Fprint(w, atomic.AddInt32(&count, 1))
	})
	for _, tc := range []struct{ uri, extra, want string }{
		{"/x.css?a", "", "1"}, {"/x.css?a", "", "1"}, {"/x.css?b", "", "2"},
		{"/x.css?a", "Cookie: key=value\r\n", "3"}, {"/x.css?a", "", "1"},
		{"/private.js", "", "4"}, {"/private.js", "", "5"},
		{"/state.js", "", "6"}, {"/state.js", "", "7"},
	} {
		fmt.Fprintf(x.c, "GET %s HTTP/1.1\r\nHost: static.test\r\n%s\r\n", tc.uri, tc.extra)
		if got := x.response(t, "GET", 200); got != tc.want {
			t.Fatalf("request %v: got %q", tc, got)
		}
	}
	atomic.StoreInt32(&x.bridge.blockCache, 1)
	io.WriteString(x.c, "GET /x.css?a HTTP/1.1\r\nHost: static.test\r\nConnection: close\r\n\r\n")
	x.response(t, "GET", 404)
}

func TestHTTPRouteEdit(t *testing.T) {
	x := newHTTPTest(t, false, false)
	h := x.add(t, 1, "edit.test", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "before") })
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, r.Host) }))
	defer target.Close()
	io.WriteString(x.c, "GET / HTTP/1.1\r\nHost: edit.test\r\n\r\n")
	if got := x.response(t, "GET", 200); got != "before" {
		t.Fatal(got)
	}
	err := x.s.db.UpdateHost(&file.Host{Id: 1, Host: "edit.test", HostChange: "after", Scheme: "all", Client: h.Client, Target: &file.Target{TargetStr: target.Listener.Addr().String()}})
	if err != nil {
		t.Fatal(err)
	}
	io.WriteString(x.c, "GET / HTTP/1.1\r\nHost: edit.test\r\nConnection: close\r\n\r\n")
	if got := x.response(t, "GET", 200); got != "after" {
		t.Fatal(got)
	}
	waitReleased(t, h.Client)
}

func TestHTTPFreshness(t *testing.T) {
	now := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		policy, age          string
		originAge, remaining time.Duration
	}{
		{"public, max-age=60", "20", 10, 40},
		{"public, max-age=60", "10", 20, 40},
		{"public, max-age=60", "1", 61, 0},
		{"public, max-age=60", "60", 0, 0},
		{"public, max-age=60", "invalid", 0, 0},
		{"public, max-age=10, max-age=60", "", 0, 0},
		{"public, max-age=99999999999999", "", 0, 0},
		{"public, no-store, max-age=60", "", 0, 0},
		{"max-age=60", "", 0, 0},
	} {
		h := http.Header{"Cache-Control": {tc.policy}, "Age": {tc.age}, "Date": {now.Add(-tc.originAge * time.Second).Format(http.TimeFormat)}}
		created, expires := cacheTimes(h, now)
		if tc.remaining == 0 {
			if !expires.IsZero() {
				t.Errorf("unexpected expiry for %v: %v", tc, expires)
			}
			continue
		}
		if expires.Sub(now) != tc.remaining*time.Second || expires.Sub(created) != time.Minute {
			t.Errorf("times for %v: %v %v", tc, created, expires)
		}
	}
}
