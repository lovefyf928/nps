package controllers

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server"
	"github.com/astaxie/beego"
	"github.com/astaxie/beego/session"
)

func setupLoginManager(t *testing.T) {
	t.Helper()
	prev, records := beego.GlobalSessions, ipRecord
	manager, err := session.NewManager("memory", &session.ManagerConfig{
		CookieName: "nps_test", Gclifetime: 3600, EnableSetCookie: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	beego.GlobalSessions = manager
	ipRecord = newLoginAttempts(1024)
	t.Cleanup(func() { beego.GlobalSessions, ipRecord = prev, records })
}

func TestConcurrentLoginBudget(t *testing.T) {
	a := newLoginAttempts(4)
	now := time.Now()
	var wg sync.WaitGroup
	granted := make(chan *loginRecord, 128)
	for i := 0; i < cap(granted); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := a.begin("test", now); r != nil {
				granted <- r
			}
		}()
	}
	wg.Wait()
	if n := len(granted); n != maxLoginFailures {
		t.Fatalf("%d reservations", n)
	}
	close(granted)
	for r := range granted {
		wg.Add(1)
		go func(record *loginRecord) {
			defer wg.Done()
			a.finish(record, false, now)
		}(r)
	}
	wg.Wait()
	if a.begin("test", now.Add(loginCooldown-time.Nanosecond)) != nil {
		t.Fatal("cooldown ended early")
	}
	other := a.begin("other", now)
	if other == nil {
		t.Fatal("unrelated IP was throttled")
	}
	a.finish(other, true, now)
	retry := a.begin("test", now.Add(loginCooldown))
	if retry == nil || retry.failures != 0 {
		t.Fatal("expired attempt did not reset")
	}
	a.finish(retry, true, now.Add(loginCooldown))
	if len(a.entries) != 0 || a.idle.Len() != 0 {
		t.Fatal("successful login retained a failure record")
	}
}

func TestLoginBudgetBoundsAndStaleCompletions(t *testing.T) {
	a := newLoginAttempts(2)
	now := time.Now()
	first := a.begin("A", now)
	delayed := a.begin("A", now)
	a.finish(first, true, now)
	current := a.begin("A", now)
	a.finish(delayed, false, now)
	if current.failures != 0 {
		t.Fatal("a result from a previous batch leaked through")
	}
	b := a.begin("B", now)
	if a.begin("C", now) != nil {
		t.Fatal("discarded active login")
	}
	a.finish(b, false, now)
	c := a.begin("C", now)
	if c == nil || a.entries["A"] != current || len(a.entries) != 2 {
		t.Fatal("failed to evict idle record")
	}
	a.finish(current, false, now)
	a.finish(c, false, now)
	a.begin("D", now.Add(loginCooldown))
	if len(a.entries) != 1 || a.idle.Len() != 0 {
		t.Fatal("expired records remained")
	}
}

func TestClientLoginIdentity(t *testing.T) {
	c := file.NewClient("key", false, false)
	c.Id = 42
	check := func(name, password string, want bool) {
		t.Helper()
		user, ok := clientIdentity(c, name, password)
		if ok != want || user.admin || (ok && user.id != c.Id) {
			t.Fatalf("client identity %v %v", user, ok)
		}
	}
	check("user", "key", true)
	check("user", "", false)
	c.WebUserName = "client"
	check("user", "key", false)
	check("client", "", false)
	c.WebPassword = "secret"
	check("client", "secret", true)
	c.Status = false
	check("client", "secret", false)
	c.Status = true
	c.NoDisplay = true
	check("client", "secret", false)
}

func TestLoginAndLogoutReplaceSession(t *testing.T) {
	setupLoginManager(t)
	setAuthConfig(t, "web_username", "admin")
	setAuthConfig(t, "web_password", "secret")
	setAuthConfig(t, "allow_user_login", "false")
	oldBridge := server.Bridge
	server.Bridge = &bridge.Bridge{}
	t.Cleanup(func() { server.Bridge = oldBridge })
	ctx := authContext(t, url.Values{})
	old := ctx.Input.CruSession
	old.Set("clientId", 42)
	ctx.Request.AddCookie(&http.Cookie{Name: "nps_test", Value: old.SessionID()})
	c := new(LoginController)
	c.Init(ctx, "LoginController", "Verify", c)
	if !c.doLogin("admin", "secret") {
		t.Fatal("login failed")
	}
	current := ctx.Input.CruSession
	if current == nil || current.SessionID() == old.SessionID() || current.Get("auth") != true || current.Get("isAdmin") != true || current.Get("clientId") != nil {
		t.Fatal("login did not create a fresh authenticated session")
	}
	p, _ := session.GetProvider("memory")
	t.Cleanup(func() { p.SessionDestroy(current.SessionID()) })
	if old.Get("auth") != nil || old.Get("isAdmin") != nil || p.SessionExist(old.SessionID()) {
		t.Fatal("old session retained permissions")
	}
	req := httptest.NewRequest("GET", "/login/out", nil)
	req.AddCookie(&http.Cookie{Name: "nps_test", Value: current.SessionID()})
	ctx.Request = req
	c.Out()
	if p.SessionExist(current.SessionID()) || current.Get("auth") != nil || current.Get("isAdmin") != nil {
		t.Fatal("logout retained privileges")
	}
}

func TestConcurrentBlankWebCredentials(t *testing.T) {
	setupLoginManager(t)
	setAuthConfig(t, "web_username", "admin")
	setAuthConfig(t, "web_password", "")
	setAuthConfig(t, "allow_user_login", "false")
	oldBridge := server.Bridge
	server.Bridge = &bridge.Bridge{}
	t.Cleanup(func() { server.Bridge = oldBridge })
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 64; i++ {
		ctx := authContext(t, url.Values{})
		c := new(LoginController)
		c.Init(ctx, "LoginController", "Verify", c)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if c.doLogin("admin", "") || c.GetSession("auth") == true || c.GetSession("isAdmin") == true {
				t.Error("blank credentials authenticated")
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(ipRecord.entries) != 1 {
		t.Fatal("login counter was not shared per IP")
	}
	for _, r := range ipRecord.entries {
		if r.failures != maxLoginFailures || r.pending != 0 {
			t.Errorf("login failures=%d pending=%d", r.failures, r.pending)
		}
	}
	server.Bridge.Register.Range(func(_, _ interface{}) bool { t.Error("registered unauthenticated IP"); return false })
}
