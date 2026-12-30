package controllers

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/crypt"
	"ehang.io/nps/server"
	"github.com/astaxie/beego"
	"github.com/astaxie/beego/context"
	"github.com/astaxie/beego/session"
)

func setAuthConfig(t *testing.T, key, value string) {
	t.Helper()
	old := beego.AppConfig.String(key)
	if err := beego.AppConfig.Set(key, value); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { beego.AppConfig.Set(key, old) })
}

func authContext(t *testing.T, form url.Values) *context.Context {
	t.Helper()
	method := http.MethodPost
	if form == nil {
		method = http.MethodGet
	}
	req := httptest.NewRequest(method, "/", nil)
	req.Form = form
	ctx := context.NewContext()
	ctx.Reset(httptest.NewRecorder(), req)
	provider, err := session.GetProvider("memory")
	if err != nil {
		t.Fatal(err)
	}
	ctx.Input.CruSession, err = provider.SessionRead(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { provider.SessionDestroy(t.Name()) })
	return ctx
}

func TestWebLogin(t *testing.T) {
	setupLoginManager(t)
	old := server.Bridge
	server.Bridge = &bridge.Bridge{}
	t.Cleanup(func() { server.Bridge = old })
	setAuthConfig(t, "allow_user_login", "false")

	for _, tc := range []struct {
		name, username, password string
		form                     url.Values
		wantLogin                bool
	}{
		{"login page", "", "", nil, false},
		{"missing fields", "", "", url.Values{}, false},
		{"empty password", "admin", "", url.Values{"username": {"admin"}, "password": {""}}, false},
		{"blank password", "admin", " \t", url.Values{"username": {"admin"}, "password": {" \t"}}, false},
		{"empty username", "", "secret", url.Values{"password": {"secret"}}, false},
		{"wrong password", "admin", "secret", url.Values{"username": {"admin"}, "password": {"wrong"}}, false},
		{"no normalization", "admin", "secret", url.Values{"username": {"admin"}, "password": {" secret "}}, false},
		{"valid login", "admin", "secret", url.Values{"username": {"admin"}, "password": {"secret"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setAuthConfig(t, "web_username", tc.username)
			setAuthConfig(t, "web_password", tc.password)
			ctx := authContext(t, tc.form)
			ip := ctx.Input.IP()
			t.Cleanup(func() {
				if stored := ctx.Input.CruSession; stored != nil {
					p, _ := session.GetProvider("memory")
					p.SessionDestroy(stored.SessionID())
				}
				server.Bridge.Register.Delete(ip)
			})
			c := new(LoginController)
			c.Init(ctx, "LoginController", "Verify", c)
			if tc.form == nil {
				c.Index()
				if ctx.ResponseWriter.Started || c.TplName != "login/index.html" {
					t.Error("expected the login page without a redirect")
				}
			} else {
				c.Verify()
				if (c.Data["json"].(map[string]interface{})["status"] == 1) != tc.wantLogin {
					t.Errorf("unexpected login response: %v", c.Data["json"])
				}
			}
			_, registered := server.Bridge.Register.Load(ip)
			if (c.GetSession("auth") == true) != tc.wantLogin ||
				(c.GetSession("isAdmin") == true) != tc.wantLogin || registered != tc.wantLogin {
				t.Errorf("auth = %v, admin = %v, registered = %v, want %v",
					c.GetSession("auth"), c.GetSession("isAdmin"), registered, tc.wantLogin)
			}
		})
	}
}

func TestAPIAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name, configured, supplied string
		offset                     int64
		wantAdmin                  bool
	}{
		{"disabled", "", "", 0, false},
		{"blank key", " \t", " \t", 0, false},
		{"wrong key", "configured", "wrong", 0, false},
		{"expired", "configured", "configured", -60, false},
		{"valid", "configured", "configured", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setAuthConfig(t, "auth_key", tc.configured)
			ts := strconv.FormatInt(time.Now().Unix()+tc.offset, 10)
			ctx := authContext(t, url.Values{
				"timestamp": {ts},
				"auth_key":  {crypt.Md5(tc.supplied + ts)},
			})
			c := new(BaseController)
			c.Init(ctx, "IndexController", "Index", c)
			c.Prepare()
			if c.admin != tc.wantAdmin || (c.Data["isAdmin"] == true) != tc.wantAdmin {
				t.Errorf("request admin = %v, want %v", c.admin, tc.wantAdmin)
			}
			if c.GetSession("isAdmin") != nil || c.GetSession("auth") != nil {
				t.Error("API authentication changed browser session")
			}
			if tc.wantAdmin {
				if ctx.ResponseWriter.Started {
					t.Error("valid API request was rejected")
				}
			} else if ctx.ResponseWriter.Status != http.StatusFound || ctx.ResponseWriter.Header().Get("Location") != "/login/index" {
				t.Error("expected redirect to login")
			}
		})
	}
}

func TestAPIRequestPreservesClientRole(t *testing.T) {
	setAuthConfig(t, "auth_key", "configured")
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	ctx := authContext(t, url.Values{"timestamp": {ts}, "auth_key": {crypt.Md5("configured" + ts)}})
	c := new(BaseController)
	c.Init(ctx, "ClientController", "List", c)
	c.SetSession("auth", true)
	c.SetSession("isAdmin", false)
	c.SetSession("clientId", 7)
	c.Prepare()
	if !c.admin || c.clientID != 0 || c.GetSession("isAdmin") != false || c.GetSession("clientId") != 7 {
		t.Fatal("API permissions must be confined to the current request")
	}
	next := authContext(t, nil)
	next.Input.CruSession = ctx.Input.CruSession
	browser := new(BaseController)
	browser.Init(next, "ClientController", "List", browser)
	browser.Prepare()
	if browser.admin || browser.clientID != 7 || next.Input.Query("client_id") != "7" {
		t.Fatal("the next browser request should keep its original client scope")
	}
}

func TestSessionRequiresExplicitRoleAndClientID(t *testing.T) {
	for _, role := range []interface{}{nil, "unknown", false} {
		ctx := authContext(t, nil)
		c := new(BaseController)
		c.Init(ctx, "ClientController", "List", c)
		c.SetSession("auth", true)
		c.SetSession("isAdmin", role)
		c.Prepare()
		if c.admin || ctx.ResponseWriter.Status != http.StatusFound {
			t.Errorf("incomplete session with role %v should require login", role)
		}
	}
}

func TestClientSessionWithDisabledAPI(t *testing.T) {
	setAuthConfig(t, "auth_key", "")
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	ctx := authContext(t, url.Values{"timestamp": {ts}, "auth_key": {crypt.Md5(ts)}})
	c := new(BaseController)
	c.Init(ctx, "ClientController", "List", c)
	c.SetSession("auth", true)
	c.SetSession("isAdmin", false)
	c.SetSession("clientId", 7)
	c.Prepare()
	if ctx.ResponseWriter.Started || c.GetSession("isAdmin") != false || ctx.Input.Query("client_id") != "7" {
		t.Error("expected the existing session to retain its client scope")
	}
}

func TestGetAuthKey(t *testing.T) {
	for _, tc := range []struct {
		name, key, cryptKey string
		wantSuccess         bool
	}{
		{"disabled", "", "0123456789abcdef", false},
		{"blank key", " \t", "0123456789abcdef", false},
		{"blank wrapping key", "configured", "                ", false},
		{"valid", "configured", "0123456789abcdef", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setAuthConfig(t, "auth_key", tc.key)
			setAuthConfig(t, "auth_crypt_key", tc.cryptKey)
			c := new(AuthController)
			c.Init(authContext(t, url.Values{}), "AuthController", "GetAuthKey", c)
			c.GetAuthKey()
			result := c.Data["json"].(map[string]interface{})
			_, returned := result["crypt_auth_key"]
			if (result["status"] == 1) != tc.wantSuccess || returned != tc.wantSuccess {
				t.Errorf("status = %v, key returned = %v, want success = %v", result["status"], returned, tc.wantSuccess)
			}
		})
	}
}
