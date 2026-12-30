package controllers

import (
	"crypto/subtle"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server"
	"github.com/astaxie/beego"
)

type LoginController struct {
	beego.Controller
}

func (self *LoginController) Index() {
	self.Data["web_base_url"] = beego.AppConfig.String("web_base_url")
	self.Data["register_allow"], _ = beego.AppConfig.Bool("allow_user_register")
	self.TplName = "login/index.html"
}

func (self *LoginController) Verify() {
	username := self.GetString("username")
	password := self.GetString("password")
	if self.doLogin(username, password) {
		self.Data["json"] = map[string]interface{}{"status": 1, "msg": "login success"}
	} else {
		self.Data["json"] = map[string]interface{}{"status": 0, "msg": "username or password incorrect"}
	}
	self.ServeJSON()
}

func hasWebCredentials(username, password string) bool {
	return strings.TrimSpace(username) != "" && strings.TrimSpace(password) != ""
}

type webIdentity struct {
	admin bool
	id    int
	name  string
}

func authenticateWeb(username, password string) (webIdentity, bool) {
	if !hasWebCredentials(username, password) {
		return webIdentity{}, false
	}
	if username == beego.AppConfig.String("web_username") && samePassword(password, beego.AppConfig.String("web_password")) {
		return webIdentity{admin: true}, true
	}
	if enabled, err := beego.AppConfig.Bool("allow_user_login"); err != nil || !enabled {
		return webIdentity{}, false
	}
	var user webIdentity
	var authenticated bool
	file.GetDb().JsonDb.Clients.Range(func(_, value interface{}) bool {
		user, authenticated = clientIdentity(value.(*file.Client), username, password)
		return !authenticated
	})
	return user, authenticated
}

func samePassword(provided, expected string) bool {
	return subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) == 1
}

func clientIdentity(v *file.Client, username, password string) (webIdentity, bool) {
	v.RLock()
	defer v.RUnlock()
	if !v.Status || v.NoDisplay {
		return webIdentity{}, false
	}
	name, secret := v.WebUserName, v.WebPassword
	if name == "" && secret == "" {
		name, secret = "user", v.VerifyKey
	}
	if username != name || !hasWebCredentials(name, secret) || !samePassword(password, secret) {
		return webIdentity{}, false
	}
	return webIdentity{id: v.Id, name: v.WebUserName}, true
}

// Create a new session store for the authenticated identity. Concurrent
// requests using the previous cookie must not see its new permissions.
func (self *LoginController) startLoginSession() bool {
	manager := beego.GlobalSessions
	if manager == nil {
		return false
	}
	ctx := self.Ctx
	if ctx.Input.CruSession != nil {
		self.DestroySession()
		self.CruSession = nil
	}
	// Start without accepting an ID from the old request.
	req := &http.Request{Header: make(http.Header), URL: &url.URL{}, TLS: ctx.Request.TLS}
	store, err := manager.SessionStart(ctx.ResponseWriter, req)
	if err != nil || store == nil {
		return false
	}
	ctx.Input.CruSession, self.CruSession = store, store
	return true
}

func (self *LoginController) doLogin(username, password string) (ok bool) {
	ip, _, err := net.SplitHostPort(self.Ctx.Request.RemoteAddr)
	if err != nil {
		ip = self.Ctx.Request.RemoteAddr
	}
	attempt := ipRecord.begin(ip, time.Now())
	if attempt == nil {
		return false
	}
	defer func() { ipRecord.finish(attempt, ok, time.Now()) }()
	user, valid := authenticateWeb(username, password)
	if !valid || !self.startLoginSession() {
		return false
	}
	self.SetSession("isAdmin", user.admin)
	if user.admin {
		server.Bridge.Register.Store(common.GetIpByAddr(self.Ctx.Input.IP()), time.Now().Add(2*time.Hour))
	} else {
		self.SetSession("clientId", user.id)
		self.SetSession("username", user.name)
	}
	self.SetSession("auth", true)
	return true
}

func (self *LoginController) Register() {
	if self.Ctx.Request.Method == "GET" {
		self.Data["web_base_url"] = beego.AppConfig.String("web_base_url")
		self.TplName = "login/register.html"
	} else {
		if b, err := beego.AppConfig.Bool("allow_user_register"); err != nil || !b {
			self.Data["json"] = map[string]interface{}{"status": 0, "msg": "register is not allow"}
			self.ServeJSON()
			return
		}
		username, password := self.GetString("username"), self.GetString("password")
		if !hasWebCredentials(username, password) || username == beego.AppConfig.String("web_username") {
			self.Data["json"] = map[string]interface{}{"status": 0, "msg": "please check your input"}
			self.ServeJSON()
			return
		}
		t := &file.Client{
			Id:          int(file.GetDb().JsonDb.GetClientId()),
			Status:      true,
			Cnf:         &file.Config{},
			WebUserName: username,
			WebPassword: password,
			Flow:        &file.Flow{},
		}
		if err := file.GetDb().NewClient(t); err != nil {
			self.Data["json"] = map[string]interface{}{"status": 0, "msg": err.Error()}
		} else {
			self.Data["json"] = map[string]interface{}{"status": 1, "msg": "register success"}
		}
		self.ServeJSON()
	}
}

func (self *LoginController) Out() {
	if self.Ctx.Input.CruSession != nil {
		self.DestroySession()
		self.CruSession = nil
	}
	self.Redirect(beego.AppConfig.String("web_base_url")+"/login/index", 302)
}
