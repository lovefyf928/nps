package proxy

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server/connection"
	"github.com/astaxie/beego"
	"github.com/astaxie/beego/logs"
)

type TunnelModeServer struct {
	tcpTask
	process process
}

// tcp|http|host
func NewTunnelModeServer(process process, bridge NetBridge, task *file.Tunnel) *TunnelModeServer {
	s := new(TunnelModeServer)
	s.bridge = bridge
	s.process = process
	s.task = task
	return s
}

// 开始
func (s *TunnelModeServer) Start() error { return runTask(s) }

func (s *TunnelModeServer) prepare() (func() error, error) {
	return s.bind(func(c net.Conn) {
		if err := s.CheckFlowAndConnNum(s.task.Client); err != nil {
			logs.Warn("client id %d, task id %d,error %s, when tcp connection", s.task.Client.Id, s.task.Id, err.Error())
			c.Close()
			return
		}
		if common.TraceEnabled() {
			logs.Trace("new tcp connection,local port %d,client %d,remote address %s", s.task.Port, s.task.Client.Id, c.RemoteAddr())
		}
		defer s.task.Client.AddConn()
		s.process(conn.NewConn(c), s)
	})
}

// web管理方式
type WebServer struct {
	BaseServer
}

// 开始
func (s *WebServer) Start() error {
	p, _ := beego.AppConfig.Int("web_port")
	if p == 0 {
		stop := make(chan struct{})
		<-stop
	}
	username, password := beego.AppConfig.String("web_username"), beego.AppConfig.String("web_password")
	switch {
	case strings.TrimSpace(username) == "" || strings.TrimSpace(password) == "":
		logs.Warn("Web administrator login is disabled. Set web_username and web_password in nps.conf.")
	case username == "admin" && password == "123":
		logs.Warn("Replace the legacy example Web administrator password before granting remote access.")
	}
	secure, _ := beego.AppConfig.Bool("web_open_ssl")
	if secure {
		beego.BConfig.Listen.EnableHTTPS = true
	}
	beego.BConfig.WebConfig.Session.SessionOn = true
	beego.BConfig.WebConfig.Session.SessionDisableHTTPOnly = false
	beego.BConfig.WebConfig.Session.SessionEnableSidInURLQuery = false
	beego.SetStaticPath(beego.AppConfig.String("web_base_url")+"/static", filepath.Join(common.GetRunPath(), "web", "static"))
	beego.SetViewsPath(filepath.Join(common.GetRunPath(), "web", "views"))
	err := errors.New("Web management startup failure ")
	var l net.Listener
	if l, err = connection.GetWebManagerListener(); err == nil {
		beego.InitBeforeHTTPRun()
		web := &http.Server{
			Handler:           beego.BeeApp.Handlers,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       90 * time.Second,
		}
		if secure {
			keyPath := beego.AppConfig.String("web_key_file")
			certPath := beego.AppConfig.String("web_cert_file")
			err = web.ServeTLS(l, certPath, keyPath)
		} else {
			err = web.Serve(l)
		}
	} else {
		logs.Error(err)
	}
	return err
}

func (s *WebServer) Close() error {
	return nil
}

// new
func NewWebServer(bridge *bridge.Bridge) *WebServer {
	s := new(WebServer)
	s.bridge = bridge
	return s
}

type process func(c *conn.Conn, s *TunnelModeServer) error

// tcp proxy
func ProcessTunnel(c *conn.Conn, s *TunnelModeServer) error {
	targetAddr, err := s.task.Target.GetRandomTarget()
	if err != nil {
		c.Close()
		logs.Warn("tcp port %d ,client id %d,task id %d connect error %s", s.task.Port, s.task.Client.Id, s.task.Id, err.Error())
		return err
	}
	return s.DealClient(c, s.task.Client, targetAddr, nil, common.CONN_TCP, nil, s.task.Flow, s.task.Target.LocalProxy)
}

// http proxy
func ProcessHttp(c *conn.Conn, s *TunnelModeServer) error {
	_, addr, rb, err, r := c.GetHost()
	if err != nil {
		c.Close()
		logs.Info(err)
		return err
	}
	cfg := s.task.Client.Config()
	if err := s.auth(r, c, cfg.U, cfg.P); err != nil {
		return err
	}
	var ready func()
	if r.Method == http.MethodConnect {
		// A client may have sent stream bytes together with the headers.
		rb = rb[bytes.Index(rb, []byte("\r\n\r\n"))+4:]
		ready = func() { c.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")) }
	}
	return s.DealClient(c, s.task.Client, addr, rb, common.CONN_TCP, ready, s.task.Flow, s.task.Target.LocalProxy)
}
