package controllers

import (
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server"
	"github.com/astaxie/beego"
)

type ClientController struct {
	BaseController
}

func (s *ClientController) List() {
	if s.Ctx.Request.Method == "GET" {
		s.Data["menu"] = "client"
		s.SetInfo("client")
		s.display("client/list")
		return
	}
	start, length := s.GetAjaxParams()
	list, cnt := server.GetClientList(start, length, s.getEscapeString("search"), s.getEscapeString("sort"), s.getEscapeString("order"), s.clientID)
	cmd := make(map[string]interface{})
	ip := s.Ctx.Request.Host
	cmd["ip"] = common.GetIpByAddr(ip)
	cmd["bridgeType"] = beego.AppConfig.String("bridge_type")
	cmd["bridgePort"] = server.Bridge.TunnelPort
	s.AjaxTable(list, cnt, cnt, cmd)
}

// 添加客户端
func (s *ClientController) Add() {
	if s.Ctx.Request.Method == "GET" {
		s.Data["menu"] = "client"
		s.SetInfo("add client")
		s.display()
	} else {
		t := s.clientFromForm()
		if err := file.GetDb().NewClient(t); err != nil {
			s.AjaxErr(err.Error())
		}
		s.AjaxOk("add success")
	}
}

func (s *ClientController) clientFromForm() *file.Client {
	return &file.Client{
		VerifyKey: s.getEscapeString("vkey"),
		Status:    true,
		Remark:    s.getEscapeString("remark"),
		Cnf: &file.Config{
			U:        s.getEscapeString("u"),
			P:        s.getEscapeString("p"),
			Compress: common.GetBoolByStr(s.getEscapeString("compress")),
			Crypt:    s.GetBoolNoErr("crypt"),
		},
		ConfigConnAllow: s.GetBoolNoErr("config_conn_allow"),
		RateLimit:       s.GetIntNoErr("rate_limit"),
		MaxConn:         s.GetIntNoErr("max_conn"),
		WebUserName:     s.getEscapeString("web_username"),
		WebPassword:     s.getEscapeString("web_password"),
		MaxTunnelNum:    s.GetIntNoErr("max_tunnel"),
		Flow:            &file.Flow{FlowLimit: int64(s.GetIntNoErr("flow_limit"))},
	}
}

func (s *ClientController) GetClient() {
	if s.Ctx.Request.Method == "POST" {
		id := s.GetIntNoErr("id")
		data := make(map[string]interface{})
		if c, err := file.GetDb().GetClient(id); err != nil {
			data["code"] = 0
		} else {
			data["code"] = 1
			data["data"] = c
		}
		s.Data["json"] = data
		s.ServeJSON()
	}
}

// 修改客户端
func (s *ClientController) Edit() {
	id := s.GetIntNoErr("id")
	if s.Ctx.Request.Method == "GET" {
		s.Data["menu"] = "client"
		if c, err := file.GetDb().GetClient(id); err != nil {
			s.error()
		} else {
			s.Data["c"] = c
		}
		s.SetInfo("edit client")
		s.display()
	} else {
		next := s.clientFromForm()
		allowRename, _ := beego.AppConfig.Bool("allow_user_change_username")
		if (s.admin || allowRename) && next.WebUserName != "" && next.WebUserName == beego.AppConfig.String("web_username") {
			s.AjaxErr("web login username duplicate, please reset")
			return
		}
		if err := file.GetDb().EditClient(id, next, s.admin, allowRename); err != nil {
			s.AjaxErr(err.Error())
			return
		}
		s.AjaxOk("save success")
	}
}

// 更改状态
func (s *ClientController) ChangeStatus() {
	id := s.GetIntNoErr("id")
	enabled := s.GetBoolNoErr("status")
	err := file.GetDb().SetClientStatus(id, enabled)
	if !enabled {
		server.DelClientConnect(id)
	}
	if err != nil {
		s.AjaxErr(err.Error())
		return
	}
	s.AjaxOk("modified success")
}

// 删除客户端
func (s *ClientController) Del() {
	id := s.GetIntNoErr("id")
	if err := file.GetDb().DelClient(id); err != nil {
		s.AjaxErr("delete error")
	}
	server.DelTunnelAndHostByClientId(id, false)
	server.DelClientConnect(id)
	s.AjaxOk("delete success")
}
