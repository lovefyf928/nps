package proxy

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
	"github.com/astaxie/beego/logs"
)

type Service interface {
	Start() error
	Close() error
}

// Prepare binds the listener before publishing a task. It can be closed
// immediately, even if the accept loop hasn't been scheduled yet.
func Prepare(s Service) (func() error, error) {
	if task, ok := s.(interface{ prepare() (func() error, error) }); ok {
		return task.prepare()
	}
	return s.Start, nil
}

func runTask(s Service) error {
	run, err := Prepare(s)
	if err != nil {
		return err
	}
	return run()
}

type tcpTask struct {
	BaseServer
	listener net.Listener
	stopped  bool
}

func (s *tcpTask) bind(handle func(net.Conn)) (func() error, error) {
	s.Lock()
	defer s.Unlock()
	if s.stopped || s.listener != nil {
		return nil, errors.New("TCP task already started or stopped")
	}
	addr := s.task.ServerIp + ":" + strconv.Itoa(s.task.Port)
	if net.ParseIP(s.task.ServerIp) != nil {
		addr = net.JoinHostPort(s.task.ServerIp, strconv.Itoa(s.task.Port))
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.listener = l
	return func() error {
		defer s.Close()
		conn.Accept(l, handle)
		return nil
	}, nil
}

func (s *tcpTask) Close() error {
	s.Lock()
	defer s.Unlock()
	s.stopped = true
	if s.listener == nil {
		return nil
	}
	l := s.listener
	s.listener = nil
	return l.Close()
}

type NetBridge interface {
	SendLinkInfo(clientId int, link *conn.Link, t *file.Tunnel) (target net.Conn, err error)
}

// BaseServer struct
type BaseServer struct {
	id           int
	bridge       NetBridge
	task         *file.Tunnel
	errorContent []byte
	sync.Mutex
}

func NewBaseServer(bridge *bridge.Bridge, task *file.Tunnel) *BaseServer {
	return &BaseServer{
		bridge:       bridge,
		task:         task,
		errorContent: nil,
		Mutex:        sync.Mutex{},
	}
}

// add the flow
func (s *BaseServer) FlowAdd(in, out int64) {
	s.task.Flow.Add(in, out)
}

// change the flow
func (s *BaseServer) FlowAddHost(host *file.Host, in, out int64) {
	host.Flow.Add(in, out)
}

// write fail bytes to the connection
func (s *BaseServer) writeConnFail(c net.Conn) {
	c.Write([]byte(common.ConnectionFailBytes))
	c.Write(s.errorContent)
}

// auth check
func (s *BaseServer) auth(r *http.Request, c *conn.Conn, u, p string) error {
	if u != "" && p != "" && !common.CheckAuth(r, u, p) {
		c.Write([]byte(common.UnauthorizedBytes))
		c.Close()
		return errors.New("401 Unauthorized")
	}
	return nil
}

// check flow limit of the client ,and decrease the allow num of client
func (s *BaseServer) CheckFlowAndConnNum(client *file.Client) error {
	flow := client.Flow.Snapshot()
	if flow.FlowLimit > 0 && (flow.FlowLimit<<20) < (flow.ExportFlow+flow.InletFlow) {
		return errors.New("Traffic exceeded")
	}
	if !client.GetConn() {
		return errors.New("Connections exceed the current client limit")
	}
	return nil
}

// create a new connection and start bytes copying
func (s *BaseServer) DealClient(c *conn.Conn, client *file.Client, addr string, rb []byte, tp string, f func(), flow *file.Flow, localProxy bool) error {
	cfg := client.Config()
	link := conn.NewLink(tp, addr, cfg.Crypt, cfg.Compress, c.Conn.RemoteAddr().String(), localProxy)
	if target, err := s.bridge.SendLinkInfo(client.Id, link, s.task); err != nil {
		logs.Warn("get connection from client id %d  error %s", client.Id, err.Error())
		c.Close()
		return err
	} else {
		if f != nil {
			f()
		}
		conn.CopyWaitGroup(target, c.Conn, link.Crypt, link.Compress, client.Rate, flow, true, rb)
	}
	return nil
}
