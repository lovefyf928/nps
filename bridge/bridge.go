package bridge

import (
	"ehang.io/nps-mux"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/crypt"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/lib/version"
	"ehang.io/nps/server/connection"
	"ehang.io/nps/server/tool"
	"github.com/astaxie/beego"
	"github.com/astaxie/beego/logs"
)

type Client struct {
	mu        sync.RWMutex
	tunnel    *nps_mux.Mux
	signal    *conn.Conn
	file      *nps_mux.Mux
	Version   string
	retryTime int // it will be add 1 when ping not ok until to 3 will close the client
}

func NewClient(t, f *nps_mux.Mux, s *conn.Conn, vs string) *Client {
	return &Client{
		signal:  s,
		tunnel:  t,
		file:    f,
		Version: vs,
	}
}

func (c *Client) ClientVersion() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Version
}

type Bridge struct {
	clientsMu  sync.Mutex // serialize reconnects and removal, never held for I/O
	TunnelPort int        //通信隧道端口
	Client     sync.Map
	Register   sync.Map
	tunnelType string //bridge type kcp or tcp
	// StartTask reports whether the listener was bound before acknowledging
	// configuration. OpenTask remains available to older bridge integrations.
	StartTask      func(*file.Tunnel) error
	OpenTask       chan *file.Tunnel
	CloseTask      chan *file.Tunnel
	CloseClient    chan int
	SecretChan     chan *conn.Secret
	ipVerify       bool
	runList        *sync.Map //map[int]interface{}
	disconnectTime int
}

func NewTunnel(tunnelPort int, tunnelType string, ipVerify bool, runList *sync.Map, disconnectTime int) *Bridge {
	return &Bridge{
		TunnelPort:     tunnelPort,
		tunnelType:     tunnelType,
		OpenTask:       make(chan *file.Tunnel),
		CloseTask:      make(chan *file.Tunnel),
		CloseClient:    make(chan int),
		SecretChan:     make(chan *conn.Secret),
		ipVerify:       ipVerify,
		runList:        runList,
		disconnectTime: disconnectTime,
	}
}

func (s *Bridge) StartTunnel() error {
	go s.ping()
	if s.tunnelType == "kcp" {
		logs.Info("server start, the bridge type is %s, the bridge port is %d", s.tunnelType, s.TunnelPort)
		return conn.NewKcpListenerAndProcess(beego.AppConfig.String("bridge_ip")+":"+beego.AppConfig.String("bridge_port"), func(c net.Conn) {
			s.cliProcess(conn.NewConn(c))
		})
	} else {
		listener, err := connection.GetBridgeListener(s.tunnelType)
		if err != nil {
			logs.Error(err)
			os.Exit(0)
			return err
		}
		conn.Accept(listener, func(c net.Conn) {
			s.cliProcess(conn.NewConn(c))
		})
	}
	return nil
}

// get health information form client
func (s *Bridge) GetHealthFromClient(id int, c *conn.Conn) {
	for {
		info, online, err := c.GetHealthInfo()
		if err != nil {
			break
		}
		db := file.GetDb().JsonDb
		db.Tasks.Range(func(_, value interface{}) bool {
			t := value.(*file.Tunnel)
			if t.Client.Id == id && t.Mode == "tcp" {
				t.Lock()
				t.Target.SetHealth(&t.Health, info, online)
				t.Unlock()
			}
			return true
		})
		db.Hosts.Range(func(_, value interface{}) bool {
			h := value.(*file.Host)
			if h.Client.Id == id {
				h.Target.SetHealth(&h.Health, info, online)
			}
			return true
		})
	}
	s.delClient(id, c)
}

func (s *Bridge) cliProcess(c *conn.Conn) {
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	//read test flag
	if _, err := c.GetShortContent(3); err != nil {
		logs.Info("The client %s connect error", c.Conn.RemoteAddr(), err.Error())
		c.Close()
		return
	}
	//version check
	if b, err := c.GetShortLenContent(); err != nil || string(b) != version.GetVersion() {
		logs.Info("The client %s version does not match", c.Conn.RemoteAddr())
		c.Close()
		return
	}
	//version get
	var vs []byte
	var err error
	if vs, err = c.GetShortLenContent(); err != nil {
		logs.Info("get client %s version error", err.Error())
		c.Close()
		return
	}
	//write server version to client
	c.Write([]byte(crypt.Md5(version.GetVersion())))
	c.SetReadDeadlineBySecond(5)
	var buf []byte
	//get vKey from client
	if buf, err = c.GetShortContent(32); err != nil {
		c.Close()
		return
	}
	//verify
	id, err := file.GetDb().GetIdByVerifyKey(string(buf), c.Conn.RemoteAddr().String())
	if err != nil {
		logs.Info("Current client connection validation error, close this client:", c.Conn.RemoteAddr())
		_, _ = c.Write([]byte(common.VERIFY_EER))
		c.Close()
		return
	}
	if _, err = c.Write([]byte(common.VERIFY_SUCCESS)); err != nil {
		c.Close()
		return
	}
	flag, err := c.ReadFlag()
	if err != nil {
		c.Close()
		return
	}
	_ = c.SetDeadline(time.Time{})
	s.typeDeal(flag, c, id, string(vs))
	return
}

func (s *Bridge) DelClient(id int) {
	s.delClient(id, nil)
}

func (s *Bridge) delClient(id int, expected *conn.Conn) {
	s.clientsMu.Lock()
	v, ok := s.Client.Load(id)
	if !ok {
		s.clientsMu.Unlock()
		return
	}
	client := v.(*Client)
	client.mu.RLock()
	signal := client.signal
	client.mu.RUnlock()
	// A health reader from the previous connection must not tear down a
	// replacement that has already been registered.
	if expected != nil && signal != expected {
		s.clientsMu.Unlock()
		return
	}
	s.Client.Delete(id)
	s.clientsMu.Unlock()
	if signal != nil {
		signal.Close()
	}
	if c, err := file.GetDb().GetClient(id); err == nil && !c.NoDisplay {
		s.CloseClient <- c.Id
	}
}

func (s *Bridge) attach(id int, next *Client) {
	s.clientsMu.Lock()
	v, loaded := s.Client.LoadOrStore(id, next)
	var previous *conn.Conn
	if loaded {
		c := v.(*Client)
		c.mu.Lock()
		switch {
		case next.signal != nil:
			previous, c.signal = c.signal, next.signal
			c.Version = next.Version
		case next.tunnel != nil:
			c.tunnel = next.tunnel
		case next.file != nil:
			c.file = next.file
		}
		c.retryTime = 0
		c.mu.Unlock()
	}
	s.clientsMu.Unlock()
	if previous != nil {
		previous.WriteClose()
	}
}

// use different
func (s *Bridge) typeDeal(typeVal string, c *conn.Conn, id int, vs string) {
	isPub := file.GetDb().IsPubClient(id)
	switch typeVal {
	case common.WORK_MAIN:
		if isPub {
			c.Close()
			return
		}
		tcpConn, ok := c.Conn.(*net.TCPConn)
		if ok {
			// add tcp keep alive option for signal connection
			_ = tcpConn.SetKeepAlive(true)
			_ = tcpConn.SetKeepAlivePeriod(5 * time.Second)
		}
		//the vKey connect by another ,close the client of before
		s.attach(id, NewClient(nil, nil, c, vs))
		go s.GetHealthFromClient(id, c)
		logs.Info("clientId %d connection succeeded, address:%s ", id, c.Conn.RemoteAddr())
	case common.WORK_CHAN:
		muxConn := nps_mux.NewMux(c.Conn, s.tunnelType, s.disconnectTime)
		s.attach(id, NewClient(muxConn, nil, nil, vs))
	case common.WORK_CONFIG:
		client, err := file.GetDb().GetClient(id)
		if err != nil {
			c.Close()
			return
		}
		client.RLock()
		allowed := isPub || client.ConfigConnAllow
		client.RUnlock()
		if !allowed {
			c.Close()
			return
		}
		if err := binary.Write(c, binary.LittleEndian, isPub); err != nil {
			c.Close()
			return
		}
		go s.getConfig(c, isPub, client)
		return
	case common.WORK_REGISTER:
		go s.register(c)
	case common.WORK_SECRET:
		if b, err := c.GetShortContent(32); err == nil {
			s.SecretChan <- conn.NewSecret(string(b), c)
		} else {
			c.Close()
			logs.Error("secret error, failed to match the key successfully")
		}
	case common.WORK_FILE:
		muxConn := nps_mux.NewMux(c.Conn, s.tunnelType, s.disconnectTime)
		s.attach(id, NewClient(nil, muxConn, nil, vs))
	case common.WORK_P2P:
		defer c.Close()
		//read md5 secret
		if b, err := c.GetShortContent(32); err != nil {
			logs.Error("p2p error,", err.Error())
		} else if t := file.GetDb().GetTaskByMd5Password(string(b)); t == nil || t.Mode != "p2p" || !t.Enabled() {
			logs.Error("p2p error, failed to match the key successfully")
		} else {
			if v, ok := s.Client.Load(t.Client.Id); !ok {
				return
			} else {
				//向密钥对应的客户端发送与服务端udp建立连接信息，地址，密钥
				client := v.(*Client)
				client.mu.RLock()
				signal := client.signal
				client.mu.RUnlock()
				if signal == nil {
					c.Close()
					return
				}
				signal.Write([]byte(common.NEW_UDP_CONN))
				svrAddr := beego.AppConfig.String("p2p_ip") + ":" + beego.AppConfig.String("p2p_port")
				if err != nil {
					logs.Warn("get local udp addr error")
					return
				}
				signal.WriteLenContent([]byte(svrAddr))
				signal.WriteLenContent(b)
				//向该请求者发送建立连接请求,服务器地址
				c.WriteLenContent([]byte(svrAddr))
			}
		}
	default:
		c.Close()
		return
	}
	c.SetAlive(s.tunnelType)
	return
}

// register ip
func (s *Bridge) register(c *conn.Conn) {
	defer c.Close()
	var hour int32
	if err := binary.Read(c, binary.LittleEndian, &hour); err == nil {
		s.Register.Store(common.GetIpByAddr(c.Conn.RemoteAddr().String()), time.Now().Add(time.Hour*time.Duration(hour)))
	}
}

// CheckHTTPAccess applies the same client and address checks on a cache hit
// as a new link, without opening an otherwise unused tunnel.
func (s *Bridge) CheckHTTPAccess(clientID int, addr string) error {
	_, err := s.tunnelFor(clientID, addr, false)
	return err
}

func (s *Bridge) tunnelFor(clientID int, addr string, fileMode bool) (*nps_mux.Mux, error) {
	v, ok := s.Client.Load(clientID)
	if !ok {
		return nil, fmt.Errorf("the client %d is not connect", clientID)
	}
	if s.ipVerify {
		ip := common.GetIpByAddr(addr)
		if value, ok := s.Register.Load(ip); !ok {
			return nil, fmt.Errorf("The ip %s is not in the validation list", ip)
		} else if !value.(time.Time).After(time.Now()) {
			return nil, fmt.Errorf("The validity of the ip %s has expired", ip)
		}
	}
	client := v.(*Client)
	client.mu.RLock()
	tunnel := client.tunnel
	if fileMode {
		tunnel = client.file
	}
	client.mu.RUnlock()
	if tunnel == nil {
		return nil, errors.New("the client connect error")
	}
	return tunnel, nil
}

func (s *Bridge) SendLinkInfo(clientId int, link *conn.Link, t *file.Tunnel) (target net.Conn, err error) {
	//if the proxy type is local
	if link.LocalProxy {
		target, err = net.Dial("tcp", link.Host)
		return
	}
	tunnel, err := s.tunnelFor(clientId, link.RemoteAddr, t != nil && t.Mode == "file")
	if err != nil {
		return nil, err
	}
	if target, err = tunnel.NewConn(); err != nil {
		return
	}
	if t != nil && t.Mode == "file" {
		//TODO if t.mode is file ,not use crypt or compress
		link.Crypt = false
		link.Compress = false
		return
	}
	if _, err = conn.NewConn(target).SendInfo(link, ""); err != nil {
		target.Close()
		logs.Info("new connect error ,the target %s refuse to connect", link.Host)
		return
	}
	return
}

func (s *Bridge) ping() {
	ticker := time.NewTicker(time.Second * 5)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			arr := make([]int, 0)
			s.Client.Range(func(key, value interface{}) bool {
				v := value.(*Client)
				v.mu.Lock()
				defer v.mu.Unlock()
				if v.tunnel == nil || v.signal == nil {
					v.retryTime += 1
					if v.retryTime >= 3 {
						arr = append(arr, key.(int))
					}
					return true
				}
				if v.tunnel.IsClosed() {
					arr = append(arr, key.(int))
				}
				return true
			})
			for _, v := range arr {
				logs.Info("the client %d closed", v)
				s.DelClient(v)
			}
		}
	}
}

// get config and add task from client config
func (s *Bridge) getConfig(c *conn.Conn, isPub bool, client *file.Client) {
	defer c.Close()
	var fail bool
	var temporary bool
loop:
	for {
		_ = c.SetDeadline(time.Now().Add(60 * time.Second))
		flag, err := c.ReadFlag()
		if err != nil {
			break
		}
		if isPub && !temporary && (flag == common.NEW_HOST || flag == common.NEW_TASK) {
			c.WriteAddFail()
			break
		}
		switch flag {
		case common.WORK_STATUS:
			if b, err := c.GetShortContent(32); err != nil {
				break loop
			} else {
				var str strings.Builder
				id, err := file.GetDb().GetClientIdByVkey(string(b))
				if err != nil {
					break loop
				}
				file.GetDb().JsonDb.Hosts.Range(func(key, value interface{}) bool {
					v := value.(*file.Host)
					if v.Client.Id == id {
						str.WriteString(v.Remark)
						str.WriteString(common.CONN_DATA_SEQ)
					}
					return true
				})
				file.GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
					v := value.(*file.Tunnel)
					if _, ok := s.runList.Load(v.Id); ok && v.Client.Id == id {
						str.WriteString(v.Remark)
						str.WriteString(common.CONN_DATA_SEQ)
					}
					return true
				})
				_ = c.WriteLenContent([]byte(str.String()))
				break loop
			}
		case common.NEW_CONF:
			if !isPub || temporary {
				fail = true
				c.WriteAddFail()
				break loop
			}
			next, err := c.GetConfigInfo()
			if err != nil || file.GetDb().NewClient(next) != nil {
				c.WriteAddFail()
				break loop
			}
			client, temporary = next, true
			s.attach(client.Id, NewClient(nil, nil, nil, ""))
			client.RLock()
			key := client.VerifyKey
			client.RUnlock()
			if err := c.WriteAddOk(); err != nil {
				fail = true
				break loop
			}
			if _, err := c.Write([]byte(key)); err != nil {
				fail = true
				break loop
			}
		case common.NEW_HOST:
			h, err := c.GetHostInfo()
			if err != nil {
				fail = true
				c.WriteAddFail()
				break loop
			}
			h.Client = client
			if h.Location == "" {
				h.Location = "/"
			}
			if !client.HasHost(h) {
				if err := file.GetDb().NewHost(h); err != nil {
					fail = true
					c.WriteAddFail()
					break loop
				}
			}
			if err := c.WriteAddOk(); err != nil {
				fail = true
				break loop
			}
		case common.NEW_TASK:
			if t, err := c.GetTaskInfo(); err != nil {
				fail = true
				c.WriteAddFail()
				break loop
			} else {
				ports := common.GetPorts(t.Ports)
				targets := common.GetPorts(t.Target.TargetStr)
				if t.Mode == "secret" || t.Mode == "p2p" {
					ports = []int{0}
				}
				if len(ports) == 0 || (len(ports) > 1 && len(ports) != len(targets)) {
					fail = true
					c.WriteAddFail()
					break loop
				}
				for i := 0; i < len(ports); i++ {
					tl := new(file.Tunnel)
					tl.Mode = t.Mode
					tl.Port = ports[i]
					tl.ServerIp = t.ServerIp
					if len(ports) == 1 {
						tl.Target = t.Target
						tl.Remark = t.Remark
					} else {
						tl.Remark = t.Remark + "_" + strconv.Itoa(tl.Port)
						tl.Target = new(file.Target)
						if t.TargetAddr != "" {
							tl.Target.TargetStr = t.TargetAddr + ":" + strconv.Itoa(targets[i])
						} else {
							tl.Target.TargetStr = strconv.Itoa(targets[i])
						}
					}
					tl.Id = int(file.GetDb().JsonDb.GetTaskId())
					tl.Status = true
					tl.Flow = new(file.Flow)
					tl.NoStore = true
					tl.Client = client
					tl.Password = t.Password
					tl.LocalPath = t.LocalPath
					tl.StripPre = t.StripPre
					tl.MultiAccount = t.MultiAccount
					if !client.HasTunnel(tl) {
						if err := s.registerTask(file.GetDb(), tl); err != nil {
							logs.Notice("Add task error: %v", err)
							fail = true
							c.WriteAddFail()
							break loop
						}
					}
					if err := c.WriteAddOk(); err != nil {
						fail = true
						break loop
					}
				}
			}
		default:
			fail = true
			c.WriteAddFail()
			break loop
		}
	}
	if fail && temporary {
		s.DelClient(client.Id)
	}
}

func (s *Bridge) registerTask(db *file.DbUtils, t *file.Tunnel) error {
	if s.StartTask == nil && !tool.TestServerPort(t.Port, t.Mode) {
		return errors.New("port unavailable")
	}
	if err := db.NewTask(t); err != nil {
		return err
	}
	if s.StartTask == nil {
		s.OpenTask <- t
		return nil
	}
	if err := s.StartTask(t); err != nil {
		// Failed registrations must not look like an existing task on retry.
		_ = db.DelTask(t.Id)
		return err
	}
	return nil
}
