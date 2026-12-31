package client

import (
	"bytes"
	"context"
	"ehang.io/nps-mux"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/astaxie/beego/logs"
	"github.com/xtaci/kcp-go"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/config"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/crypt"
)

type TRPClient struct {
	svrAddr        string
	bridgeConnType string
	proxyUrl       string
	vKey           string
	p2pAddr        map[string]string
	tunnel         *nps_mux.Mux
	signal         *conn.Conn
	mu             sync.Mutex
	ctx            context.Context
	cancel         context.CancelFunc
	cnf            *config.Config
	disconnectTime int
	once           sync.Once
}

// new client
func NewRPClient(svraddr string, vKey string, bridgeConnType string, proxyUrl string, cnf *config.Config, disconnectTime int) *TRPClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &TRPClient{
		ctx: ctx, cancel: cancel,
		svrAddr:        svraddr,
		p2pAddr:        make(map[string]string, 0),
		vKey:           vKey,
		bridgeConnType: bridgeConnType,
		proxyUrl:       proxyUrl,
		cnf:            cnf,
		disconnectTime: disconnectTime,
		once:           sync.Once{},
	}
}

// Retain the SDK status values for existing callers. A client uses its own
// cancellation context, so closing one client cannot stop another's retries.
var (
	statusMu    sync.Mutex
	NowStatus   int
	CloseClient bool
)

func setStatus(status int, closed bool) {
	statusMu.Lock()
	NowStatus, CloseClient = status, closed
	statusMu.Unlock()
}

func CurrentStatus() int {
	statusMu.Lock()
	defer statusMu.Unlock()
	return NowStatus
}

func (s *TRPClient) Start() {
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	setStatus(0, false)
	s.mu.Unlock()
	var c *conn.Conn
	for {
		var err error
		c, err = NewConn(s.bridgeConnType, s.vKey, s.svrAddr, common.WORK_MAIN, s.proxyUrl)
		if err == nil && c != nil {
			break
		}
		logs.Error("The connection server failed and will be reconnected in five seconds, error", err)
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		c.Close()
		return
	}
	s.signal = c
	setStatus(1, false)
	s.mu.Unlock()
	defer s.Close()
	logs.Info("Successful connection with server %s", s.svrAddr)
	go s.newChan()
	if s.cnf != nil {
		for _, h := range s.cnf.Healths {
			if h.HealthMaxFail > 0 && h.HealthCheckTimeout > 0 && h.HealthCheckInterval > 0 {
				go watchHealth(s.ctx, h, c)
			}
		}
	}
	s.handleMain()
}

// handle main connection
func (s *TRPClient) handleMain() {
	for {
		flags, err := s.signal.ReadFlag()
		if err != nil {
			logs.Error("Accept server data error %s, end this service", err.Error())
			break
		}
		switch flags {
		case common.NEW_UDP_CONN:
			//read server udp addr and password
			if lAddr, err := s.signal.GetShortLenContent(); err != nil {
				logs.Warn(err)
				return
			} else if pwd, err := s.signal.GetShortLenContent(); err == nil {
				var localAddr string
				//The local port remains unchanged for a certain period of time
				if v, ok := s.p2pAddr[crypt.Md5(string(pwd)+strconv.Itoa(int(time.Now().Unix()/100)))]; !ok {
					tmpConn, err := common.GetLocalUdpAddr()
					if err != nil {
						logs.Error(err)
						return
					}
					localAddr = tmpConn.LocalAddr().String()
				} else {
					localAddr = v
				}
				go s.newUdpConn(localAddr, string(lAddr), string(pwd))
			}
		}
	}
}

func (s *TRPClient) newUdpConn(localAddr, rAddr string, md5Password string) {
	var localConn net.PacketConn
	var err error
	var remoteAddress string
	if remoteAddress, localConn, err = handleP2PUdp(s.ctx, localAddr, rAddr, md5Password, common.WORK_P2P_PROVIDER); err != nil {
		logs.Error(err)
		return
	}
	l, err := kcp.ServeConn(nil, 150, 3, localConn)
	if err != nil {
		localConn.Close()
		logs.Error(err)
		return
	}
	defer l.Close()
	stop := context.AfterFunc(s.ctx, func() { _ = l.Close() })
	defer stop()
	logs.Trace("start local p2p udp listen, local address", localConn.LocalAddr().String())
	for {
		udpTunnel, err := l.AcceptKCP()
		if err != nil {
			logs.Error(err)
			return
		}
		if udpTunnel.RemoteAddr().String() == string(remoteAddress) {
			conn.SetUdpSession(udpTunnel)
			logs.Trace("successful connection with client ,address %s", udpTunnel.RemoteAddr().String())
			//read link info from remote
			direct := nps_mux.NewMux(udpTunnel, s.bridgeConnType, s.disconnectTime)
			stopDirect := context.AfterFunc(s.ctx, func() { _ = direct.Close() })
			conn.Accept(direct, s.handleChan)
			stopDirect()
			_ = direct.Close()
			break
		}
		_ = udpTunnel.Close()
	}
}

// pmux tunnel
func (s *TRPClient) newChan() {
	defer s.Close()
	tunnel, err := NewConn(s.bridgeConnType, s.vKey, s.svrAddr, common.WORK_CHAN, s.proxyUrl)
	if err != nil {
		logs.Error("connect to ", s.svrAddr, "error:", err)
		return
	}
	mux := nps_mux.NewMux(tunnel.Conn, s.bridgeConnType, s.disconnectTime)
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		mux.Close()
		return
	}
	s.tunnel = mux
	s.mu.Unlock()
	for {
		src, err := mux.Accept()
		if err != nil {
			logs.Warn(err)
			break
		}
		go s.handleChan(src)
	}
}

func (s *TRPClient) handleChan(src net.Conn) {
	lk, err := conn.NewConn(src).GetLinkInfo()
	if err != nil || lk == nil {
		src.Close()
		logs.Error("get connection info from server error ", err)
		return
	}
	//host for target processing
	lk.Host = common.FormatAddress(lk.Host)
	// Older servers send "http" for requests they have already serialized.
	// Keep the stream intact, including bytes read ahead and protocol upgrades.
	if lk.ConnType == "http" {
		lk.ConnType = common.CONN_TCP
	}
	if lk.ConnType == "udp5" {
		if common.TraceEnabled() {
			logs.Trace("new %s connection with the goal of %s, remote address:%s", lk.ConnType, lk.Host, lk.RemoteAddr)
		}
		s.handleUdp(src)
		return
	}
	//connect to target if conn type is tcp or udp
	if targetConn, err := net.DialTimeout(lk.ConnType, lk.Host, lk.Option.Timeout); err != nil {
		logs.Warn("connect to %s error %s", lk.Host, err.Error())
		src.Close()
	} else {
		if common.TraceEnabled() {
			logs.Trace("new %s connection with the goal of %s, remote address:%s", lk.ConnType, lk.Host, lk.RemoteAddr)
		}
		conn.CopyWaitGroup(src, targetConn, lk.Crypt, lk.Compress, nil, nil, false, nil)
	}
}

func (s *TRPClient) handleUdp(serverConn net.Conn) {
	// bind a local udp port
	local, err := net.ListenUDP("udp", nil)
	defer serverConn.Close()
	if err != nil {
		logs.Error("bind local udp port error ", err.Error())
		return
	}
	defer local.Close()
	go func() {
		defer serverConn.Close()
		b := common.BufPoolUdp.Get().([]byte)
		defer common.BufPoolUdp.Put(b)
		for {
			n, raddr, err := local.ReadFrom(b)
			if err != nil {
				return
			}
			buf := bytes.Buffer{}
			dgram := common.NewUDPDatagram(common.NewUDPHeader(0, 0, common.ToSocksAddr(raddr)), b[:n])
			dgram.Write(&buf)
			b, err := conn.GetLenBytes(buf.Bytes())
			if err != nil {
				logs.Warn("get len bytes error", err.Error())
				continue
			}
			if _, err := serverConn.Write(b); err != nil {
				logs.Error("write data to remote  error", err.Error())
				return
			}
		}
	}()
	b := common.BufPoolUdp.Get().([]byte)
	defer common.BufPoolUdp.Put(b)
	for {
		n, err := serverConn.Read(b)
		if err != nil {
			logs.Error("read udp data from server error ", err.Error())
			return
		}

		udpData, err := common.ReadUDPDatagram(bytes.NewReader(b[:n]))
		if err != nil {
			logs.Error("unpack data error", err.Error())
			return
		}
		raddr, err := net.ResolveUDPAddr("udp", udpData.Header.Addr.String())
		if err != nil {
			logs.Error("build remote addr err", err.Error())
			continue // drop silently
		}
		_, err = local.WriteTo(udpData.Data, raddr)
		if err != nil {
			logs.Error("write data to remote ", raddr.String(), "error", err.Error())
			return
		}
	}
}

// Closing the mux wakes Accept immediately. No polling goroutine is needed.
func (s *TRPClient) Close() {
	s.once.Do(func() {
		s.mu.Lock()
		s.cancel()
		setStatus(0, true)
		tunnel, signal := s.tunnel, s.signal
		s.mu.Unlock()
		if tunnel != nil {
			tunnel.Close()
		}
		if signal != nil {
			signal.Close()
		}
	})
}
