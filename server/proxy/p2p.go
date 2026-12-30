package proxy

import (
	"net"
	"strings"
	"time"

	"ehang.io/nps/lib/common"
	"github.com/astaxie/beego/logs"
)

type P2PServer struct {
	BaseServer
	p2pPort  int
	p2p      map[string]*p2p
	listener *net.UDPConn
}

type p2p struct {
	visitorAddr  *net.UDPAddr
	providerAddr *net.UDPAddr
	expires      time.Time
}

func NewP2PServer(p2pPort int) *P2PServer {
	return &P2PServer{
		p2pPort: p2pPort,
		p2p:     make(map[string]*p2p),
	}
}

func (s *P2PServer) Start() error {
	logs.Info("start p2p server port", s.p2pPort)
	var err error
	s.listener, err = net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: s.p2pPort})
	if err != nil {
		return err
	}
	defer s.listener.Close()
	return s.serve()
}

const rendezvousTimeout = 20 * time.Second

// The listener owns all rendezvous state. The second arrival completes a
// pair immediately, without concurrent map writes or a polling goroutine.
func (s *P2PServer) serve() error {
	buf := common.BufPoolUdp.Get().([]byte)
	defer common.PutBufPoolUdp(buf)
	var cleanup time.Time
	for {
		if now := time.Now(); !now.Before(cleanup) {
			for key, pair := range s.p2p {
				if !now.Before(pair.expires) {
					delete(s.p2p, key)
				}
			}
			cleanup = now.Add(rendezvousTimeout)
			if err := s.listener.SetReadDeadline(cleanup); err != nil {
				return err
			}
		}
		n, addr, err := s.listener.ReadFromUDP(buf)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return err
		}
		s.handleP2P(addr, string(buf[:n]))
	}
}

func (s *P2PServer) handleP2P(addr *net.UDPAddr, str string) {
	arr := strings.SplitN(str, common.CONN_DATA_SEQ, 3)
	if len(arr) < 2 || (arr[1] != common.WORK_P2P_VISITOR && arr[1] != common.WORK_P2P_PROVIDER) {
		return
	}
	now := time.Now()
	pair := s.p2p[arr[0]]
	if pair == nil || !now.Before(pair.expires) {
		pair = &p2p{expires: now.Add(rendezvousTimeout)}
		s.p2p[arr[0]] = pair
	}
	if arr[1] == common.WORK_P2P_VISITOR {
		pair.visitorAddr = addr
	} else {
		pair.providerAddr = addr
	}
	if pair.visitorAddr != nil && pair.providerAddr != nil {
		delete(s.p2p, arr[0])
		s.listener.WriteToUDP([]byte(pair.providerAddr.String()), pair.visitorAddr)
		s.listener.WriteToUDP([]byte(pair.visitorAddr.String()), pair.providerAddr)
	}
}
