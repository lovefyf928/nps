package proxy

import (
	"errors"
	"io"
	"net"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
	"github.com/astaxie/beego/logs"
)

type UdpModeServer struct {
	BaseServer
	listener *net.UDPConn
	sessions map[string]*udpSession
	closed   bool
}

type udpSession struct {
	packets chan []byte
	target  io.ReadWriteCloser
}

func NewUdpModeServer(bridge NetBridge, task *file.Tunnel) *UdpModeServer {
	return &UdpModeServer{
		BaseServer: BaseServer{bridge: bridge, task: task},
		sessions:   make(map[string]*udpSession),
	}
}

func (s *UdpModeServer) Start() error { return runTask(s) }

func (s *UdpModeServer) prepare() (func() error, error) {
	ip := s.task.ServerIp
	if ip == "" {
		ip = "0.0.0.0"
	}
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return nil, errors.New("invalid UDP listen IP")
	}
	l, err := net.ListenUDP("udp", &net.UDPAddr{IP: parsed, Port: s.task.Port})
	if err != nil {
		return nil, err
	}
	s.Lock()
	defer s.Unlock()
	if s.closed || s.listener != nil {
		l.Close()
		return nil, errors.New("UDP task already started or stopped")
	}
	s.listener = l
	return func() error { return s.readPackets(l) }, nil
}

func (s *UdpModeServer) readPackets(l *net.UDPConn) error {
	// A burst from many peers shares this one socket. Request more room
	// for packets waiting for the read loop, subject to the OS limit.
	_ = l.SetReadBuffer(1 << 20)
	defer s.Close()
	for {
		buf := common.BufPoolUdp.Get().([]byte)
		n, addr, err := l.ReadFromUDP(buf)
		if err != nil {
			common.PutBufPoolUdp(buf)
			s.Lock()
			closed := s.closed
			s.Unlock()
			if closed {
				return nil
			}
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				continue
			}
			return err
		}
		s.enqueue(addr, buf[:n])
	}
}

// Publish a session before dialing so that a burst from one peer opens only
// one link. A slow peer cannot block the socket or create a worker per packet.
func (s *UdpModeServer) enqueue(addr *net.UDPAddr, data []byte) {
	key := addr.String()
	s.Lock()
	if s.closed {
		s.Unlock()
		common.PutBufPoolUdp(data)
		return
	}
	session := s.sessions[key]
	if session == nil {
		if err := s.CheckFlowAndConnNum(s.task.Client); err != nil {
			s.Unlock()
			common.PutBufPoolUdp(data)
			logs.Trace("udp session for task %d: %v", s.task.Id, err)
			return
		}
		session = &udpSession{packets: make(chan []byte, 64)}
		s.sessions[key] = session
		go s.runSession(key, addr, session)
	}
	select {
	case session.packets <- data:
	default:
		// UDP is best effort. Drop only this peer's excess datagrams.
		common.PutBufPoolUdp(data)
	}
	s.Unlock()
}

// remove is safe to call from either direction, including during shutdown.
func (s *UdpModeServer) remove(key string, session *udpSession) {
	s.Lock()
	if s.sessions[key] != session {
		s.Unlock()
		return
	}
	delete(s.sessions, key)
	close(session.packets)
	target := session.target
	s.task.Client.AddConn()
	s.Unlock()
	if target != nil {
		target.Close()
	}
}

func (s *UdpModeServer) runSession(key string, addr *net.UDPAddr, session *udpSession) {
	defer func() {
		s.remove(key, session)
		for packet := range session.packets {
			common.PutBufPoolUdp(packet)
		}
	}()
	cfg := s.task.Client.Config()
	link := conn.NewLink(common.CONN_UDP, s.task.Target.TargetStr, cfg.Crypt, cfg.Compress, key, s.task.Target.LocalProxy)
	raw, err := s.bridge.SendLinkInfo(s.task.Client.Id, link, s.task)
	if err != nil {
		return
	}
	target := conn.GetConn(raw, link.Crypt, link.Compress, nil, true)
	s.Lock()
	if s.sessions[key] != session {
		s.Unlock()
		target.Close()
		return
	}
	session.target = target
	l := s.listener
	s.Unlock()

	go func() {
		defer s.remove(key, session)
		buf := common.BufPoolUdp.Get().([]byte)
		defer common.PutBufPoolUdp(buf)
		for {
			raw.SetReadDeadline(time.Now().Add(10 * time.Minute))
			n, err := target.Read(buf)
			if n > 0 {
				written, writeErr := l.WriteToUDP(buf[:n], addr)
				s.task.Flow.Add(0, int64(written))
				if writeErr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for packet := range session.packets {
		n, err := target.Write(packet)
		common.PutBufPoolUdp(packet)
		s.task.Flow.Add(int64(n), 0)
		if err != nil || n != len(packet) {
			return
		}
	}
}

func (s *UdpModeServer) Close() error {
	s.Lock()
	if s.closed {
		s.Unlock()
		return nil
	}
	s.closed = true
	l := s.listener
	pending := make(map[string]*udpSession, len(s.sessions))
	for key, session := range s.sessions {
		pending[key] = session
	}
	s.Unlock()
	var err error
	if l != nil {
		err = l.Close()
	}
	for key, session := range pending {
		s.remove(key, session)
	}
	return err
}
