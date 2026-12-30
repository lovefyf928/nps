package client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"ehang.io/nps-mux"
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/config"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/crypt"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server/proxy"
	"github.com/astaxie/beego/logs"
	"github.com/xtaci/kcp-go"
)

// One visitor owns one direct session. A late failure from an old session
// must never invalidate a replacement or a different listener's session.
type p2pBridge struct {
	active atomic.Pointer[nps_mux.Mux]
}

var errNoPeer = errors.New("P2P session is not ready")

func (b *p2pBridge) retire(m *nps_mux.Mux) {
	if m != nil && b.active.CompareAndSwap(m, nil) {
		_ = m.Close()
	}
}

func (b *p2pBridge) SendLinkInfo(_ int, link *conn.Link, _ *file.Tunnel) (net.Conn, error) {
	m := b.active.Load()
	if m == nil || m.IsClosed() {
		return nil, errNoPeer
	}
	stream, err := m.NewConn()
	if err != nil {
		b.retire(m)
		return nil, err
	}
	if _, err := conn.NewConn(stream).SendInfo(link, ""); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

func (g *localGroup) startLocalFileServer(config *config.CommonConfig, t *file.Tunnel, vkey string) {
	remoteConn, err := NewConn(config.Tp, vkey, config.Server, common.WORK_FILE, config.ProxyUrl)
	if err != nil {
		logs.Error("Local connection server failed ", err.Error())
		return
	}
	srv := &http.Server{
		Handler: http.StripPrefix(t.StripPre, http.FileServer(http.Dir(t.LocalPath))),
	}
	logs.Info("start local file system, local path %s, strip prefix %s ,remote port %s ", t.LocalPath, t.StripPre, t.Ports)
	if !g.track(srv) {
		remoteConn.Close()
		return
	}
	listener := nps_mux.NewMux(remoteConn.Conn, common.CONN_TCP, config.DisconnectTime)
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logs.Error(err)
	}
}

func StartLocalServer(l *config.LocalServer, cfg *config.CommonConfig) error {
	g := newLocalGroup()
	defer g.close()
	return g.startLocalServer(l, cfg)
}

func (g *localGroup) startLocalServer(l *config.LocalServer, config *config.CommonConfig) error {
	if err := g.ctx.Err(); err != nil {
		return err
	}
	peer := new(p2pBridge)
	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	task := &file.Tunnel{
		Port:     l.Port,
		ServerIp: "0.0.0.0",
		Status:   true,
		Client: &file.Client{
			Cnf: &file.Config{
				U:        "",
				P:        "",
				Compress: config.Client.Cnf.Compress,
			},
			Status:    true,
			RateLimit: 0,
			Flow:      &file.Flow{},
		},
		Flow:   &file.Flow{},
		Target: &file.Target{},
	}
	switch l.Type {
	case "p2ps", "p2pt":
		var service proxy.Service
		if l.Type == "p2ps" {
			service = proxy.NewSock5ModeServer(peer, task)
		} else {
			service = proxy.NewTunnelModeServer(proxy.HandleTrans, peer, task)
		}
		run, err := proxy.Prepare(service)
		if err != nil {
			return err
		}
		if !g.track(service) {
			return context.Canceled
		}
		go peer.monitor(ctx, config, l)
		return run()
	case "p2p", "secret":
		listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4zero, Port: l.Port})
		if err != nil {
			logs.Error("local listener startup failed port %d, error %s", l.Port, err.Error())
			return err
		}
		if !g.track(listener) {
			return context.Canceled
		}
		if l.Type == "p2p" {
			go peer.monitor(ctx, config, l)
		}
		logs.Info("successful start-up of local tcp monitoring, port", l.Port)
		conn.Accept(listener, func(c net.Conn) {
			logs.Trace("new %s connection", l.Type)
			if l.Type == "secret" {
				handleSecret(c, config, l)
			} else if l.Type == "p2p" {
				peer.handleP2PVisitor(c, config, l)
			}
		})
	}
	return nil
}

func (b *p2pBridge) monitor(ctx context.Context, cfg *config.CommonConfig, l *config.LocalServer) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer func() { b.retire(b.active.Load()) }()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if current := b.active.Load(); current != nil {
			if !current.IsClosed() {
				continue
			}
			b.retire(current)
		}
		tmp, err := common.GetLocalUdpAddr()
		if err != nil {
			logs.Error(err)
			return
		}
		for i := 0; i < 10 && ctx.Err() == nil; i++ {
			logs.Notice("try to connect to the server", i+1)
			m, err := newUdpConn(ctx, tmp.LocalAddr().String(), cfg, l)
			if err != nil {
				if ctx.Err() == nil {
					logs.Error(err)
				}
				continue
			}
			b.active.Store(m)
			break
		}
	}
}

func handleSecret(localTcpConn net.Conn, config *config.CommonConfig, l *config.LocalServer) {
	defer localTcpConn.Close()
	remoteConn, err := NewConn(config.Tp, config.VKey, config.Server, common.WORK_SECRET, config.ProxyUrl)
	if err != nil {
		logs.Error("Local connection server failed ", err.Error())
		return
	}
	defer remoteConn.Close()
	if _, err := remoteConn.Write([]byte(crypt.Md5(l.Password))); err != nil {
		logs.Error("Local connection server failed ", err.Error())
		return
	}
	conn.CopyWaitGroup(remoteConn.Conn, localTcpConn, false, false, nil, nil, false, nil)
}

func (b *p2pBridge) handleP2PVisitor(local net.Conn, cfg *config.CommonConfig, l *config.LocalServer) {
	link := conn.NewLink(common.CONN_TCP, l.Target, false, cfg.Client.Cnf.Compress, local.LocalAddr().String(), false)
	target, err := b.SendLinkInfo(0, link, nil)
	if errors.Is(err, errNoPeer) {
		logs.Notice("P2P unavailable, traffic will be transferred through the server")
		handleSecret(local, cfg, l)
		return
	}
	if err != nil {
		logs.Error(err)
		_ = local.Close()
		return
	}
	conn.CopyWaitGroup(target, local, false, cfg.Client.Cnf.Compress, nil, nil, false, nil)
}

func newUdpConn(ctx context.Context, localAddr string, cfg *config.CommonConfig, l *config.LocalServer) (*nps_mux.Mux, error) {
	remote, err := NewConn(cfg.Tp, cfg.VKey, cfg.Server, common.WORK_P2P, cfg.ProxyUrl)
	if err != nil {
		return nil, err
	}
	defer remote.Close()
	stop := context.AfterFunc(ctx, func() { _ = remote.Close() })
	defer stop()
	_ = remote.SetDeadline(time.Now().Add(10 * time.Second))
	password := crypt.Md5(l.Password)
	if _, err := remote.Write([]byte(password)); err != nil {
		return nil, err
	}
	rAddr, err := remote.GetShortLenContent()
	if err != nil {
		return nil, err
	}
	remoteAddress, socket, err := handleP2PUdp(ctx, localAddr, string(rAddr), password, common.WORK_P2P_VISITOR)
	if err != nil {
		return nil, err
	}
	udpTunnel, err := kcp.NewConn(remoteAddress, nil, 150, 3, socket)
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	conn.SetUdpSession(udpTunnel)
	return nps_mux.NewMux(udpTunnel, "kcp", cfg.DisconnectTime), nil
}
