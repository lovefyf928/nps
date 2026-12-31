package proxy

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"ehang.io/nps/bridge"
	"ehang.io/nps/lib/cache"
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
	"ehang.io/nps/server/connection"
	"github.com/astaxie/beego/logs"
)

type httpServer struct {
	BaseServer
	db            *file.DbUtils
	httpPort      int
	httpsPort     int
	httpServer    *http.Server
	httpsListener net.Listener
	useCache      bool
	addOrigin     bool
	cache         *cache.Cache
	cacheLen      int
}

func NewHttp(bridge *bridge.Bridge, c *file.Tunnel, httpPort, httpsPort int, useCache bool, cacheLen int, addOrigin bool) *httpServer {
	httpServer := &httpServer{
		BaseServer: BaseServer{
			task:   c,
			bridge: bridge,
			Mutex:  sync.Mutex{},
		},
		httpPort:  httpPort,
		httpsPort: httpsPort,
		useCache:  useCache,
		cacheLen:  cacheLen,
		addOrigin: addOrigin,
	}
	if useCache {
		httpServer.cache = cache.New(cacheLen)
	}
	return httpServer
}

func (s *httpServer) Start() error {
	var err error
	if s.errorContent, err = common.ReadAllFromFile(filepath.Join(common.GetRunPath(), "web", "static", "page", "error.html")); err != nil {
		s.errorContent = []byte("nps 404")
	}
	if s.httpPort > 0 {
		l, err := connection.GetHttpListener()
		if err != nil {
			return err
		}
		s.httpServer = s.NewServer(s.httpPort, "http")
		go func() {
			if err := s.httpServer.Serve(l); err != nil && err != http.ErrServerClosed {
				logs.Error(err)
			}
		}()
	}
	if s.httpsPort > 0 {
		l, err := connection.GetHttpsListener()
		if err != nil {
			s.Close()
			return err
		}
		s.httpsListener = l
		https := NewHttpsServer(l, s.bridge, s.useCache, s.cacheLen)
		https.addOrigin, https.errorContent = s.addOrigin, s.errorContent
		go func() {
			if err := https.Start(); err != nil {
				logs.Error(err)
			}
		}()
	}
	return nil
}

func (s *httpServer) Close() error {
	if s.httpsListener != nil {
		s.httpsListener.Close()
	}
	if s.httpServer != nil {
		s.httpServer.Close()
	}
	return nil
}

// Each downstream HTTP/1 connection owns one upstream transport. A transport
// is never shared across callers, route edits, domains or credential changes.
type httpSession struct {
	host      *file.Host
	config    file.Config
	domain    string
	transport *http.Transport
	hijacked  bool
}

func (session *httpSession) close() {
	if session.transport != nil {
		session.transport.CloseIdleConnections()
		session.host.Client.AddConn()
		session.transport = nil
		session.host = nil
	}
}

type sessionKey struct{}

func (s *httpServer) NewServer(port int, scheme string) *http.Server {
	var sessions sync.Map
	return &http.Server{
		Addr:        ":" + strconv.Itoa(port),
		IdleTimeout: 90 * time.Second,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			session := new(httpSession)
			sessions.Store(c, session)
			return context.WithValue(ctx, sessionKey{}, session)
		},
		ConnState: func(c net.Conn, state http.ConnState) {
			if state != http.StateClosed && state != http.StateHijacked {
				return
			}
			if value, ok := sessions.LoadAndDelete(c); ok {
				session := value.(*httpSession)
				if state == http.StateHijacked {
					// ReverseProxy owns the upgraded stream until ServeHTTP returns.
					session.hijacked = true
				} else {
					session.close()
				}
			}
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.URL.Scheme = scheme
			session := r.Context().Value(sessionKey{}).(*httpSession)
			s.serveHTTP(w, r, session)
		}),
		// Requests on a downstream connection must be processed in order.
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}
}

func (s *httpServer) serveHTTP(w http.ResponseWriter, r *http.Request, session *httpSession) {
	db := s.db
	if db == nil {
		db = file.GetDb()
	}
	host, err := db.GetInfoByHost(r.Host, r)
	if err != nil {
		s.httpError(w)
		return
	}
	cfg := host.Client.Config()
	if cfg.U != "" && cfg.P != "" && !common.CheckAuth(r, cfg.U, cfg.P) {
		w.Header().Set("WWW-Authenticate", "Basic realm=\"easyProxy\"")
		http.Error(w, "401 Unauthorized", http.StatusUnauthorized)
		return
	}
	addr := r.RemoteAddr
	if session.host != host || session.config != cfg || session.domain != r.Host {
		session.close()
		if err := s.CheckFlowAndConnNum(host.Client); err != nil {
			s.httpError(w)
			return
		}
		session.host, session.config, session.domain = host, cfg, r.Host
		session.transport = &http.Transport{
			DialContext:         s.dialHTTP(host, cfg, addr),
			DisableCompression:  true,
			MaxIdleConnsPerHost: 1,
			IdleConnTimeout:     90 * time.Second,
		}
	}
	defer func() {
		if session.hijacked {
			session.close()
		}
	}()

	proxy := httputil.ReverseProxy{
		Transport:  session.transport,
		BufferPool: &common.CopyBuff,
		Director: func(out *http.Request) {
			// The tunnel carries plain HTTP, including after HTTPS termination.
			out.URL.Scheme, out.URL.Host = "http", "nps.invalid"
			common.ChangeHostAndHeader(out, host.HostChange, host.HeaderChange, addr, s.addOrigin)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logs.Trace("http proxy to host %d: %v", host.Id, err)
			s.httpError(w)
		},
	}
	if s.useCache && s.cacheHTTP(w, r, host, cfg, &proxy) {
		return
	}
	if common.TraceEnabled() {
		logs.Trace("%s request, method %s, host %s, url %s, remote address %s", r.URL.Scheme, r.Method, r.Host, r.URL.Path, addr)
	}
	// NPS controls X-Forwarded-For through http_add_origin_header. Avoid a
	// second automatic append by ReverseProxy, leaving the request intact.
	request := new(http.Request)
	*request = *r
	request.RemoteAddr = ""
	proxy.ServeHTTP(w, request)
}

func (s *httpServer) httpError(w http.ResponseWriter) {
	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write(s.errorContent)
}

// Send a TCP link, supported by both old and new NPCs. The HTTP server already
// parsed the request, so NPC can stream the bytes, including upgraded traffic.
func (s *httpServer) dialHTTP(h *file.Host, cfg file.Config, remote string) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		addr, err := h.Target.GetRandomTarget()
		if err != nil {
			return nil, err
		}
		link := conn.NewLink(common.CONN_TCP, addr, cfg.Crypt, cfg.Compress, remote, h.Target.LocalProxy)
		target, err := s.bridge.SendLinkInfo(h.Client.Id, link, nil)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			target.Close()
			return nil, err
		}
		return &httpTunnel{
			Conn:   target,
			stream: conn.GetConn(target, link.Crypt, link.Compress, h.Client.Rate, true),
			flow:   h.Flow,
		}, nil
	}
}

type httpTunnel struct {
	net.Conn
	stream io.ReadWriteCloser
	flow   *file.Flow
}

func (c *httpTunnel) Read(b []byte) (int, error) {
	n, err := c.stream.Read(b)
	c.flow.Add(0, int64(n))
	return n, err
}

func (c *httpTunnel) Write(b []byte) (int, error) {
	n, err := c.stream.Write(b)
	c.flow.Add(int64(n), 0)
	return n, err
}

func (c *httpTunnel) Close() error {
	return c.stream.Close()
}
