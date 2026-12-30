package proxy

import (
	"bytes"
	"io"
	"io/ioutil"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"time"

	"ehang.io/nps/lib/file"
)

// An edited route has a new pointer, so a previous target's responses cannot
// be reused after a configuration change.
type assetKey struct {
	host                          *file.Host
	scheme, domain, uri, encoding string
}

type asset struct {
	header  http.Header
	body    []byte
	expires time.Time
}

// Only share explicitly public, fresh static responses. Other responses
// stream directly without an unbounded DumpResponse allocation.
func (s *httpServer) cacheHTTP(w http.ResponseWriter, r *http.Request, h *file.Host, cfg file.Config, proxy *httputil.ReverseProxy) bool {
	if r.Method != http.MethodGet || r.ContentLength != 0 || len(r.TransferEncoding) != 0 ||
		!strings.Contains(r.URL.Path, ".") || cfg.U != "" || cfg.P != "" || h.HeaderChange != "" {
		return false
	}
	for _, name := range []string{"Authorization", "Proxy-Authorization", "Cookie", "Range", "If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "Cache-Control", "Pragma", "Upgrade"} {
		if _, ok := r.Header[name]; ok {
			return false
		}
	}
	key := assetKey{h, r.URL.Scheme, r.Host, r.URL.RequestURI(), r.Header.Get("Accept-Encoding")}
	if v, ok := s.cache.Get(key); ok {
		cached := v.(*asset)
		if time.Now().Before(cached.expires) {
			if !h.Target.LocalProxy {
				acl, ok := s.bridge.(interface{ CheckHTTPAccess(int, string) error })
				if !ok || acl.CheckHTTPAccess(h.Client.Id, r.RemoteAddr) != nil {
					s.httpError(w)
					return true
				}
			}
			for k, values := range cached.header {
				for _, value := range values {
					w.Header().Add(k, value)
				}
			}
			n, _ := w.Write(cached.body)
			h.Flow.Add(0, int64(n))
			return true
		}
		s.cache.Remove(key)
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		const maxEntry = 1 << 20
		if resp.StatusCode != http.StatusOK || resp.ContentLength <= 0 || resp.ContentLength > maxEntry ||
			len(resp.Trailer) != 0 || resp.Header.Get("Set-Cookie") != "" || resp.Header.Get("Vary") != "" {
			return nil
		}
		lifetime := publicLifetime(resp.Header)
		if lifetime <= 0 {
			return nil
		}
		data, err := ioutil.ReadAll(io.LimitReader(resp.Body, resp.ContentLength+1))
		resp.Body.Close()
		if err != nil {
			return err
		}
		if int64(len(data)) != resp.ContentLength {
			return io.ErrUnexpectedEOF
		}
		resp.Body = ioutil.NopCloser(bytes.NewReader(data))
		s.cache.Add(key, &asset{resp.Header.Clone(), data, time.Now().Add(lifetime)})
		return nil
	}
	return false
}

func publicLifetime(header http.Header) time.Duration {
	var public bool
	var seconds int64
	for _, directive := range strings.Split(strings.ToLower(strings.Join(header.Values("Cache-Control"), ",")), ",") {
		kv := strings.SplitN(strings.TrimSpace(directive), "=", 2)
		switch strings.TrimSpace(kv[0]) {
		case "private", "no-cache", "no-store", "s-maxage":
			return 0
		case "public":
			public = true
		case "max-age":
			if len(kv) != 2 {
				return 0
			}
			seconds, _ = strconv.ParseInt(kv[1], 10, 32)
		}
	}
	if !public || seconds <= 0 {
		return 0
	}
	if value := header.Get("Age"); value != "" {
		age, err := strconv.ParseInt(value, 10, 32)
		if err != nil || age < 0 || age >= seconds {
			return 0
		}
		seconds -= age
	}
	return time.Duration(seconds) * time.Second
}
