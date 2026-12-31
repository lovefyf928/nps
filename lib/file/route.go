package file

import (
	"errors"
	"net/http"
	"strings"

	"ehang.io/nps/lib/common"
)

type wildcardHost struct {
	fragment string
	host     *Host
}

type hostIndex struct {
	exact     map[string][]*Host
	wildcards []wildcardHost
}

// All route changes invalidate the snapshot under hostMu. Rebuild lazily so a
// batch of new hosts costs a single rebuild and readers never see a partial map.
func (s *JsonDb) hostIndex() *hostIndex {
	if idx, _ := s.routes.Load().(*hostIndex); idx != nil {
		return idx
	}
	s.hostMu.Lock()
	defer s.hostMu.Unlock()
	if idx, _ := s.routes.Load().(*hostIndex); idx != nil {
		return idx
	}
	idx := &hostIndex{exact: make(map[string][]*Host)}
	s.Hosts.Range(func(_, value interface{}) bool {
		h := value.(*Host)
		if h.IsClose {
			return true
		}
		if strings.Contains(h.Host, "*") {
			idx.wildcards = append(idx.wildcards, wildcardHost{strings.ReplaceAll(h.Host, "*", ""), h})
		} else {
			idx.exact[h.Host] = append(idx.exact[h.Host], h)
		}
		return true
	})
	s.routes.Store(idx)
	return idx
}

var errHostNotFound = errors.New("The host could not be parsed")

func (s *DbUtils) GetInfoByHost(host string, r *http.Request) (*Host, error) {
	host = common.GetIpByAddr(host)
	idx := s.JsonDb.hostIndex()
	var best *Host
	bestLen := 0
	consider := func(h *Host) {
		if h.Scheme != "all" && h.Scheme != r.URL.Scheme {
			return
		}
		path := h.Location
		if path == "" {
			path = "/"
		}
		if len(path) > bestLen && strings.HasPrefix(r.RequestURI, path) {
			best, bestLen = h, len(path)
		}
	}
	// Prefer an exact domain on ties, preserving longest matching location.
	for _, h := range idx.exact[host] {
		consider(h)
	}
	for _, rule := range idx.wildcards {
		if strings.Contains(host, rule.fragment) {
			consider(rule.host)
		}
	}
	if best == nil {
		return nil, errHostNotFound
	}
	return best, nil
}
