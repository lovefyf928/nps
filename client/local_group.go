package client

import (
	"context"
	"io"
	"net"
	"slices"
	"sync"
)

// A configuration run owns its listeners, including ones whose startup may
// finish after the main connection has gone away. Do not close the listeners
// of a different configuration on reconnect.
type localGroup struct {
	ctx      context.Context
	cancel   context.CancelFunc
	services []io.Closer
}

var (
	localMu     sync.Mutex
	localGroups = make(map[*localGroup]struct{})
	LocalServer []*net.TCPListener // retained for existing standalone integrations
)

func newLocalGroup() *localGroup {
	ctx, cancel := context.WithCancel(context.Background())
	g := &localGroup{ctx: ctx, cancel: cancel}
	localMu.Lock()
	localGroups[g] = struct{}{}
	localMu.Unlock()
	return g
}

func (g *localGroup) track(service io.Closer) bool {
	localMu.Lock()
	if g.ctx.Err() != nil {
		localMu.Unlock()
		_ = service.Close()
		return false
	}
	g.services = append(g.services, service)
	if listener, ok := service.(*net.TCPListener); ok {
		LocalServer = append(LocalServer, listener)
	}
	localMu.Unlock()
	return true
}

func (g *localGroup) close() {
	localMu.Lock()
	g.cancel()
	delete(localGroups, g)
	services := g.services
	g.services = nil
	for _, service := range services {
		if listener, ok := service.(*net.TCPListener); ok {
			LocalServer = slices.DeleteFunc(LocalServer, func(l *net.TCPListener) bool { return l == listener })
		}
	}
	localMu.Unlock()
	for _, service := range services {
		_ = service.Close()
	}
}

func CloseLocalServer() {
	localMu.Lock()
	groups := make([]*localGroup, 0, len(localGroups))
	for g := range localGroups {
		groups = append(groups, g)
	}
	localMu.Unlock()
	for _, g := range groups {
		g.close()
	}
}
