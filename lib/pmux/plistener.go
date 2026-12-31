package pmux

import (
	"errors"
	"net"
	"sync"
)

var errClosed = errors.New("the mux has closed")

type PortListener struct {
	connCh chan *PortConn
	addr   net.Addr
	parent <-chan struct{}
	done   chan struct{}
	once   sync.Once
}

func NewPortListener(connCh chan *PortConn, addr net.Addr) *PortListener {
	return &PortListener{connCh: connCh, addr: addr, done: make(chan struct{})}
}

func (l *PortListener) Accept() (net.Conn, error) {
	select {
	case <-l.parent:
	case <-l.done:
	case c := <-l.connCh:
		if c != nil {
			select {
			case <-l.parent:
			case <-l.done:
			default:
				return c, nil
			}
			c.Close()
		}
	}
	return nil, errClosed
}

func (l *PortListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *PortListener) Addr() net.Addr { return l.addr }
