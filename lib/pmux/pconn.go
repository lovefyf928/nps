package pmux

import (
	"net"
	"time"
)

type PortConn struct {
	Conn     net.Conn
	rs       []byte
	readMore bool
	start    int
}

func newPortConn(conn net.Conn, rs []byte, readMore bool) *PortConn {
	return &PortConn{
		Conn:     conn,
		rs:       rs,
		readMore: readMore,
	}
}

func (pConn *PortConn) Read(b []byte) (n int, err error) {
	if len(b) == 0 {
		return 0, nil
	}
	if pConn.start < len(pConn.rs) {
		n = copy(b, pConn.rs[pConn.start:])
		pConn.start += n
		if pConn.start == len(pConn.rs) {
			pConn.rs = nil
			pConn.start = 0
		}
		if n == len(b) || !pConn.readMore {
			return n, nil
		}
	}
	var n2 = 0
	n2, err = pConn.Conn.Read(b[n:])
	n = n + n2
	return
}

func (pConn *PortConn) Write(b []byte) (n int, err error) {
	return pConn.Conn.Write(b)
}

func (pConn *PortConn) Close() error {
	return pConn.Conn.Close()
}

func (pConn *PortConn) LocalAddr() net.Addr {
	return pConn.Conn.LocalAddr()
}

func (pConn *PortConn) RemoteAddr() net.Addr {
	return pConn.Conn.RemoteAddr()
}

func (pConn *PortConn) SetDeadline(t time.Time) error {
	return pConn.Conn.SetDeadline(t)
}

func (pConn *PortConn) SetReadDeadline(t time.Time) error {
	return pConn.Conn.SetReadDeadline(t)
}

func (pConn *PortConn) SetWriteDeadline(t time.Time) error {
	return pConn.Conn.SetWriteDeadline(t)
}
