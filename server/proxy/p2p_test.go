package proxy

import (
	"net"
	"testing"
	"time"

	"ehang.io/nps/lib/common"
)

func TestRendezvousBothOrders(t *testing.T) {
	s := NewP2PServer(0)
	socket := func() *net.UDPConn {
		l, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	s.listener = socket()
	a, b := socket(), socket()
	done := make(chan error, 1)
	go func() { done <- s.serve() }()
	for _, roles := range [][2]string{
		{common.WORK_P2P_VISITOR, common.WORK_P2P_PROVIDER},
		{common.WORK_P2P_PROVIDER, common.WORK_P2P_VISITOR},
	} {
		for i, c := range []*net.UDPConn{a, b} {
			c.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.WriteTo([]byte("session"+common.CONN_DATA_SEQ+roles[i]), s.listener.LocalAddr()); err != nil {
				t.Fatal(err)
			}
		}
		for _, pair := range [][2]*net.UDPConn{{a, b}, {b, a}} {
			buf := make([]byte, 128)
			n, _, err := pair[0].ReadFromUDP(buf)
			if err != nil || string(buf[:n]) != pair[1].LocalAddr().String() {
				t.Fatalf("address: %q, %v", buf[:n], err)
			}
		}
	}
	s.listener.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("listener did not close")
	}
	if len(s.p2p) != 0 {
		t.Error("matched pair retained")
	}
}
