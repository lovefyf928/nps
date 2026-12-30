package proxy

import (
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
)

type udpBridge struct {
	dials  int32
	onDial func(string) (net.Conn, error)
}

func (b *udpBridge) SendLinkInfo(_ int, link *conn.Link, _ *file.Tunnel) (net.Conn, error) {
	atomic.AddInt32(&b.dials, 1)
	return b.onDial(link.RemoteAddr)
}

func udpFixture(t *testing.T, b *udpBridge, max int) (*UdpModeServer, *net.UDPConn) {
	t.Helper()
	c := file.NewClient("", false, false)
	c.MaxConn = max
	s := NewUdpModeServer(b, &file.Tunnel{Client: c, Target: &file.Target{TargetStr: "127.0.0.1:1"}, Flow: new(file.Flow)})
	l, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := net.DialUDP("udp4", nil, l.LocalAddr().(*net.UDPAddr))
	if err != nil {
		l.Close()
		t.Fatal(err)
	}
	peer.SetDeadline(time.Now().Add(4 * time.Second))
	done := make(chan error, 1)
	go func() { done <- s.serve(l) }()
	t.Cleanup(func() {
		s.Close()
		peer.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("listener did not stop")
		}
		waitReleased(t, c)
	})
	return s, peer
}

func echoPipe() net.Conn {
	a, b := net.Pipe()
	go func() {
		defer b.Close()
		buf := make([]byte, common.PoolSizeUdp)
		for {
			n, err := b.Read(buf)
			if err != nil {
				return
			}
			if _, err = b.Write(buf[:n]); err != nil {
				return
			}
		}
	}()
	return a
}

func TestUDPBurst(t *testing.T) {
	start := make(chan struct{})
	b := &udpBridge{onDial: func(string) (net.Conn, error) {
		<-start
		return echoPipe(), nil
	}}
	s, peer := udpFixture(t, b, 1)
	const packets = 24
	for i := 0; i < packets; i++ {
		if _, err := peer.Write([]byte{byte(i)}); err != nil {
			close(start)
			t.Fatal(err)
		}
	}
	close(start)
	// UDP itself may reorder datagrams. Check the set here, and verify
	// application ordering separately at the tunnel boundary.
	var seen [packets]bool
	var buf [8]byte
	for i := 0; i < packets; i++ {
		n, err := peer.Read(buf[:])
		if err != nil || n != 1 || int(buf[0]) >= packets || seen[buf[0]] {
			t.Fatalf("packet %d: got %v, %v", i, buf[:n], err)
		}
		seen[buf[0]] = true
	}
	if n := atomic.LoadInt32(&b.dials); n != 1 || s.task.Client.ConnCount() != 1 {
		t.Fatalf("dials=%d active=%d", n, s.task.Client.ConnCount())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUDPQueueOrder(t *testing.T) {
	target, receiver := net.Pipe()
	defer receiver.Close()
	receiver.SetDeadline(time.Now().Add(3 * time.Second))
	ready := make(chan struct{})
	b := &udpBridge{onDial: func(string) (net.Conn, error) { <-ready; return target, nil }}
	s, _ := udpFixture(t, b, 1)
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	for i := 0; i < 64; i++ {
		buf := common.BufPoolUdp.Get().([]byte)
		buf[0] = byte(i)
		s.enqueue(addr, buf[:1])
	}
	close(ready)
	for i := 0; i < 64; i++ {
		var buf [2]byte
		if n, err := receiver.Read(buf[:]); err != nil || n != 1 || buf[0] != byte(i) {
			t.Fatalf("packet %d: got %v, %v", i, buf[:n], err)
		}
	}
	if n := atomic.LoadInt32(&b.dials); n != 1 {
		t.Fatalf("dials=%d", n)
	}
}

func TestUDPBoundedQueueAndPeerIsolation(t *testing.T) {
	stalled := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	unblock := make(chan struct{})
	defer close(unblock)
	b := &udpBridge{onDial: func(addr string) (net.Conn, error) {
		if addr == stalled.String() {
			<-unblock
			return nil, fmt.Errorf("closed")
		}
		return echoPipe(), nil
	}}
	s, peer := udpFixture(t, b, 2)
	if peer.LocalAddr().String() == stalled.String() {
		t.Fatal("port conflict")
	}
	for i := 0; i < 1000; i++ {
		data := common.BufPoolUdp.Get().([]byte)
		data[0] = byte(i)
		s.enqueue(stalled, data[:1])
	}
	s.Lock()
	session := s.sessions[stalled.String()]
	s.Unlock()
	if n := len(session.packets); n == 0 || n != cap(session.packets) {
		t.Fatalf("bad queue length %d", n)
	}
	if _, err := peer.Write([]byte("echo")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(peer, buf); err != nil || string(buf) != "echo" {
		t.Fatalf("other peer: %q, %v", buf, err)
	}
	s.Close()
	if s.task.Client.ConnCount() != 0 {
		t.Fatal("close leaked sessions")
	}
}

func TestUDPFailedDialReleasesSlot(t *testing.T) {
	b := &udpBridge{onDial: func(string) (net.Conn, error) { return nil, io.EOF }}
	s, _ := udpFixture(t, b, 1)
	s.enqueue(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}, common.BufPoolUdp.Get().([]byte)[:2])
	waitReleased(t, s.task.Client)
	if n := atomic.LoadInt32(&b.dials); n != 1 {
		t.Fatalf("dials=%d", n)
	}
}
