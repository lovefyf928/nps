package pmux

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func testMux(t *testing.T) *PortMux {
	t.Helper()
	m, err := Listen("127.0.0.1:0", "admin.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestMuxDelivery(t *testing.T) {
	m := testMux(t)
	for _, tt := range []struct {
		l       net.Listener
		payload string
	}{
		{m.GetClientListener(), "TSTabc"},
		{m.GetHttpListener(), "GET / HTTP/1.1\r\nHost: app.test\r\n\r\n"},
		{m.GetManagerListener(), "POST / HTTP/1.1\r\nHOST: admin.test:80\r\nContent-Length: 3\r\n\r\nabc"},
		{m.GetHttpListener(), "PUT / HTTP/1.1\r\nX-Test: " + strings.Repeat("a", 5000) + "\r\nHost: app.test\r\n\r\nbody"},
		{m.GetHttpListener(), "PATCH / HTTP/1.1\r\nHost: app.test\r\n\r\nmore"},
		{m.GetHttpsListener(), "\x16\x03\x01mockTLS"},
	} {
		send, err := net.DialTimeout("tcp", m.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		send.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(send, tt.payload); err != nil {
			t.Fatal(err)
		}
		// The old nanosecond timeout lost connections if the receiver was busy.
		time.Sleep(time.Millisecond)
		receive := make(chan net.Conn, 1)
		go func(l net.Listener) { c, _ := l.Accept(); receive <- c }(tt.l)
		select {
		case c := <-receive:
			if c == nil {
				t.Fatal("accept failed")
			}
			c.SetDeadline(time.Now().Add(2 * time.Second))
			var got strings.Builder
			buf := make([]byte, 2)
			for got.Len() < len(tt.payload) {
				n, err := c.Read(buf)
				if err != nil {
					t.Fatal(err)
				}
				got.Write(buf[:n])
			}
			if got.String() != tt.payload {
				t.Errorf("changed bytes for %q", tt.payload[:3])
			}
			c.Close()
		case <-time.After(2 * time.Second):
			t.Fatalf("no delivery for %q", tt.payload[:3])
		}
		send.Close()
	}
}

func TestListenerShutdown(t *testing.T) {
	m := testMux(t)
	l, other := m.GetHttpListener(), m.GetClientListener()
	stopped := make(chan error, 2)
	for _, listener := range []net.Listener{l, other} {
		go func(listener net.Listener) { _, err := listener.Accept(); stopped <- err }(listener)
	}
	for _, closeFn := range []func() error{l.Close, m.Close} {
		if err := closeFn(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-stopped:
			if err == nil {
				t.Fatal("accept succeeded after close")
			}
		case <-time.After(time.Second):
			t.Fatal("accept blocked after close")
		}
	}
}

func TestIncompletePrefix(t *testing.T) {
	m := testMux(t)
	send, receive := net.Pipe()
	done := make(chan struct{})
	go func() { m.process(receive); close(done) }()
	send.Write([]byte("GE"))
	send.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("classifier leaked")
	}
}
