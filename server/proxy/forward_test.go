package proxy

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/iotest"
	"time"

	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
)

func TestFragmentedSOCKSTarget(t *testing.T) {
	for _, tt := range []struct {
		data []byte
		host string
	}{
		{[]byte{1, 127, 0, 0, 1, 0, 80}, "127.0.0.1"},
		{[]byte{3, 4, 't', 'e', 's', 't', 0, 80}, "test"},
		{append(append([]byte{4}, net.IPv6loopback...), 0, 80), "::1"},
	} {
		host, port, err := readSOCKSTarget(iotest.OneByteReader(bytes.NewReader(tt.data)))
		if err != nil || host != tt.host || port != 80 {
			t.Fatalf("got %s:%d %v", host, port, err)
		}
		if _, _, err := readSOCKSTarget(bytes.NewReader(tt.data[:len(tt.data)-1])); err == nil {
			t.Error("truncated port accepted")
		}
	}
}

func TestForwardProxyHeaderAndBodyInOneWrite(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := ioutil.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		w.Write(data)
	}))
	defer origin.Close()
	tun := &file.Tunnel{Client: file.NewClient("", false, false), Flow: new(file.Flow), Target: new(file.Target)}
	s := NewTunnelModeServer(ProcessHttp, new(loopbackBridge), tun)
	front, downstream := net.Pipe()
	defer front.Close()
	front.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan error, 1)
	go func() { done <- ProcessHttp(conn.NewConn(downstream), s) }()
	_, err := fmt.Fprintf(front, "POST %s/ HTTP/1.1\r\nHost: %s\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody", origin.URL, origin.Listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(front), &http.Request{Method: "POST"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := ioutil.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || string(data) != "body" {
		t.Fatalf("got %q %v", data, err)
	}
	front.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("forwarder did not exit")
	}
}

func TestConnectPreservesBytesAfterHeader(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		io.Copy(c, c)
	}()
	tun := &file.Tunnel{Client: file.NewClient("", false, false), Flow: new(file.Flow), Target: new(file.Target)}
	s := NewTunnelModeServer(ProcessHttp, new(loopbackBridge), tun)
	front, downstream := net.Pipe()
	defer front.Close()
	front.SetDeadline(time.Now().Add(3 * time.Second))
	go ProcessHttp(conn.NewConn(downstream), s)
	_, err = fmt.Fprintf(front, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\nearly", l.Addr(), l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(front)
	response, err := http.ReadResponse(r, &http.Request{Method: "CONNECT"})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 {
		t.Fatalf("status=%d", response.StatusCode)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(r, buf); err != nil || string(buf) != "early" {
		t.Fatalf("got %q %v", buf, err)
	}
}
