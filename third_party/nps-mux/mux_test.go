package nps_mux

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func muxPair(t *testing.T) (*Mux, *Mux) {
	t.Helper()
	a, b := net.Pipe()
	server, client := NewMux(a, "tcp", 0), NewMux(b, "tcp", 0)
	t.Cleanup(func() { server.Close(); client.Close() })
	return server, client
}

func streamPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	server, client := muxPair(t)
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := client.Accept(); accepted <- c }()
	c, err := server.NewConn()
	if err != nil {
		t.Fatal(err)
	}
	peer := <-accepted
	if peer == nil {
		t.Fatal("accept returned nil")
	}
	t.Cleanup(func() { c.Close(); peer.Close() })
	return c, peer
}

func TestFrameEncoding(t *testing.T) {
	for _, tt := range []struct {
		flag uint8
		data interface{}
		want []byte
	}{
		{muxNewConn, nil, []byte{6, 1, 2, 3, 4}},
		{muxNewMsg, []byte("abc"), []byte{3, 1, 2, 3, 4, 3, 0, 'a', 'b', 'c'}},
		{muxNewMsgPart, []byte("a"), []byte{4, 1, 2, 3, 4, 1, 0, 'a'}},
		{muxMsgSendOk, uint64(0x0102030405060708), []byte{5, 1, 2, 3, 4, 8, 7, 6, 5, 4, 3, 2, 1}},
		{muxConnClose, nil, []byte{7, 1, 2, 3, 4}},
	} {
		var buf bytes.Buffer
		var p, q muxPackager
		if err := p.Set(tt.flag, 0x04030201, tt.data); err != nil {
			t.Fatal(err)
		}
		if err := p.Pack(&buf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf.Bytes(), tt.want) {
			t.Fatalf("got %v want %v", buf.Bytes(), tt.want)
		}
		n, err := q.UnPack(&buf)
		if err != nil || int(n) != len(tt.want) || p.id != q.id || p.flag != q.flag || p.window != q.window || !bytes.Equal(p.content, q.content) {
			t.Fatalf("round trip flag=%d length=%d error=%v", tt.flag, n, err)
		}
		p.reset()
		q.reset()
	}
}

func TestMultiplexedDelivery(t *testing.T) {
	server, client := muxPair(t)
	const streams = 36
	var wg sync.WaitGroup
	wg.Add(2 * streams)
	go func() {
		for i := 0; i < streams; i++ {
			c, err := client.Accept()
			if err != nil {
				t.Error(err)
				return
			}
			go func() {
				defer wg.Done()
				defer c.Close()
				c.SetDeadline(time.Now().Add(15 * time.Second))
				if _, err := io.Copy(c, c); err != nil {
					t.Errorf("copy: %v", err)
				}
			}()
		}
	}()
	for n := 0; n < streams; n++ {
		go func(index int) {
			defer wg.Done()
			c, err := server.NewConn()
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(15 * time.Second))
			sizes := []int{1, 5, maximumSegmentSize, maximumSegmentSize + 1, 16 << 10}
			for _, size := range sizes {
				data := bytes.Repeat([]byte{byte(index + 1)}, size)
				if _, err := c.Write(data); err != nil {
					t.Error(err)
					return
				}
				read := make([]byte, len(data))
				if _, err := io.ReadFull(c, read); err != nil || !bytes.Equal(data, read) {
					t.Errorf("stream %d size %d: %v", index, size, err)
					return
				}
			}
		}(n)
	}
	wg.Wait()
}

func TestLargeStreamAndEOF(t *testing.T) {
	c, peer := streamPair(t)
	data := bytes.Repeat([]byte("sample-data"), 1<<17)
	errs := make(chan error, 1)
	go func() {
		n, err := c.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		c.Close()
		errs <- err
	}()
	peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	var out bytes.Buffer
	if _, err := io.CopyBuffer(&out, peer, make([]byte, 997)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("expected %d bytes, got %d", len(data), out.Len())
	}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
}

func TestUpdateReadDeadline(t *testing.T) {
	c, peer := streamPair(t)
	blocked := make(chan error, 1)
	go func() { _, err := c.Read(make([]byte, 1)); blocked <- err }()
	time.Sleep(time.Millisecond)
	c.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	select {
	case err := <-blocked:
		if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
			t.Fatalf("read: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read remained blocked")
	}
	c.SetReadDeadline(time.Time{})
	if _, err := peer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	var buf [4]byte
	if _, err := io.ReadFull(c, buf[:]); err != nil || string(buf[:]) != "data" {
		t.Fatalf("after reset: %v %q", err, buf)
	}
}

func TestCloseWakesBlockedReadsAndWrites(t *testing.T) {
	c, _ := streamPair(t)
	errs := make(chan error, 2)
	go func() { _, err := c.Read(make([]byte, 1)); errs <- err }()
	go func() { _, err := c.Write(make([]byte, 8<<20)); errs <- err }()
	time.Sleep(5 * time.Millisecond)
	go c.Close()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err == nil {
				t.Fatal("operation did not report closure")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("operation blocked after close")
		}
	}
}

func TestTransportCloseRaces(t *testing.T) {
	server, client := muxPair(t)
	const count = 24
	done := make(chan error, 3*count)
	for i := 0; i < count; i++ {
		go func() { _, err := server.NewConn(); done <- err }()
		go func() { _, err := client.NewConn(); done <- err }()
		go func() { _, err := server.Accept(); done <- err }()
	}
	server.Close()
	client.Close()
	for i := 0; i < count*3; i++ {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("pending operations: %d", count*3-i)
		}
	}
}
