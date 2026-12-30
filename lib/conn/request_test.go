package conn

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

const connectHeader = "CONNECT 127.0.0.1:443 HTTP/1.1\r\nHost: 127.0.0.1:443\r\n\r\n"

type finalRead struct{ frameBuffer }

func (c *finalRead) Read(b []byte) (int, error) {
	return copy(b, connectHeader), io.EOF
}

func TestForwardRequestBufferOwnership(t *testing.T) {
	if _, target, _, err, _ := NewConn(new(finalRead)).GetHost(); err != nil || target != "127.0.0.1:443" {
		t.Fatalf("complete header followed by EOF: target=%q err=%v", target, err)
	}
	testCases := []struct {
		header, target string
	}{
		{connectHeader, "127.0.0.1:443"},
		{"GET / HTTP/1.1\r\nHost: site.test\r\n\r\n", "site.test:80"},
		{"GET / HTTP/1.1\r\nHost: [::1]:9090\r\n\r\n", "[::1]:9090"},
		{"POST / HTTP/1.1\r\nHost: site.test:80\r\nX-Long: " + strings.Repeat("v", 15<<10) + "\r\nContent-Length: 4\r\n\r\ndata", "site.test:80"},
	}
	for _, tc := range testCases {
		buf := new(frameBuffer)
		buf.buf.WriteString(tc.header)
		_, target, raw, err, r := NewConn(buf).GetHost()
		if err != nil || target != tc.target {
			t.Fatalf("host=%q error=%v", target, err)
		}
		buf.buf.WriteString(connectHeader)
		if _, _, _, err, _ := NewConn(buf).GetHost(); err != nil {
			t.Fatal(err)
		}
		if string(raw) != tc.header {
			t.Fatal("data lost after another request")
		}
		if r.Method == "POST" {
			var body [4]byte
			if _, err := io.ReadFull(r.Body, body[:]); err != nil || string(body[:]) != "data" {
				t.Fatalf("body %q: %v", body, err)
			}
		}
		r.Body.Close()
	}
	buf := new(frameBuffer)
	buf.buf.Write(bytes.Repeat([]byte{'a'}, 32<<10))
	if _, _, _, err, _ := NewConn(buf).GetHost(); err == nil {
		t.Fatal("expected a bounded header read")
	}
}

func BenchmarkProxyHandshake(b *testing.B) {
	buf := new(frameBuffer)
	c := NewConn(buf)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf.buf.WriteString(connectHeader)
		_, target, _, err, _ := c.GetHost()
		if err != nil || target != "127.0.0.1:443" {
			b.Fatal(target, err)
		}
	}
}
