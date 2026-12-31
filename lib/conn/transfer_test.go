package conn

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"ehang.io/nps/lib/file"
)

type frameBuffer struct {
	net.Conn
	buf bytes.Buffer
}

func (b *frameBuffer) Write(p []byte) (int, error) { return b.buf.Write(p) }
func (b *frameBuffer) Read(p []byte) (int, error)  { return b.buf.Read(p) }

func TestLinkFrameCompatibility(t *testing.T) {
	link := NewLink("tcp", "127.0.0.1:2000", true, false, "127.0.0.1:3000", false)
	for _, flag := range []string{"", "task"} {
		buf := new(frameBuffer)
		c := NewConn(buf)
		if _, err := c.SendInfo(link, flag); err != nil {
			t.Fatal(err)
		}
		want, err := json.Marshal(link)
		if err != nil {
			t.Fatal(err)
		}
		frame := buf.buf.Bytes()
		if string(frame[:len(flag)]) != flag || int(binary.LittleEndian.Uint32(frame[len(flag):])) != len(want) || !bytes.Equal(want, frame[len(flag)+4:]) {
			t.Fatalf("frame changed: %q", frame)
		}
		if flag != "" {
			if got, err := c.ReadFlag(); err != nil || got != flag {
				t.Fatalf("flag=%q: %v", got, err)
			}
		}
		got, err := c.GetLinkInfo()
		if err != nil || !reflect.DeepEqual(got, link) {
			t.Fatalf("link=%+v, err=%v", got, err)
		}
	}
}

func TestCopyWaitGroup(t *testing.T) {
	for _, snappy := range []bool{false, true} {
		peer, a := net.Pipe()
		b, remote := net.Pipe()
		for _, c := range []net.Conn{peer, a, b, remote} {
			defer c.Close()
			c.SetDeadline(time.Now().Add(5 * time.Second))
		}
		end := GetConn(remote, false, snappy, nil, false)
		flow := new(file.Flow)
		done := make(chan struct{})
		go func() { CopyWaitGroup(b, a, false, snappy, nil, flow, true, []byte("start")); close(done) }()
		read := func(r io.Reader, want string) {
			t.Helper()
			b := make([]byte, len(want))
			if _, err := io.ReadFull(r, b); err != nil || string(b) != want {
				t.Fatalf("read %q: %v", b, err)
			}
		}
		read(end, "start")
		if _, err := peer.Write([]byte("request")); err != nil {
			t.Fatal(err)
		}
		read(end, "request")
		if _, err := end.Write([]byte("response")); err != nil {
			t.Fatal(err)
		}
		read(peer, "response")
		peer.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("copy did not stop after disconnect")
		}
		if flow.InletFlow != 7 || flow.ExportFlow != 8 {
			t.Fatalf("flow=%d/%d", flow.InletFlow, flow.ExportFlow)
		}
	}
}

func BenchmarkLinkFrame(b *testing.B) {
	link := NewLink("tcp", "127.0.0.1:8080", false, false, "127.0.0.1:3000", false)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		buf := new(frameBuffer)
		c := NewConn(buf)
		for pb.Next() {
			if _, err := c.SendInfo(link, ""); err != nil {
				b.Error(err)
				return
			}
			if _, err := c.GetLinkInfo(); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
