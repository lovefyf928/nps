package server

import (
	"io"
	"net"
	"testing"
	"time"

	"ehang.io/nps/lib/file"
	"ehang.io/nps/server/proxy"
)

func TestPrepareImmediateClose(t *testing.T) {
	for _, mode := range []string{"tcp", "httpProxy", "socks5", "udp"} {
		t.Run(mode, func(t *testing.T) {
			task := &file.Tunnel{Mode: mode, ServerIp: "127.0.0.1"}
			s := NewMode(nil, task)
			run, err := proxy.Prepare(s)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- run() }()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("accept loop did not stop")
			}
		})
	}
}

func TestTaskEditWithOpenStream(t *testing.T) {
	listen := func() net.Listener {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	origin := listen()
	go func() {
		for {
			c, err := origin.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	reserve := listen()
	addr := reserve.Addr().String()
	port := reserve.Addr().(*net.TCPAddr).Port
	reserve.Close()
	task := func() *file.Tunnel {
		return &file.Tunnel{
			Id: 4567, Mode: "tcp", ServerIp: "127.0.0.1", Port: port,
			Status: true, NoStore: true, Client: file.NewClient("", true, false),
			Target: &file.Target{TargetStr: origin.Addr().String(), LocalProxy: true},
		}
	}
	prev := task()
	db := &file.DbUtils{JsonDb: new(file.JsonDb)}
	if err := db.NewTask(prev); err != nil {
		t.Fatal(err)
	}
	if err := AddTask(prev); err != nil {
		t.Fatal(err)
	}
	defer func() { defer lockTask(prev.Id)(); stopTask(prev.Id) }()
	dial := func() net.Conn {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	echo := func(c net.Conn) {
		c.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Write([]byte("test")); err != nil {
			t.Fatal(err)
		}
		var reply [4]byte
		if _, err := io.ReadFull(c, reply[:]); err != nil || string(reply[:]) != "test" {
			t.Fatalf("echo %q %v", reply, err)
		}
	}
	first := dial()
	echo(first)
	busy := task()
	busy.Port = origin.Addr().(*net.TCPAddr).Port
	if err := editTask(db, busy); err == nil {
		t.Fatal("accepted an occupied port")
	}
	if got, _ := db.GetTask(prev.Id); got != prev {
		t.Fatal("failed change replaced the task")
	}
	probe := dial()
	echo(probe)
	probe.Close()

	// A rejected credential change must leave the previous listener usable.
	if err := db.NewTask(&file.Tunnel{Id: 4568, Mode: "p2p", Password: "taken", NoStore: true}); err != nil {
		t.Fatal(err)
	}
	previousListener, _ := RunList.Load(prev.Id)
	duplicate := task()
	duplicate.Mode, duplicate.Password = "secret", "taken"
	if err := editTask(db, duplicate); err == nil {
		t.Fatal("accepted duplicate task credentials")
	}
	if got, _ := db.GetTask(prev.Id); got != prev {
		t.Fatal("credential rejection replaced the task")
	}
	if listener, _ := RunList.Load(prev.Id); listener != previousListener {
		t.Fatal("credential rejection should not restart the active listener")
	}
	probe = dial()
	echo(probe)
	probe.Close()

	next := task()
	if err := editTask(db, next); err != nil {
		t.Fatal(err)
	}
	if next.Flow != prev.Flow || prev.Client == next.Client {
		t.Fatal("wrong client or stats after edit")
	}
	second := dial()
	echo(second)
	echo(first)
	first.Close()
	second.Close()
	until := time.Now().Add(2 * time.Second)
	for prev.Client.ConnCount() != 0 || next.Client.ConnCount() != 0 {
		if time.Now().After(until) {
			t.Fatalf("active clients: %d %d", prev.Client.ConnCount(), next.Client.ConnCount())
		}
		time.Sleep(time.Millisecond)
	}
	if f := next.Flow.Snapshot(); f.InletFlow != 20 || f.ExportFlow != 20 {
		t.Fatalf("unexpected totals %+v", f)
	}
}
