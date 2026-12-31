package client

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/config"
	"ehang.io/nps/lib/conn"
	"ehang.io/nps/lib/file"
)

func TestApplyConfigAcknowledgements(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results []byte
		wantErr bool
	}{
		{"two ports", []byte{1, 1}, false},
		{"second port rejected", []byte{1, 0}, true},
		{"missing second response", []byte{1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()
			defer b.Close()
			for _, end := range []net.Conn{a, b} {
				_ = end.SetDeadline(time.Now().Add(3 * time.Second))
			}
			done := make(chan error, 1)
			go func() {
				defer b.Close()
				server := conn.NewConn(b)
				if _, err := server.Write([]byte{0}); err != nil {
					done <- err
					return
				}
				if flag, err := server.ReadFlag(); err != nil || flag != common.NEW_TASK {
					done <- errors.New("missing task flag")
					return
				}
				if _, err := server.GetShortLenContent(); err != nil {
					done <- err
					return
				}
				_, err := server.Write(tc.results)
				if err == nil && len(tc.results) == 2 {
					_, err = server.ReadFlag()
					if errors.Is(err, io.EOF) {
						err = nil
					}
				}
				done <- err
			}()
			cfg := &config.Config{
				CommonConfig: &config.CommonConfig{VKey: "fixture"},
				Tasks:        []*file.Tunnel{{Mode: "tcp", Ports: "9001-9002", Target: &file.Target{TargetStr: "8101-8102"}}},
			}
			key, shared, err := applyConfig(conn.NewConn(a), cfg)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if (err != nil) != tc.wantErr || shared || (!tc.wantErr && key != cfg.CommonConfig.VKey) {
				t.Fatalf("unexpected registration result: %v", err)
			}
		})
	}
}
