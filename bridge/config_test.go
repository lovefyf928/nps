package bridge

import (
	"errors"
	"testing"

	"ehang.io/nps/lib/file"
)

func TestRetryConfigurationAfterBindFailure(t *testing.T) {
	db := &file.DbUtils{JsonDb: file.NewJsonDb(t.TempDir())}
	busy := errors.New("listener busy")
	b := &Bridge{StartTask: func(*file.Tunnel) error { return busy }}
	task := &file.Tunnel{Id: 1, Mode: "tcp", NoStore: true, Client: file.NewClient("fixture", true, false)}
	if err := b.registerTask(db, task); !errors.Is(err, busy) {
		t.Fatal("bind failure should reach the configuring client")
	}
	if _, err := db.GetTask(1); err == nil {
		t.Fatal("unbound task should not be published")
	}
	b.StartTask = func(*file.Tunnel) error { return nil }
	if err := b.registerTask(db, task); err != nil {
		t.Fatal(err)
	}
	if got, err := db.GetTask(1); err != nil || got != task {
		t.Fatal("a successful retry must register the task")
	}
}
