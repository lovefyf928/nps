package server

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"ehang.io/nps/lib/file"
	"ehang.io/nps/server/proxy"
	"ehang.io/nps/server/tool"
	"github.com/astaxie/beego/logs"
)

// Keep changes to one task in order without holding a lock in the data path.
var taskLocks [64]sync.Mutex

func lockTask(id int) func() {
	mu := &taskLocks[uint(id)%uint(len(taskLocks))]
	mu.Lock()
	return mu.Unlock
}

func AddTask(t *file.Tunnel) error {
	defer lockTask(t.Id)()
	if err := addTask(t); err != nil {
		logs.Error("taskId %d start error %s", t.Id, err)
		return err
	}
	return nil
}

// The caller owns the task lock. Bind once, and publish only after success.
func addTask(t *file.Tunnel) error {
	if _, running := RunList.Load(t.Id); running {
		return errors.New("task is already running")
	}
	if t.Mode == "secret" || t.Mode == "p2p" {
		if strings.TrimSpace(t.Password) == "" {
			return errors.New("a non-blank password is required for secret and P2P tasks")
		}
		RunList.Store(t.Id, nil)
		return nil
	}
	if t.Mode == "webServer" || (t.Mode == "httpHostServer" && (t.Id != 0 || t.Client != nil)) {
		return errors.New("internal listener is not a tunnel")
	}
	if t.Mode != "httpHostServer" && !tool.PortAllowed(t.Port, t.Mode) {
		return errors.New("port not allowed")
	}
	svr := NewMode(Bridge, t)
	if svr == nil {
		return errors.New("the mode is not correct")
	}
	if t.Mode == "httpHostServer" {
		// The HTTP server starts its own accept loops.
		if err := svr.Start(); err != nil {
			return err
		}
		RunList.Store(t.Id, svr)
		return nil
	}
	run, err := proxy.Prepare(svr)
	if err != nil {
		return err
	}
	RunList.Store(t.Id, svr)
	logs.Info("tunnel task %s start mode %s port %d", t.Remark, t.Mode, t.Port)
	go func() {
		if err := run(); err != nil {
			logs.Error("taskId %d stopped: %v", t.Id, err)
		}
		// A listener from a previous edit can finish after its replacement.
		defer lockTask(t.Id)()
		if curr, ok := RunList.Load(t.Id); ok && curr == svr {
			RunList.Delete(t.Id)
		}
	}()
	return nil
}

func stopTask(id int) error {
	value, running := RunList.Load(id)
	if !running {
		return errors.New("task is not running")
	}
	if svr, ok := value.(proxy.Service); ok {
		if err := svr.Close(); err != nil {
			return err
		}
	}
	RunList.Delete(id)
	return nil
}

func StopServer(id int) error {
	defer lockTask(id)()
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		return err
	}
	if err := stopTask(id); err != nil {
		return err
	}
	t.Lock()
	t.Status = false
	t.Unlock()
	return file.GetDb().UpdateTask(t)
}

func StartTask(id int) error {
	defer lockTask(id)()
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		return err
	}
	if err := addTask(t); err != nil {
		return err
	}
	t.Lock()
	t.Status = true
	t.Unlock()
	return file.GetDb().UpdateTask(t)
}

func DelTask(id int) error {
	defer lockTask(id)()
	if _, running := RunList.Load(id); running {
		if err := stopTask(id); err != nil {
			return err
		}
	}
	return file.GetDb().DelTask(id)
}

// EditTask replaces the configuration. Already accepted streams retain their
// client, connection counter and target. A failed bind restores the listener.
func EditTask(next *file.Tunnel) error {
	return editTask(file.GetDb(), next)
}

func editTask(db *file.DbUtils, next *file.Tunnel) error {
	defer lockTask(next.Id)()
	prev, err := db.GetTask(next.Id)
	if err != nil {
		return err
	}
	prev.RLock()
	next.Flow, next.NoStore = prev.Flow, prev.NoStore
	next.Ports, next.TargetAddr, next.MultiAccount = prev.Ports, prev.TargetAddr, prev.MultiAccount
	next.HealthCheckTimeout, next.HealthMaxFail = prev.HealthCheckTimeout, prev.HealthMaxFail
	next.HealthCheckInterval, next.HttpHealthUrl = prev.HealthCheckInterval, prev.HttpHealthUrl
	next.HealthCheckType, next.HealthCheckTarget = prev.HealthCheckType, prev.HealthCheckTarget
	prev.RUnlock()
	next.Status = true
	_, running := RunList.Load(prev.Id)
	var stopped, started bool
	err = db.ReplaceTask(next, func() error {
		if running {
			if err := stopTask(prev.Id); err != nil {
				return err
			}
			stopped = true
		}
		if err := addTask(next); err != nil {
			return err
		}
		started = true
		return nil
	})
	if err == nil {
		return nil
	}
	if started {
		if stopErr := stopTask(next.Id); stopErr != nil {
			return fmt.Errorf("could not save task: %v, could not stop replacement: %w", err, stopErr)
		}
	}
	if stopped {
		if restoreErr := addTask(prev); restoreErr != nil {
			return fmt.Errorf("could not edit task: %v, could not restore: %w", err, restoreErr)
		}
	}
	return err
}
