package file

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"ehang.io/nps/lib/common"
	"github.com/astaxie/beego/logs"
)

func NewJsonDb(runPath string) *JsonDb {
	return &JsonDb{
		RunPath:        runPath,
		TaskFilePath:   filepath.Join(runPath, "conf", "tasks.json"),
		HostFilePath:   filepath.Join(runPath, "conf", "hosts.json"),
		ClientFilePath: filepath.Join(runPath, "conf", "clients.json"),
	}
}

type JsonDb struct {
	Tasks                          sync.Map
	taskMu                         sync.Mutex
	Hosts                          sync.Map
	hostMu                         sync.Mutex
	routes                         atomic.Value // *hostIndex, published after a complete rebuild
	Clients                        sync.Map
	clientMu                       sync.Mutex // serialize username and verification key changes
	clientFile, taskFile, hostFile recordFile
	RunPath                        string
	ClientIncreaseId               int32  //client increased id
	TaskIncreaseId                 int32  //task increased id
	HostIncreaseId                 int32  //host increased id
	TaskFilePath                   string //task file path
	HostFilePath                   string //host file path
	ClientFilePath                 string //client file path
}

// recordFile serializes snapshots of one table. If part of the file could
// not be loaded, do not let the periodic flow saver replace the original.
type recordFile struct {
	mu      sync.Mutex
	loadErr error
}

func (f *recordFile) load(path string, read func([]byte) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, err := os.ReadFile(path)
	f.loadErr = err
	if err == nil {
		for i, raw := range bytes.Split(data, []byte("\n"+common.CONN_DATA_SEQ)) {
			if len(bytes.TrimSpace(raw)) != 0 && !read(raw) && f.loadErr == nil {
				f.loadErr = fmt.Errorf("invalid record %d", i+1)
			}
		}
	}
	if f.loadErr != nil {
		logs.Error("Cannot fully load %s. Saving this file is disabled until it is repaired and the service restarts: %v", path, f.loadErr)
	}
}

func (s *JsonDb) LoadTaskFromJsonFile() {
	s.taskFile.load(s.TaskFilePath, func(v []byte) bool {
		var post *Tunnel
		if json.Unmarshal(v, &post) != nil || post == nil || post.Client == nil {
			return false
		}
		client, err := s.GetClient(post.Client.Id)
		if err != nil {
			return false
		}
		post.Client = client
		if post.Target == nil {
			post.Target = new(Target)
		}
		if post.Flow == nil {
			post.Flow = new(Flow)
		}
		s.Tasks.Store(post.Id, post)
		if post.Id > int(s.TaskIncreaseId) {
			s.TaskIncreaseId = int32(post.Id)
		}
		return true
	})
}

func (s *JsonDb) LoadClientFromJsonFile() {
	s.clientFile.load(s.ClientFilePath, func(v []byte) bool {
		var post *Client
		if json.Unmarshal(v, &post) != nil || post == nil {
			return false
		}
		if post.Cnf == nil {
			post.Cnf = new(Config)
		}
		if post.Flow == nil {
			post.Flow = new(Flow)
		}
		post.Rate = nil // never reuse a serialized speed sample as a limiter
		if err := post.SetRateLimit(post.RateLimit); err != nil {
			logs.Error("client %d: %v", post.Id, err)
			post.Status = false
		}
		if strings.TrimSpace(post.VerifyKey) == "" {
			logs.Warn("Client %d has no verification key and will remain disabled", post.Id)
			post.Status = false
		}
		post.NowConn = 0
		s.Clients.Store(post.Id, post)
		if post.Id > int(s.ClientIncreaseId) {
			s.ClientIncreaseId = int32(post.Id)
		}
		return true
	})
}

func (s *JsonDb) LoadHostFromJsonFile() {
	s.hostMu.Lock()
	defer s.hostMu.Unlock()
	defer s.routes.Store((*hostIndex)(nil))
	s.hostFile.load(s.HostFilePath, func(v []byte) bool {
		var post *Host
		if json.Unmarshal(v, &post) != nil || post == nil || post.Client == nil {
			return false
		}
		client, err := s.GetClient(post.Client.Id)
		if err != nil {
			return false
		}
		post.Client = client
		if post.Target == nil {
			post.Target = new(Target)
		}
		if post.Flow == nil {
			post.Flow = new(Flow)
		}
		if post.Location == "" {
			post.Location = "/"
		}
		s.Hosts.Store(post.Id, post)
		if post.Id > int(s.HostIncreaseId) {
			s.HostIncreaseId = int32(post.Id)
		}
		return true
	})
}

func (s *JsonDb) GetClient(id int) (c *Client, err error) {
	if v, ok := s.Clients.Load(id); ok {
		c = v.(*Client)
		return
	}
	err = errors.New("未找到客户端")
	return
}

var errSave = errors.New("could not save configuration to disk, check the server log")

func (f *recordFile) store(m *sync.Map, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loadErr != nil {
		return errSave
	}
	err := common.WritePrivateFile(path, func(w io.Writer) error {
		buffer := bufio.NewWriter(w)
		encoder := json.NewEncoder(buffer)
		var writeErr error
		m.Range(func(_, value any) bool {
			switch obj := value.(type) {
			case *Tunnel:
				if obj.NoStore {
					return true
				}
			case *Host:
				if obj.NoStore {
					return true
				}
			case *Client:
				if obj.NoStore {
					return true
				}
			default:
				writeErr = errors.New("unexpected record type")
				return false
			}
			// Encode supplies the newline before the existing record separator.
			if writeErr = encoder.Encode(value); writeErr == nil {
				_, writeErr = buffer.WriteString(common.CONN_DATA_SEQ)
			}
			return writeErr == nil
		})
		if writeErr != nil {
			return writeErr
		}
		return buffer.Flush()
	})
	if err != nil {
		logs.Error("Could not save %s: %v", path, err)
		return errSave
	}
	return nil
}

func (s *JsonDb) StoreHostToJsonFile() error {
	return s.hostFile.store(&s.Hosts, s.HostFilePath)
}

func (s *JsonDb) StoreTasksToJsonFile() error {
	return s.taskFile.store(&s.Tasks, s.TaskFilePath)
}

func (s *JsonDb) StoreClientsToJsonFile() error {
	return s.clientFile.store(&s.Clients, s.ClientFilePath)
}

func (s *JsonDb) GetClientId() int32 {
	return atomic.AddInt32(&s.ClientIncreaseId, 1)
}

func (s *JsonDb) GetTaskId() int32 {
	return atomic.AddInt32(&s.TaskIncreaseId, 1)
}

func (s *JsonDb) GetHostId() int32 {
	return atomic.AddInt32(&s.HostIncreaseId, 1)
}
