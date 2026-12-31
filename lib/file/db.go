package file

import (
	"errors"
	"sort"
	"strings"
	"sync"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/crypt"
)

type DbUtils struct {
	JsonDb *JsonDb
}

var (
	Db   *DbUtils
	once sync.Once
)

// init csv from file
func GetDb() *DbUtils {
	once.Do(func() {
		jsonDb := NewJsonDb(common.GetRunPath())
		jsonDb.LoadClientFromJsonFile()
		jsonDb.LoadTaskFromJsonFile()
		jsonDb.LoadHostFromJsonFile()
		Db = &DbUtils{JsonDb: jsonDb}
	})
	return Db
}

func GetMapKeys(m *sync.Map, isSort bool, sortKey, order string) (keys []int) {
	if sortKey != "" && isSort {
		return sortClientByKey(m, sortKey, order)
	}
	m.Range(func(key, value interface{}) bool {
		keys = append(keys, key.(int))
		return true
	})
	sort.Ints(keys)
	return
}

func (s *DbUtils) GetClientList(start, length int, search, sort, order string, clientId int) ([]*Client, int) {
	list := make([]*Client, 0)
	var cnt int
	keys := GetMapKeys(&s.JsonDb.Clients, true, sort, order)
	for _, key := range keys {
		if value, ok := s.JsonDb.Clients.Load(key); ok {
			v := value.(*Client)
			if v.NoDisplay {
				continue
			}
			if clientId != 0 && clientId != v.Id {
				continue
			}
			if search != "" && v.Id != common.GetIntNoErrByStr(search) {
				v.RLock()
				match := strings.Contains(v.VerifyKey, search) || strings.Contains(v.Remark, search)
				v.RUnlock()
				if !match {
					continue
				}
			}
			cnt++
			if start--; start < 0 {
				if length--; length >= 0 {
					list = append(list, v)
				}
			}
		}
	}
	return list, cnt
}

func (s *DbUtils) GetIdByVerifyKey(vKey string, addr string) (id int, err error) {
	var exist bool
	s.JsonDb.Clients.Range(func(key, value interface{}) bool {
		v := value.(*Client)
		v.RLock()
		match := common.Getverifyval(v.VerifyKey) == vKey && v.Status
		v.RUnlock()
		if match {
			v.Lock()
			if common.Getverifyval(v.VerifyKey) != vKey || !v.Status {
				v.Unlock()
				return true
			}
			v.Addr = common.GetIpByAddr(addr)
			v.Unlock()
			id = v.Id
			exist = true
			return false
		}
		return true
	})
	if exist {
		return
	}
	return 0, errors.New("not found")
}

// Check quotas and shared secret/P2P names while holding taskMu, so a batch
// of simultaneous registrations cannot all consume the last available slot.
func (s *DbUtils) checkTask(t *Tunnel, prev *Tunnel) error {
	secret := t.Mode == "secret" || t.Mode == "p2p"
	if secret && strings.TrimSpace(t.Password) == "" {
		return errors.New("a non-blank password is required for secret and P2P tasks")
	}
	var limit int
	if t.Client != nil && (prev == nil || prev.Client == nil || prev.Client.Id != t.Client.Id) {
		t.Client.RLock()
		limit = t.Client.MaxTunnelNum
		t.Client.RUnlock()
	}
	if !secret && limit == 0 {
		return nil
	}
	count := 0
	var err error
	s.JsonDb.Tasks.Range(func(_, value any) bool {
		v := value.(*Tunnel)
		if v.Id == t.Id {
			return true
		}
		if secret && (v.Mode == "secret" || v.Mode == "p2p") && v.Password == t.Password {
			err = errors.New("secret mode keys must be unique")
			return false
		}
		if limit != 0 && v.Client != nil && v.Client.Id == t.Client.Id {
			count++
			if count >= limit {
				err = errors.New("the number of tunnels exceeds the limit")
				return false
			}
		}
		return true
	})
	return err
}

func (s *DbUtils) NewTask(t *Tunnel) error {
	db := s.JsonDb
	db.taskMu.Lock()
	defer db.taskMu.Unlock()
	if _, exists := db.Tasks.Load(t.Id); exists {
		return errors.New("task id already in use")
	}
	if err := s.checkTask(t, nil); err != nil {
		return err
	}
	t.Flow = new(Flow)
	db.Tasks.Store(t.Id, t)
	if !t.NoStore {
		if err := db.StoreTasksToJsonFile(); err != nil {
			db.Tasks.Delete(t.Id)
			return err
		}
	}
	return nil
}

func (s *DbUtils) UpdateTask(t *Tunnel) error {
	return s.ReplaceTask(t, nil)
}

// ReplaceTask checks the proposed owner and credentials before changing the
// listener. Only registration changes take taskMu, never forwarded traffic.
// prepare must not call another task mutation method.
func (s *DbUtils) ReplaceTask(t *Tunnel, prepare func() error) error {
	db := s.JsonDb
	db.taskMu.Lock()
	defer db.taskMu.Unlock()
	previous, err := s.GetTask(t.Id)
	if err != nil {
		return err
	}
	if previous != t {
		if err := s.checkTask(t, previous); err != nil {
			return err
		}
		if prepare != nil {
			if err := prepare(); err != nil {
				return err
			}
		}
		db.Tasks.Store(t.Id, t)
	}
	if !t.NoStore {
		if err := db.StoreTasksToJsonFile(); err != nil {
			db.Tasks.Store(t.Id, previous)
			return err
		}
	}
	return nil
}

func (s *DbUtils) DelTask(id int) error {
	db := s.JsonDb
	db.taskMu.Lock()
	defer db.taskMu.Unlock()
	if v, ok := db.Tasks.LoadAndDelete(id); ok && !v.(*Tunnel).NoStore {
		if err := db.StoreTasksToJsonFile(); err != nil {
			db.Tasks.Store(id, v)
			return err
		}
	}
	return nil
}

// md5 password
func (s *DbUtils) GetTaskByMd5Password(p string) (t *Tunnel) {
	s.JsonDb.Tasks.Range(func(key, value interface{}) bool {
		v := value.(*Tunnel)
		if (v.Mode == "secret" || v.Mode == "p2p") && strings.TrimSpace(v.Password) != "" && crypt.Md5(v.Password) == p {
			t = v
			return false
		}
		return true
	})
	return
}

func (s *DbUtils) GetTask(id int) (t *Tunnel, err error) {
	if v, ok := s.JsonDb.Tasks.Load(id); ok {
		t = v.(*Tunnel)
		return
	}
	err = errors.New("not found")
	return
}

func (s *DbUtils) DelHost(id int) error {
	db := s.JsonDb
	db.hostMu.Lock()
	v, ok := db.Hosts.LoadAndDelete(id)
	if ok {
		db.routes.Store((*hostIndex)(nil))
	}
	db.hostMu.Unlock()
	if ok && !v.(*Host).NoStore {
		return db.StoreHostToJsonFile()
	}
	return nil
}

func (s *DbUtils) IsHostExist(h *Host) bool {
	var exist bool
	s.JsonDb.Hosts.Range(func(key, value interface{}) bool {
		v := value.(*Host)
		if v.Id != h.Id && v.Host == h.Host && h.Location == v.Location && (v.Scheme == "all" || v.Scheme == h.Scheme) {
			exist = true
			return false
		}
		return true
	})
	return exist
}

func (s *DbUtils) NewHost(t *Host) error {
	return s.saveHost(t, false)
}

// UpdateHost publishes a replacement. Existing requests can finish using the
// previous configuration without mixing credentials, targets or locations.
func (s *DbUtils) UpdateHost(t *Host) error {
	return s.saveHost(t, true)
}

func (s *DbUtils) saveHost(t *Host, update bool) error {
	db := s.JsonDb
	if t.Location == "" {
		t.Location = "/"
	}
	db.hostMu.Lock()
	old, exists := db.Hosts.Load(t.Id)
	if exists != update {
		db.hostMu.Unlock()
		return errors.New("host id has changed")
	}
	if s.IsHostExist(t) {
		db.hostMu.Unlock()
		return errors.New("host has exist")
	}
	if update {
		prev := old.(*Host)
		t.Flow, t.NoStore, t.IsClose = prev.Flow, prev.NoStore, prev.IsClose
	} else {
		t.Flow = new(Flow)
	}
	defer db.hostMu.Unlock()
	// Existing routes can continue serving until the replacement is saved.
	db.Hosts.Store(t.Id, t)
	if !t.NoStore {
		if err := db.StoreHostToJsonFile(); err != nil {
			if update {
				db.Hosts.Store(t.Id, old)
			} else {
				db.Hosts.Delete(t.Id)
			}
			return err
		}
	}
	db.routes.Store((*hostIndex)(nil))
	return nil
}

func (s *DbUtils) GetHost(start, length int, id int, search string) ([]*Host, int) {
	list := make([]*Host, 0)
	var cnt int
	keys := GetMapKeys(&s.JsonDb.Hosts, false, "", "")
	for _, key := range keys {
		if value, ok := s.JsonDb.Hosts.Load(key); ok {
			v := value.(*Host)
			if search != "" && !(v.Id == common.GetIntNoErrByStr(search) || strings.Contains(v.Host, search) || strings.Contains(v.Remark, search)) {
				continue
			}
			if id == 0 || v.Client.Id == id {
				cnt++
				if start--; start < 0 {
					if length--; length >= 0 {
						list = append(list, v)
					}
				}
			}
		}
	}
	return list, cnt
}

func (s *DbUtils) DelClient(id int) error {
	s.JsonDb.clientMu.Lock()
	defer s.JsonDb.clientMu.Unlock()
	if v, ok := s.JsonDb.Clients.LoadAndDelete(id); ok {
		c := v.(*Client)
		if !c.NoStore {
			if err := s.JsonDb.StoreClientsToJsonFile(); err != nil {
				s.JsonDb.Clients.Store(id, c)
				return err
			}
		}
		if c.Rate != nil {
			c.Rate.Stop()
		}
	}
	return nil
}

func (s *DbUtils) NewClient(c *Client) error {
	if c == nil {
		return errors.New("missing client")
	}
	s.JsonDb.clientMu.Lock()
	defer s.JsonDb.clientMu.Unlock()
	if c.Id == 0 {
		for {
			c.Id = int(s.JsonDb.GetClientId())
			if _, exists := s.JsonDb.Clients.Load(c.Id); !exists {
				break
			}
		}
	} else if _, exists := s.JsonDb.Clients.Load(c.Id); exists {
		return errors.New("client id already in use")
	}
	if c.WebUserName != "" && !s.VerifyUserName(c.WebUserName, c.Id) {
		return errors.New("web login username duplicate, please reset")
	}
	if c.VerifyKey == "" {
		for {
			c.VerifyKey = crypt.GetRandomString(16)
			if c.VerifyKey == "" {
				return errors.New("could not generate a client key")
			}
			if s.VerifyVkey(c.VerifyKey, c.Id) {
				break
			}
		}
	} else if strings.TrimSpace(c.VerifyKey) == "" {
		return errors.New("client key must not be blank")
	} else if !s.VerifyVkey(c.VerifyKey, c.Id) {
		return errors.New("Vkey duplicate, please reset")
	}
	if c.Cnf == nil {
		c.Cnf = new(Config)
	}
	c.Rate = nil
	if err := c.SetRateLimit(c.RateLimit); err != nil {
		return err
	}
	if c.Flow == nil {
		c.Flow = new(Flow)
	}
	s.JsonDb.Clients.Store(c.Id, c)
	if !c.NoStore {
		if err := s.JsonDb.StoreClientsToJsonFile(); err != nil {
			s.JsonDb.Clients.CompareAndDelete(c.Id, c)
			c.Rate.Stop()
			return err
		}
	}
	return nil
}

func (s *DbUtils) VerifyVkey(vkey string, id int) (res bool) {
	res = true
	s.JsonDb.Clients.Range(func(key, value interface{}) bool {
		v := value.(*Client)
		v.RLock()
		defer v.RUnlock()
		if v.VerifyKey == vkey && v.Id != id {
			res = false
			return false
		}
		return true
	})
	return res
}

func (s *DbUtils) VerifyUserName(username string, id int) (res bool) {
	res = true
	s.JsonDb.Clients.Range(func(key, value interface{}) bool {
		v := value.(*Client)
		v.RLock()
		defer v.RUnlock()
		if v.WebUserName == username && v.Id != id {
			res = false
			return false
		}
		return true
	})
	return res
}

// EditClient checks changes against the same registry lock used by NewClient.
// The input only contains submitted settings. Live counters and the limiter
// must stay attached to the existing client.
func (s *DbUtils) EditClient(id int, next *Client, admin, allowRename bool) error {
	s.JsonDb.clientMu.Lock()
	defer s.JsonDb.clientMu.Unlock()
	current, err := s.GetClient(id)
	if err != nil {
		return err
	}
	if next == nil || next.Cnf == nil || (admin && next.Flow == nil) {
		return errors.New("incomplete client settings")
	}
	if (admin || allowRename) && next.WebUserName != "" && !s.VerifyUserName(next.WebUserName, id) {
		return errors.New("web login username duplicate, please reset")
	}
	if admin {
		if strings.TrimSpace(next.VerifyKey) == "" {
			return errors.New("client key must not be blank")
		}
		if !s.VerifyVkey(next.VerifyKey, id) {
			return errors.New("Vkey duplicate, please reset")
		}
	}
	current.Lock()
	if admin {
		if err := current.SetRateLimit(next.RateLimit); err != nil {
			current.Unlock()
			return err
		}
		current.VerifyKey = next.VerifyKey
		current.Flow.SetLimit(next.Flow.FlowLimit)
		current.MaxConn = next.MaxConn
		current.MaxTunnelNum = next.MaxTunnelNum
	}
	current.Remark = next.Remark
	*current.Cnf = *next.Cnf
	if admin || allowRename {
		current.WebUserName = next.WebUserName
	}
	current.WebPassword = next.WebPassword
	current.ConfigConnAllow = next.ConfigConnAllow
	current.Unlock()
	if !current.NoStore {
		return s.JsonDb.StoreClientsToJsonFile()
	}
	return nil
}

func (s *DbUtils) SetClientStatus(id int, enabled bool) error {
	s.JsonDb.clientMu.Lock()
	defer s.JsonDb.clientMu.Unlock()
	client, err := s.GetClient(id)
	if err != nil {
		return err
	}
	client.Lock()
	if enabled && strings.TrimSpace(client.VerifyKey) == "" {
		client.Unlock()
		return errors.New("client key must not be blank")
	}
	client.Status = enabled
	client.Unlock()
	if !client.NoStore {
		return s.JsonDb.StoreClientsToJsonFile()
	}
	return nil
}

func (s *DbUtils) UpdateClient(t *Client) error {
	if err := t.SetRateLimit(t.RateLimit); err != nil {
		return err
	}
	s.JsonDb.Clients.Store(t.Id, t)
	return nil
}

func (s *DbUtils) IsPubClient(id int) bool {
	client, err := s.GetClient(id)
	if err == nil {
		return client.NoDisplay
	}
	return false
}

func (s *DbUtils) GetClient(id int) (c *Client, err error) {
	if v, ok := s.JsonDb.Clients.Load(id); ok {
		c = v.(*Client)
		return
	}
	err = errors.New("未找到客户端")
	return
}

func (s *DbUtils) GetClientIdByVkey(vkey string) (id int, err error) {
	var exist bool
	s.JsonDb.Clients.Range(func(key, value interface{}) bool {
		v := value.(*Client)
		v.RLock()
		defer v.RUnlock()
		if crypt.Md5(v.VerifyKey) == vkey {
			exist = true
			id = v.Id
			return false
		}
		return true
	})
	if exist {
		return
	}
	err = errors.New("未找到客户端")
	return
}

func (s *DbUtils) GetHostById(id int) (h *Host, err error) {
	if v, ok := s.JsonDb.Hosts.Load(id); ok {
		h = v.(*Host)
		return
	}
	err = errors.New("The host could not be parsed")
	return
}
