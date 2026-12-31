package file

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/rate"
	"github.com/pkg/errors"
)

type Flow struct {
	ExportFlow int64
	InletFlow  int64
	FlowLimit  int64
	sync.RWMutex
}

func (s *Flow) Add(in, out int64) {
	s.Lock()
	defer s.Unlock()
	s.InletFlow += in
	s.ExportFlow += out
}

// FlowSnapshot keeps the values coherent without copying a live mutex.
type FlowSnapshot struct {
	ExportFlow int64
	InletFlow  int64
	FlowLimit  int64
}

func (s *Flow) Snapshot() FlowSnapshot {
	s.RLock()
	defer s.RUnlock()
	return FlowSnapshot{s.ExportFlow, s.InletFlow, s.FlowLimit}
}

func (s *Flow) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.Snapshot())
}

func (s *Flow) SetTotals(in, out int64) {
	s.Lock()
	s.InletFlow, s.ExportFlow = in, out
	s.Unlock()
}

func (s *Flow) SetLimit(limit int64) {
	s.Lock()
	s.FlowLimit = limit
	s.Unlock()
}

type Config struct {
	U        string
	P        string
	Compress bool
	Crypt    bool
}

type Client struct {
	Cnf             *Config
	Id              int        //id
	VerifyKey       string     //verify key
	Addr            string     //the ip of client
	Remark          string     //remark
	Status          bool       //is allow connect
	IsConnect       bool       //is the client connect
	RateLimit       int        //rate /kb
	Flow            *Flow      //flow setting
	Rate            *rate.Rate //rate limit
	NoStore         bool       //no store to file
	NoDisplay       bool       //no display on web
	MaxConn         int        //the max connection num of client allow
	NowConn         int32      //the connection num of now
	WebUserName     string     //the username of web login
	WebPassword     string     //the password of web login
	ConfigConnAllow bool       //is allow connected by config file
	MaxTunnelNum    int
	Version         string
	sync.RWMutex
}

func NewClient(vKey string, noStore bool, noDisplay bool) *Client {
	return &Client{
		Cnf:       new(Config),
		Id:        0,
		VerifyKey: vKey,
		Addr:      "",
		Remark:    "",
		Status:    true,
		IsConnect: false,
		RateLimit: 0,
		Flow:      new(Flow),
		Rate:      nil,
		NoStore:   noStore,
		RWMutex:   sync.RWMutex{},
		NoDisplay: noDisplay,
	}
}

// SetRateLimit converts the configured KiB/s once and keeps the same limiter
// for active connections when the client is edited.
func (s *Client) SetRateLimit(kib int) error {
	if kib < 0 || int64(kib) > math.MaxInt64/1024 {
		return errors.New("invalid rate limit")
	}
	s.RateLimit = kib
	if s.Rate == nil {
		s.Rate = rate.NewRate(int64(kib) * 1024)
		s.Rate.Start()
	} else {
		s.Rate.SetLimit(int64(kib) * 1024)
	}
	return nil
}

func (s *Client) AddConn() {
	atomic.AddInt32(&s.NowConn, -1)
}

func (s *Client) ConnCount() int32 {
	return atomic.LoadInt32(&s.NowConn)
}

func (s *Client) GetConn() bool {
	s.RLock()
	defer s.RUnlock()
	for {
		n := s.ConnCount()
		if s.MaxConn != 0 && int(n) >= s.MaxConn {
			return false
		}
		if atomic.CompareAndSwapInt32(&s.NowConn, n, n+1) {
			return true
		}
	}
}

func (s *Client) Config() Config {
	s.RLock()
	defer s.RUnlock()
	return *s.Cnf
}

// Shadow NowConn so the encoder never reads it non-atomically.
func (s *Client) MarshalJSON() ([]byte, error) {
	type wire Client
	s.RLock()
	defer s.RUnlock()
	return json.Marshal(struct {
		*wire
		NowConn int32
	}{(*wire)(s), s.ConnCount()})
}

func (s *Client) HasTunnel(t *Tunnel) (exist bool) {
	GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
		v := value.(*Tunnel)
		if v.Client.Id == s.Id && v.Port == t.Port && t.Port != 0 {
			exist = true
			return false
		}
		return true
	})
	return
}

func (s *Client) GetTunnelNum() (num int) {
	GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
		v := value.(*Tunnel)
		if v.Client.Id == s.Id {
			num++
		}
		return true
	})
	return
}

func (s *Client) HasHost(h *Host) bool {
	var has bool
	GetDb().JsonDb.Hosts.Range(func(key, value interface{}) bool {
		v := value.(*Host)
		if v.Client.Id == s.Id && v.Host == h.Host && h.Location == v.Location {
			has = true
			return false
		}
		return true
	})
	return has
}

type Tunnel struct {
	Id           int
	Port         int
	ServerIp     string
	Mode         string
	Status       bool
	RunStatus    bool
	Client       *Client
	Ports        string
	Flow         *Flow
	Password     string
	Remark       string
	TargetAddr   string
	NoStore      bool
	LocalPath    string
	StripPre     string
	Target       *Target
	MultiAccount *MultiAccount
	Health
	sync.RWMutex
}

func (s *Tunnel) Enabled() bool {
	s.RLock()
	defer s.RUnlock()
	return s.Status
}

func (s *Tunnel) MarshalJSON() ([]byte, error) {
	type wire Tunnel
	s.RLock()
	defer s.RUnlock()
	return json.Marshal((*wire)(s))
}

type Health struct {
	HealthCheckTimeout  int
	HealthMaxFail       int
	HealthCheckInterval int
	HealthNextTime      time.Time
	HealthMap           map[string]int
	HttpHealthUrl       string
	HealthRemoveArr     []string
	HealthCheckType     string
	HealthCheckTarget   string
	sync.RWMutex
}

type Host struct {
	Id           int
	Host         string //host
	HeaderChange string //header change
	HostChange   string //host change
	Location     string //url router
	Remark       string //remark
	Scheme       string //http https all
	CertFilePath string
	KeyFilePath  string
	NoStore      bool
	IsClose      bool
	Flow         *Flow
	Client       *Client
	Target       *Target //目标
	Health       `json:"-"`
	sync.RWMutex
}

type Target struct {
	nowIndex   int
	TargetStr  string
	TargetArr  []string
	LocalProxy bool
	sync.RWMutex
}

type MultiAccount struct {
	AccountMap map[string]string // multi account and pwd
}

// Target health changes, round robin selection and persistence share one lock.
func (s *Target) MarshalJSON() ([]byte, error) {
	type wire Target
	s.RLock()
	defer s.RUnlock()
	return json.Marshal((*wire)(s))
}

func (s *Target) SetHealth(h *Health, addr string, online bool) {
	if s == nil || addr == "" || !strings.Contains(s.TargetStr, addr) {
		return
	}
	s.Lock()
	defer s.Unlock()
	if s.TargetArr == nil {
		s.TargetArr = common.TrimArr(strings.Split(s.TargetStr, "\n"))
	}
	if online {
		if common.IsArrContains(h.HealthRemoveArr, addr) {
			h.HealthRemoveArr = common.RemoveArrVal(h.HealthRemoveArr, addr)
			if !common.IsArrContains(s.TargetArr, addr) {
				s.TargetArr = append(s.TargetArr, addr)
			}
		}
	} else if common.IsArrContains(s.TargetArr, addr) {
		s.TargetArr = common.RemoveArrVal(s.TargetArr, addr)
		if !common.IsArrContains(h.HealthRemoveArr, addr) {
			h.HealthRemoveArr = append(h.HealthRemoveArr, addr)
		}
	}
}

func (s *Target) GetRandomTarget() (string, error) {
	s.Lock()
	defer s.Unlock()
	if s.TargetArr == nil {
		s.TargetArr = strings.Split(s.TargetStr, "\n")
	}
	if len(s.TargetArr) == 1 {
		return s.TargetArr[0], nil
	}
	if len(s.TargetArr) == 0 {
		return "", errors.New("all inward-bending targets are offline")
	}
	if s.nowIndex >= len(s.TargetArr)-1 {
		s.nowIndex = -1
	}
	s.nowIndex++
	return s.TargetArr[s.nowIndex], nil
}
