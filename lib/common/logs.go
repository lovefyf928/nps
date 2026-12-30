package common

import (
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/astaxie/beego/logs"
)

const MaxMsgLen = 5000

var (
	logMu   sync.Mutex
	logMsgs = make([]byte, 0, 2*MaxMsgLen)
)

// The Beego adapters filter after formatting and caller lookup. Mirror the
// configured level at the logger so disabled messages skip that work.
func SetLogLevel(level string) {
	if n, err := strconv.Atoi(level); err == nil && n >= 0 && n <= logs.LevelDebug {
		logs.SetLevel(n)
	}
}

func TraceEnabled() bool { return logs.GetBeeLogger().GetLevel() >= logs.LevelDebug }

func init() {
	logs.Register("store", func() logs.Logger {
		return new(StoreMsg)
	})
}

func GetLogMsg() string {
	logMu.Lock()
	defer logMu.Unlock()
	b := logMsgs
	if len(b) > MaxMsgLen {
		b = b[len(b)-MaxMsgLen:]
	}
	for len(b) > 0 && !utf8.RuneStart(b[0]) {
		b = b[1:]
	}
	return string(b)
}

type StoreMsg struct {
}

func (lg *StoreMsg) Init(config string) error {
	return nil
}

func (lg *StoreMsg) WriteMsg(when time.Time, msg string, level int) error {
	m := when.Format("2006-01-02 15:04:05") + " " + msg + "\r\n"
	logMu.Lock()
	defer logMu.Unlock()
	if len(m) >= MaxMsgLen {
		m = m[len(m)-MaxMsgLen:]
		logMsgs = logMsgs[:0]
	} else if len(logMsgs)+len(m) > cap(logMsgs) {
		// Compact occasionally instead of copying the history on every write.
		n := copy(logMsgs, logMsgs[len(logMsgs)-MaxMsgLen:])
		logMsgs = logMsgs[:n]
	}
	logMsgs = append(logMsgs, m...)
	return nil
}

func (lg *StoreMsg) Destroy() {
	return
}

func (lg *StoreMsg) Flush() {
	return
}
