package common

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/astaxie/beego/logs"
)

func TestPrivateServiceLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service", "nps.log")
	logs.Reset()
	defer logs.Reset()
	if err := SetFileLogger(path); err != nil {
		t.Fatal(err)
	}
	for name, expected := range map[string]os.FileMode{path: 0600, filepath.Dir(path): 0700} {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if !IsWindows() && info.Mode().Perm() != expected {
			t.Errorf("got %o for %s, want %o", info.Mode().Perm(), name, expected)
		}
	}
}

func TestTraceLevel(t *testing.T) {
	level := logs.GetBeeLogger().GetLevel()
	defer logs.SetLevel(level)
	SetLogLevel("3")
	if TraceEnabled() {
		t.Fatal("trace enabled for error logging")
	}
	SetLogLevel("7")
	if !TraceEnabled() {
		t.Fatal("trace disabled for debug logging")
	}
}

func TestConcurrentLogTail(t *testing.T) {
	store := new(StoreMsg)
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				store.WriteMsg(time.Now(), fmt.Sprintf("日志 %d-%d", id, i), 0)
				got := GetLogMsg()
				if len(got) > MaxMsgLen || !utf8.ValidString(got) {
					t.Error("invalid log tail")
					return
				}
			}
		}(n)
	}
	wg.Wait()
	store.WriteMsg(time.Now(), strings.Repeat("测试", MaxMsgLen)+"end", 0)
	got := GetLogMsg()
	if len(got) > MaxMsgLen || !utf8.ValidString(got) || !strings.HasSuffix(got, "end\r\n") {
		t.Error("long record not bounded")
	}
}
