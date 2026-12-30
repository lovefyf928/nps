package main

import (
	"C"
	"ehang.io/nps/client"
	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/version"
	"github.com/astaxie/beego/logs"
	"sync"
)

var cl *client.TRPClient
var clMu sync.Mutex

//export StartClientByVerifyKey
func StartClientByVerifyKey(serverAddr, verifyKey, connType, proxyUrl *C.char) int {
	_ = logs.SetLogger("store")
	clMu.Lock()
	if cl != nil {
		cl.Close()
	}
	cl = client.NewRPClient(C.GoString(serverAddr), C.GoString(verifyKey), C.GoString(connType), C.GoString(proxyUrl), nil, 60)
	current := cl
	clMu.Unlock()
	current.Start()
	return 1
}

//export GetClientStatus
func GetClientStatus() int {
	return client.CurrentStatus()
}

//export CloseClient
func CloseClient() {
	clMu.Lock()
	defer clMu.Unlock()
	if cl != nil {
		cl.Close()
	}
}

//export Version
func Version() *C.char {
	return C.CString(version.VERSION)
}

//export Logs
func Logs() *C.char {
	return C.CString(common.GetLogMsg())
}

func main() {
	// Need a main function to make CGO compile package as C shared library
}
