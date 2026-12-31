package goroutine

import (
	"io"
	"sync"

	"ehang.io/nps/lib/common"
	"ehang.io/nps/lib/file"
)

// Preserve the previous bound on active relays without nesting worker pools.
var relaySlots = make(chan struct{}, 100000)

// CopyConns uses the caller for one direction and one worker for the other.
// Closing either stream unblocks the other copy. Collect the byte counts only
// once both copies have finished.
func CopyConns(tunnel, peer io.ReadWriteCloser, flow *file.Flow) {
	relaySlots <- struct{}{}
	defer func() { <-relaySlots }()
	var once sync.Once
	closeBoth := func() {
		tunnel.Close()
		peer.Close()
	}
	var wg sync.WaitGroup
	var in int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		in, _ = common.CopyBuffer(tunnel, peer)
		once.Do(closeBoth)
	}()
	out, _ := common.CopyBuffer(peer, tunnel)
	once.Do(closeBoth)
	wg.Wait()
	if flow != nil {
		flow.Add(in, out)
	}
}
