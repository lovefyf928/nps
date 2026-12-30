package nps_mux

import (
	"io"
	"sync"
	"time"
)

// Publish the item and its queue links under the same lock. Only the writer
// consumes this queue. Retain ping priority and the original eight-open burst.
type priorityQueue struct {
	mu         sync.Mutex
	ready      *sync.Cond
	head, tail [3]*muxPackager
	opens      int
	stopped    bool
}

func (q *priorityQueue) New() { q.ready = sync.NewCond(&q.mu) }

func (q *priorityQueue) Push(p *muxPackager) bool {
	i := 2
	switch p.flag {
	case muxPingFlag, muxPingReturn:
		i = 0
	case muxNewConn, muxNewConnOk, muxNewConnFail:
		i = 1
	}
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return false
	}
	if last := q.tail[i]; last != nil {
		last.next = p
	} else {
		q.head[i] = p
	}
	q.tail[i] = p
	q.ready.Signal()
	q.mu.Unlock()
	return true
}

func (q *priorityQueue) popLocked() *muxPackager {
	i := 0
	switch {
	case q.head[0] != nil:
	case q.head[1] != nil && (q.opens < 8 || q.head[2] == nil):
		i = 1
		q.opens++
	case q.head[2] != nil:
		i = 2
		q.opens = 0
	default:
		return nil
	}
	p := q.head[i]
	q.head[i] = p.next
	p.next = nil
	if q.head[i] == nil {
		q.tail[i] = nil
	}
	return p
}

func (q *priorityQueue) Pop(wait bool) *muxPackager {
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.stopped {
		if p := q.popLocked(); p != nil || !wait {
			return p
		}
		q.ready.Wait()
	}
	return nil
}

func (q *priorityQueue) Stop() {
	q.mu.Lock()
	q.stopped = true
	q.ready.Broadcast()
	for p := q.popLocked(); p != nil; p = q.popLocked() {
		muxPack.Put(p)
	}
	q.mu.Unlock()
}

// A blocked Accept cannot stall traffic on other streams.
type connQueue struct {
	mu         sync.Mutex
	ready      *sync.Cond
	head, tail *conn
	stopped    bool
}

func (q *connQueue) New() { q.ready = sync.NewCond(&q.mu) }

func (q *connQueue) Push(c *conn) {
	q.mu.Lock()
	if !q.stopped {
		if q.tail == nil {
			q.head = c
		} else {
			q.tail.next = c
		}
		q.tail = c
		q.ready.Signal()
	}
	q.mu.Unlock()
}

func (q *connQueue) Pop() *conn {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.head == nil && !q.stopped {
		q.ready.Wait()
	}
	c := q.head
	if c != nil {
		q.head = c.next
		c.next = nil
		if q.head == nil {
			q.tail = nil
		}
	}
	return c
}

func (q *connQueue) Stop() {
	q.mu.Lock()
	q.head, q.tail = nil, nil
	q.stopped = true
	q.ready.Broadcast()
	q.mu.Unlock()
}

type listElement struct {
	Buf  []byte
	L    uint16
	Part bool
	next *listElement
}

func (e *listElement) Reset() { *e = listElement{} }

func (e *listElement) release() {
	windowBuff.Put(e.Buf)
	listEle.Put(e)
}

type receiveWindowQueue struct {
	mu         sync.Mutex
	head, tail *listElement
	length     uint32
	stopped    bool
	deadline   time.Time
	wake       chan struct{}
}

func newReceiveWindowQueue() *receiveWindowQueue {
	return &receiveWindowQueue{wake: make(chan struct{}, 1)}
}

func (q *receiveWindowQueue) Push(e *listElement) {
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		e.release()
		return
	}
	if q.tail == nil {
		q.head = e
		notify(q.wake)
	} else {
		q.tail.next = e
	}
	q.tail = e
	q.length += uint32(e.L)
	q.mu.Unlock()
}

func (q *receiveWindowQueue) Pop() (*listElement, error) {
	for {
		q.mu.Lock()
		if e := q.head; e != nil {
			q.head = e.next
			e.next = nil
			if q.head == nil {
				q.tail = nil
			}
			q.length -= uint32(e.L)
			q.mu.Unlock()
			return e, nil
		}
		stopped, deadline := q.stopped, q.deadline
		q.mu.Unlock()
		if stopped {
			return nil, io.EOF
		}
		if err := waitFor(q.wake, nil, deadline); err != nil {
			return nil, err
		}
	}
}

func (q *receiveWindowQueue) Len() uint32 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.length
}

// A remote close permits draining queued data. A local close releases it.
func (q *receiveWindowQueue) Stop(discard bool) {
	q.mu.Lock()
	q.stopped = true
	if discard {
		for q.head != nil {
			e := q.head
			q.head = e.next
			e.release()
		}
		q.tail = nil
		q.length = 0
	}
	notify(q.wake)
	q.mu.Unlock()
}

func (q *receiveWindowQueue) SetTimeOut(t time.Time) {
	q.mu.Lock()
	q.deadline = t
	notify(q.wake)
	q.mu.Unlock()
}

// The queue or send window is the source of truth. A single buffered signal
// suffices and never blocks the shared multiplexer's read loop.
func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

type deadlineError struct{}

func (deadlineError) Error() string   { return "mux: i/o timeout" }
func (deadlineError) Timeout() bool   { return true }
func (deadlineError) Temporary() bool { return true }

func waitFor(wake, closed <-chan struct{}, deadline time.Time) error {
	var timeout <-chan time.Time
	if !deadline.IsZero() {
		d := time.Until(deadline)
		if d <= 0 {
			return deadlineError{}
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-wake:
		return nil
	case <-closed:
		return io.ErrClosedPipe
	case <-timeout:
		return deadlineError{}
	}
}
