package nps_mux

import (
	"bufio"
	"errors"
	"log"
	"math"
	"net"
	"os"
	"sync/atomic"
	"time"
)

const (
	muxPingFlag uint8 = iota
	muxNewConnOk
	muxNewConnFail
	muxNewMsg
	muxNewMsgPart
	muxMsgSendOk
	muxNewConn
	muxConnClose
	muxPingReturn
	muxPing            int32 = -1
	maximumSegmentSize       = poolSizeWindow
	maximumWindowSize        = 1 << 27 // 1<<31-1 TCP slide window size is very large,
	// we use 128M, reduce memory usage
)

type Mux struct {
	latency            uint64 // we store latency in bits, but it's float64
	conn               net.Conn
	connMap            *connMap
	id                 int32
	closeChan          chan struct{}
	closed             uint32
	counter            *latencyCounter
	bw                 *bandwidth
	pingCheckTime      uint32 // we check the ping per 5s
	pingCheckThreshold uint32
	writeQueue         priorityQueue
	newConnQueue       connQueue
}

func NewMux(c net.Conn, connType string, pingCheckThreshold int) *Mux {
	fd, err := getConnFd(c)
	if err != nil {
		log.Println(err)
	}
	var checkThreshold uint32
	if pingCheckThreshold <= 0 {
		if connType == "kcp" {
			checkThreshold = 20
		} else {
			checkThreshold = 60
		}
	} else {
		checkThreshold = uint32(pingCheckThreshold)
	}
	m := &Mux{
		conn:               c,
		connMap:            NewConnMap(),
		id:                 0,
		closeChan:          make(chan struct{}),
		bw:                 NewBandwidth(fd),
		pingCheckThreshold: checkThreshold,
		counter:            newLatencyCounter(),
	}
	m.writeQueue.New()
	m.newConnQueue.New()
	go m.readSession()
	go m.ping()
	go m.writeSession()
	return m
}

// IsClosed can be called while another goroutine is closing the transport.
func (s *Mux) IsClosed() bool {
	select {
	case <-s.closeChan:
		return true
	default:
		return false
	}
}

var errClosed = errors.New("the mux has closed")

func (s *Mux) NewConn() (*conn, error) {
	if s.IsClosed() {
		return nil, errClosed
	}
	c := NewConn(s.getId(), s)
	if !s.connMap.Set(c.connId, c) {
		return nil, errClosed
	}
	s.sendInfo(muxNewConn, c.connId, nil)
	timer := time.NewTimer(2 * time.Minute)
	defer timer.Stop()
	select {
	case ok := <-c.ready:
		if ok {
			return c, nil
		}
	case <-timer.C:
	case <-s.closeChan:
		c.Close()
		return nil, errClosed
	}
	c.Close()
	return nil, errors.New("mux: stream open refused or timed out")
}

func (s *Mux) Accept() (net.Conn, error) {
	for {
		c := s.newConnQueue.Pop()
		if c == nil {
			return nil, errClosed
		}
		if c.closed() {
			continue
		}
		s.sendInfo(muxNewConnOk, c.connId, nil)
		return c, nil
	}
}

func (s *Mux) Addr() net.Addr { return s.conn.LocalAddr() }

func (s *Mux) sendInfo(flag uint8, id int32, data interface{}) {
	if s.IsClosed() {
		return
	}
	p := muxPack.Get()
	if err := p.Set(flag, id, data); err != nil {
		muxPack.Put(p)
		s.Close()
		return
	}
	if !s.writeQueue.Push(p) {
		muxPack.Put(p)
	}
}

// Batch only frames that are ready now. A lone request is flushed immediately
// and a busy tunnel uses fewer writes without adding a timer to the hot path.
func (s *Mux) writeSession() {
	defer s.Close()
	w := bufio.NewWriterSize(s.conn, 32<<10)
	for {
		p := s.writeQueue.Pop(true)
		if p == nil {
			return
		}
		for i := 0; p != nil; i++ {
			err := p.Pack(w)
			muxPack.Put(p)
			if err != nil {
				return
			}
			if i == 31 {
				break
			}
			p = s.writeQueue.Pop(false)
		}
		if w.Flush() != nil {
			return
		}
	}
}

func (s *Mux) ping() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		now, _ := time.Now().UTC().MarshalText()
		s.sendInfo(muxPingFlag, muxPing, now)
		select {
		case <-s.closeChan:
			return
		case <-ticker.C:
		}
		if atomic.AddUint32(&s.pingCheckTime, 1) > s.pingCheckThreshold+1 {
			s.Close()
			return
		}
	}
}

func (s *Mux) readSession() {
	defer s.Close()
	if s.bw.fd != nil {
		defer s.bw.fd.Close()
	}
	r := bufio.NewReaderSize(s.conn, 32<<10)
	var p muxPackager
	for !s.IsClosed() {
		s.bw.StartRead()
		n, err := p.UnPack(r)
		if err != nil {
			p.reset()
			return
		}
		s.bw.SetCopySize(n)
		s.dispatch(&p)
		p.reset()
	}
}

func (s *Mux) dispatch(p *muxPackager) {
	switch p.flag {
	case muxNewConn:
		c := NewConn(p.id, s)
		if s.connMap.Set(c.connId, c) {
			s.newConnQueue.Push(c)
		} else {
			s.sendInfo(muxNewConnFail, p.id, nil)
		}
		return
	case muxPingFlag:
		s.sendInfo(muxPingReturn, muxPing, p.content)
		return
	case muxPingReturn:
		atomic.StoreUint32(&s.pingCheckTime, 0)
		var then time.Time
		if then.UnmarshalText(p.content) == nil {
			if latency := time.Since(then).Seconds(); latency > 0 {
				atomic.StoreUint64(&s.latency, math.Float64bits(s.counter.Latency(latency)))
			}
		}
		return
	}
	c, ok := s.connMap.Get(p.id)
	if !ok || c.closed() {
		return
	}
	switch p.flag {
	case muxNewMsg, muxNewMsgPart:
		// Ownership of the payload moves to the receive window until read.
		data := p.content
		p.content = nil
		c.receiveWindow.Write(data, uint16(len(data)), p.flag == muxNewMsgPart, p.id)
	case muxNewConnOk, muxNewConnFail:
		select {
		case c.ready <- p.flag == muxNewConnOk:
		default:
		}
	case muxMsgSendOk:
		c.sendWindow.SetSize(p.window)
	case muxConnClose:
		c.sendWindow.CloseWindow()
		c.receiveWindow.Stop()
	}
}

func (s *Mux) Close() error {
	if !atomic.CompareAndSwapUint32(&s.closed, 0, 1) {
		return nil
	}
	close(s.closeChan)
	s.writeQueue.Stop()
	s.newConnQueue.Stop()
	s.connMap.Close()
	return s.conn.Close()
}

func (s *Mux) getId() int32 {
	for {
		last := atomic.LoadInt32(&s.id)
		next := last + 1
		if next <= 0 {
			next = 1
		}
		if atomic.CompareAndSwapInt32(&s.id, last, next) {
			if _, used := s.connMap.Get(next); !used {
				return next
			}
		}
	}
}

type bandwidth struct {
	readBandwidth uint64 // store in bits, but it's float64
	readStart     time.Time
	lastReadStart time.Time
	bufLength     uint32
	fd            *os.File
	calcThreshold uint32
}

func NewBandwidth(fd *os.File) *bandwidth {
	return &bandwidth{fd: fd}
}

func (Self *bandwidth) StartRead() {
	if Self.readStart.IsZero() {
		Self.readStart = time.Now()
	}
	if Self.bufLength >= Self.calcThreshold {
		Self.lastReadStart, Self.readStart = Self.readStart, time.Now()
		Self.calcBandWidth()
	}
}

func (Self *bandwidth) SetCopySize(n uint16) {
	Self.bufLength += uint32(n)
}

func (Self *bandwidth) calcBandWidth() {
	t := Self.readStart.Sub(Self.lastReadStart)
	bufferSize, err := sysGetSock(Self.fd)
	if err != nil {
		log.Println(err)
		Self.bufLength = 0
		return
	}
	if Self.bufLength >= uint32(bufferSize) {
		atomic.StoreUint64(&Self.readBandwidth, math.Float64bits(float64(Self.bufLength)/t.Seconds()))
		// calculate the whole socket buffer, the time meaning to fill the buffer
	} else {
		Self.calcThreshold = uint32(bufferSize)
	}
	// socket buffer size is bigger than bufLength, so we don't calculate it
	Self.bufLength = 0
}

func (Self *bandwidth) Get() (bw float64) {
	// The zero value, 0 for numeric types
	bw = math.Float64frombits(atomic.LoadUint64(&Self.readBandwidth))
	if bw <= 0 {
		bw = 0
	}
	return
}

const counterBits = 4
const counterMask = 1<<counterBits - 1

func newLatencyCounter() *latencyCounter {
	return &latencyCounter{
		buf:     make([]float64, 1<<counterBits, 1<<counterBits),
		headMin: 0,
	}
}

type latencyCounter struct {
	buf []float64 //buf is a fixed length ring buffer,
	// if buffer is full, New value will replace the oldest one.
	headMin uint8 //head indicate the head in ring buffer,
	// in meaning, slot in list will be replaced;
	// min indicate this slot value is minimal in list.

	// we delineate the effective range with three times the minimum latency
	// average of effective latency for all current data as a mux latency
}

func (Self *latencyCounter) unpack(idxs uint8) (head, min uint8) {
	head = (idxs >> counterBits) & counterMask
	// we Set head is 4 bits
	min = idxs & counterMask
	return
}

func (Self *latencyCounter) pack(head, min uint8) uint8 {
	return head<<counterBits |
		min&counterMask
}

func (Self *latencyCounter) add(value float64) {
	head, min := Self.unpack(Self.headMin)
	Self.buf[head] = value
	if head == min {
		min = Self.minimal()
		//if head equals min, means the min slot already be replaced,
		// so we need to find another minimal value in the list,
		// and change the min indicator
	}
	if Self.buf[min] > value {
		min = head
	}
	head++
	Self.headMin = Self.pack(head, min)
}

func (Self *latencyCounter) minimal() (min uint8) {
	var val float64
	var i uint8
	for i = 0; i < counterMask; i++ {
		if Self.buf[i] > 0 {
			if val > Self.buf[i] {
				val = Self.buf[i]
				min = i
			}
		}
	}
	return
}

func (Self *latencyCounter) Latency(value float64) (latency float64) {
	Self.add(value)
	latency = Self.countSuccess()
	return
}

const lossRatio = 3

func (Self *latencyCounter) countSuccess() (successRate float64) {
	var i, success uint8
	_, min := Self.unpack(Self.headMin)
	for i = 0; i < counterMask; i++ {
		if Self.buf[i] <= lossRatio*Self.buf[min] && Self.buf[i] > 0 {
			success++
			successRate += Self.buf[i]
		}
	}
	// counting all the data in the ring buf, except zero
	successRate = successRate / float64(success)
	return
}
