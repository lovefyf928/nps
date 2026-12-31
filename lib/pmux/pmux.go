// Package pmux shares a TCP port between NPC, web management, HTTP and HTTPS.
package pmux

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"ehang.io/nps/lib/common"
	"github.com/astaxie/beego/logs"
)

const acceptTimeout = 10 * time.Second

type PortMux struct {
	net.Listener
	managerHost string
	clientConn  chan *PortConn
	httpConn    chan *PortConn
	httpsConn   chan *PortConn
	managerConn chan *PortConn
	done        chan struct{}
	startOnce   sync.Once
	closeOnce   sync.Once
}

func NewPortMux(port int, managerHost string) *PortMux {
	m, err := Listen(net.JoinHostPort("0.0.0.0", strconv.Itoa(port)), managerHost)
	if err != nil {
		logs.Error(err)
	}
	return m
}

func Listen(addr, managerHost string) (*PortMux, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	m := &PortMux{
		Listener: l, managerHost: managerHost,
		clientConn: make(chan *PortConn), httpConn: make(chan *PortConn),
		httpsConn: make(chan *PortConn), managerConn: make(chan *PortConn),
		done: make(chan struct{}),
	}
	m.Start()
	return m, nil
}

func (m *PortMux) Start() error {
	m.startOnce.Do(func() { go m.accept() })
	return nil
}

func (m *PortMux) accept() {
	for {
		c, err := m.Listener.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			m.Close()
			return
		}
		go m.process(c)
	}
}

func (m *PortMux) process(c net.Conn) {
	c.SetReadDeadline(time.Now().Add(acceptTimeout))
	var prefix [3]byte
	if _, err := io.ReadFull(c, prefix[:]); err != nil {
		c.Close()
		return
	}
	first := prefix[:]
	var ch chan *PortConn
	more := false
	switch string(first) {
	case common.CONN_TEST:
		ch = m.clientConn
	case "CON", "DEL", "GET", "HEA", "OPT", "POS", "PUT", "TRA", "PAT":
		var host string
		var err error
		first, host, err = readHTTPPrefix(c, first)
		if err != nil {
			c.Close()
			return
		}
		ch = m.httpConn
		if m.managerHost != "" && common.GetIpByAddr(host) == m.managerHost {
			ch = m.managerConn
		}
	default:
		ch = m.httpsConn
		more = true
	}
	c.SetReadDeadline(time.Time{})
	timer := time.NewTimer(acceptTimeout)
	defer timer.Stop()
	select {
	case ch <- newPortConn(c, first, more):
		return
	case <-timer.C:
	case <-m.done:
	}
	c.Close()
}

// Preserve the original wire bytes, including any body or pipelined requests
// that the buffered reader already fetched. Read only up to the Host line.
func readHTTPPrefix(c io.Reader, first []byte) ([]byte, string, error) {
	r := bufio.NewReader(c)
	var buf bytes.Buffer
	buf.Write(first)
	for {
		start := buf.Len()
		for {
			part, err := r.ReadSlice('\n')
			if buf.Len()+len(part) > http.DefaultMaxHeaderBytes {
				return nil, "", io.ErrShortBuffer
			}
			buf.Write(part)
			if err == bufio.ErrBufferFull {
				continue
			}
			if err != nil {
				return nil, "", err
			}
			break
		}
		line := buf.Bytes()[start:]
		var host string
		if len(line) >= 5 && bytes.EqualFold(line[:5], []byte("Host:")) {
			host = strings.TrimSpace(string(line[5:]))
		} else if !bytes.Equal(line, []byte("\r\n")) && !bytes.Equal(line, []byte("\n")) {
			continue
		}
		buffered, _ := r.Peek(r.Buffered())
		buf.Write(buffered)
		return buf.Bytes(), host, nil
	}
}

func (m *PortMux) Close() (err error) {
	m.closeOnce.Do(func() {
		// Do not close the delivery channels while classifiers can send.
		close(m.done)
		err = m.Listener.Close()
	})
	return err
}

func (m *PortMux) listener(ch chan *PortConn) net.Listener {
	l := NewPortListener(ch, m.Listener.Addr())
	l.parent = m.done
	return l
}

func (m *PortMux) GetClientListener() net.Listener  { return m.listener(m.clientConn) }
func (m *PortMux) GetHttpListener() net.Listener    { return m.listener(m.httpConn) }
func (m *PortMux) GetHttpsListener() net.Listener   { return m.listener(m.httpsConn) }
func (m *PortMux) GetManagerListener() net.Listener { return m.listener(m.managerConn) }
