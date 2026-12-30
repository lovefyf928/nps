package rate

import (
	"io"
	"sync"
)

type rateConn struct {
	conn   io.ReadWriteCloser
	rate   *Rate
	closed chan struct{}
	once   sync.Once
}

func NewRateConn(conn io.ReadWriteCloser, rate *Rate) io.ReadWriteCloser {
	if rate == nil {
		return conn
	}
	return &rateConn{conn: conn, rate: rate, closed: make(chan struct{})}
}

func (s *rateConn) Read(b []byte) (int, error) {
	n, err := s.conn.Read(b)
	if n > 0 {
		if !s.rate.wait(int64(n), s.closed) {
			return 0, io.ErrClosedPipe
		}
		s.rate.record(int64(n))
	}
	return n, err
}

func (s *rateConn) Write(b []byte) (int, error) {
	if !s.rate.wait(int64(len(b)), s.closed) {
		return 0, io.ErrClosedPipe
	}
	n, err := s.conn.Write(b)
	s.rate.record(int64(n))
	if n < len(b) {
		s.rate.ReturnBucket(int64(len(b) - n))
	}
	return n, err
}

func (s *rateConn) Close() (err error) {
	s.once.Do(func() {
		close(s.closed)
		err = s.conn.Close()
	})
	return
}
