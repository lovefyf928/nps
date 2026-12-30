package conn

import (
	"io"

	"github.com/golang/snappy"
)

type SnappyConn struct {
	w *snappy.Writer
	r *snappy.Reader
	c io.Closer
}

func NewSnappyConn(conn io.ReadWriteCloser) *SnappyConn {
	// Tunnel writes must be sent immediately. A buffered writer followed by a
	// Flush on every write would allocate an extra 64 KiB per connection.
	return &SnappyConn{w: snappy.NewWriter(conn), r: snappy.NewReader(conn), c: conn}
}

func (s *SnappyConn) Write(b []byte) (int, error) {
	return s.w.Write(b)
}

func (s *SnappyConn) Read(b []byte) (int, error) {
	return s.r.Read(b)
}

func (s *SnappyConn) Close() error {
	// The writer holds no buffered data. Do not race a pending Write by
	// flushing it again from the goroutine closing the connection.
	return s.c.Close()
}
