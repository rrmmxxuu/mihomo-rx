package dialer

import (
	"context"
	"io"
	"net"
	"sync"
	"time"

	"github.com/metacubex/tfo-go"
)

var DisableTFO = false

type tfoConn struct {
	net.Conn // mihomo-rx: published once, under mu; read through conn()
	mu       sync.Mutex
	closed   bool // under mu
	dialed   chan bool
	cancel   context.CancelFunc
	ctx      context.Context
	dialFn   func(ctx context.Context, earlyData []byte) (net.Conn, error)
}

func (c *tfoConn) Dial(earlyData []byte) (err error) {
	conn, err := c.dialFn(c.ctx, earlyData)
	if err != nil {
		return
	}
	// mihomo-rx: Close and the publication are ordered by mu; a connection that
	// arrives after Close is closed here and the write reports the close
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return io.ErrClosedPipe
	}
	c.Conn = conn
	c.mu.Unlock()
	c.dialed <- true
	return err
}

// conn is the published connection, nil before the first write dials (mihomo-rx).
func (c *tfoConn) conn() net.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn
}

func (c *tfoConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *tfoConn) Read(b []byte) (n int, err error) {
	if c.isClosed() {
		return 0, io.ErrClosedPipe
	}
	conn := c.conn()
	if conn == nil {
		select {
		case <-c.ctx.Done():
			return 0, io.ErrUnexpectedEOF
		case <-c.dialed:
		}
		conn = c.conn()
	}
	return conn.Read(b)
}

func (c *tfoConn) Write(b []byte) (n int, err error) {
	if c.isClosed() {
		return 0, io.ErrClosedPipe
	}
	conn := c.conn()
	if conn == nil {
		if err := c.Dial(b); err != nil {
			return 0, err
		}
		return len(b), nil
	}

	return conn.Write(b)
}

func (c *tfoConn) Close() error {
	c.mu.Lock()
	c.closed = true
	conn := c.Conn
	c.mu.Unlock()
	c.cancel()
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (c *tfoConn) LocalAddr() net.Addr {
	conn := c.conn()
	if conn == nil {
		return &net.TCPAddr{}
	}
	return conn.LocalAddr()
}

func (c *tfoConn) RemoteAddr() net.Addr {
	conn := c.conn()
	if conn == nil {
		return &net.TCPAddr{}
	}
	return conn.RemoteAddr()
}

func (c *tfoConn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *tfoConn) SetReadDeadline(t time.Time) error {
	conn := c.conn()
	if conn == nil {
		return nil
	}
	return conn.SetReadDeadline(t)
}

func (c *tfoConn) SetWriteDeadline(t time.Time) error {
	conn := c.conn()
	if conn == nil {
		return nil
	}
	return conn.SetWriteDeadline(t)
}

func (c *tfoConn) Upstream() any {
	conn := c.conn()
	if conn == nil { // ensure return a nil interface not an interface with nil value
		return nil
	}
	return conn
}

func (c *tfoConn) NeedAdditionalReadDeadline() bool {
	return c.conn() == nil
}

func (c *tfoConn) NeedHandshake() bool {
	return c.conn() == nil
}

func (c *tfoConn) ReaderReplaceable() bool {
	return c.conn() != nil
}

func (c *tfoConn) WriterReplaceable() bool {
	return c.conn() != nil
}

func dialTFO(ctx context.Context, netDialer net.Dialer, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultTCPTimeout)
	dialer := tfo.Dialer{Dialer: netDialer, DisableTFO: false}
	return &tfoConn{
		dialed: make(chan bool, 1),
		cancel: cancel,
		ctx:    ctx,
		dialFn: func(ctx context.Context, earlyData []byte) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address, earlyData)
		},
	}, nil
}
