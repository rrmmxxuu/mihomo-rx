package outboundgroup

// Regression tests from the second rx8 code review (2026-12-10, Codex): each one first
// failed on 7d32a0fa.

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxFaultConn fails its failAt-th write (1-based) after writing short bytes of it.
type rxFaultConn struct {
	net.Conn
	writes atomic.Int32
	failAt int32
	short  int
	err    error
}

func (c *rxFaultConn) Write(b []byte) (int, error) {
	if c.writes.Add(1) != c.failAt {
		return c.Conn.Write(b)
	}
	n := c.short
	if n > len(b) {
		n = len(b)
	}
	if n > 0 {
		if _, err := c.Conn.Write(b[:n]); err != nil {
			return 0, err
		}
	}
	return n, c.err
}

func rxFaultDial(addr string, failAt int32, short int, err error) func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
	return func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		nc, e := rxTo(addr)(ctx, m)
		if e != nil {
			return nil, e
		}
		return &rxFaultConn{Conn: nc, failAt: failAt, short: short, err: err}, nil
	}
}

// Review 2, item 1: a write error after client bytes went to a relay route must not let
// the tunnel's generic retry dial again and resend them; the count is the real one.
func TestRXRelayWriteErrorStopsRetry(t *testing.T) {
	t.Run("a short pre-write of a plain request", func(t *testing.T) {
		srv, got := rxRecorder(false)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 1, 3, os.ErrDeadlineExceeded), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first, rxLeaf("second", rxTo(addr), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		n, err := c.Write([]byte("POST / HTTP/1.1\r\n\r\n"))
		require.Error(t, err)
		assert.Equal(t, 3, n, "the bytes that went out")
		assert.ErrorIs(t, err, C.ErrRXNoRetry, "the tunnel must not dial again and resend")
		assert.ErrorIs(t, err, os.ErrDeadlineExceeded, "the cause is kept")
		var ne net.Error
		require.True(t, errors.As(err, &ne))
		assert.True(t, ne.Timeout(), "still a timeout for callers that ask")
		require.NoError(t, c.Close())
		assert.Equal(t, "POS", string(<-got))
	})
	t.Run("bytes after the ClientHello fail on the race winner", func(t *testing.T) {
		srv, _ := rxRecorder(true)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 2, 2, io.ErrClosedPipe), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		hello := rxClientHello(false, 0)
		b := append(append([]byte(nil), hello...), "0123456789"...)
		n, err := c.Write(b)
		require.Error(t, err)
		assert.ErrorIs(t, err, C.ErrRXNoRetry)
		assert.ErrorIs(t, err, io.ErrClosedPipe)
		assert.Equal(t, len(hello)+2, n, "the ClientHello and the 2 bytes written after it")
	})
	t.Run("a write error after the route is fixed", func(t *testing.T) {
		srv, _ := rxRecorder(false)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 2, 0, io.ErrClosedPipe), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
		require.NoError(t, err)
		_, err = c.Write([]byte("more"))
		assert.ErrorIs(t, err, C.ErrRXNoRetry)
		assert.ErrorIs(t, err, io.ErrClosedPipe)
	})
}

var _ = sync.Mutex{}
var _ = time.Second
