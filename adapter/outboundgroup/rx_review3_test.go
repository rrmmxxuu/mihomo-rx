package outboundgroup

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/shadowsocks/shadowaead"
	"github.com/metacubex/mihomo/transport/snell"

	"github.com/stretchr/testify/require"
)

// Review 3 (§14): regression tests from the review's overlay.

// rxEOFConn: the first Read ends with a real EOF once the hand-off deadline is set; a
// second Read is the bug.
type rxEOFConn struct {
	C.Conn
	cut     chan struct{}
	cutOnce atomic.Bool
	retried chan struct{}
	reads   atomic.Int32
}

func (c *rxEOFConn) Read([]byte) (int, error) {
	if c.reads.Add(1) == 1 {
		<-c.cut
		return 0, io.EOF
	}
	close(c.retried)
	return 0, io.EOF
}

func (c *rxEOFConn) SetReadDeadline(at time.Time) error {
	if !at.IsZero() && !at.After(time.Now()) && c.cutOnce.CompareAndSwap(false, true) {
		close(c.cut)
	}
	return c.Conn.SetReadDeadline(at)
}

// §14 item 1: a loser whose inline read ended with a real EOF is not read again on the
// hand-off.
func TestRXRelayNoReadAfterEOF(t *testing.T) {
	retried := make(chan struct{})
	first := rxLeaf("first", func(context.Context, *C.Metadata) (net.Conn, error) {
		a, b := net.Pipe()
		t.Cleanup(func() { b.Close() })
		wrapped := outbound.NewConn(a, &rxE2ENode{Direct: outbound.NewDirect(), name: "first"})
		go func() { _, _ = rxReadRecord(b) }()
		return &rxEOFConn{Conn: wrapped, cut: make(chan struct{}), retried: retried}, nil
	}, 100)
	second := rxLeaf("second", func(context.Context, *C.Metadata) (net.Conn, error) {
		a, b := net.Pipe()
		go func() { defer b.Close(); rxTLSServer(0)(b) }()
		return a, nil
	}, 100)
	f, _ := rxFbGroup(t, rxRelayOpt, first, second)
	conn, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer conn.Close()
	got, err := rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	require.Equal(t, rxServerHello, got)
	select {
	case <-retried:
		t.Fatal("the hand-off read again after a real EOF")
	case <-time.After(300 * time.Millisecond):
	}
}

// The review's Snell case: a pooled Snell stream that saw the peer's zero chunk (EOF)
// is reusable; a hand-off read on it would eat the next session's reply.
type rxSnellWire struct {
	net.Conn
	count      atomic.Int32
	extraStart chan struct{}
}

func (w *rxSnellWire) Read(p []byte) (int, error) {
	switch w.count.Add(1) {
	case 1:
		p[0] = snell.CommandTunnel
		return 1, nil
	case 2:
		return 0, shadowaead.ErrZeroChunk
	case 3:
		close(w.extraStart)
		return 0, io.EOF
	default:
		return 0, io.EOF
	}
}

func (w *rxSnellWire) Close() error                     { return nil }
func (w *rxSnellWire) Write(p []byte) (int, error)      { return len(p), nil }
func (w *rxSnellWire) SetReadDeadline(time.Time) error  { return nil }
func (w *rxSnellWire) SetWriteDeadline(time.Time) error { return nil }

type rxSnellBarrier struct {
	C.Conn
	observedEOF chan struct{}
	cut         chan struct{}
	cutOnce     atomic.Bool
	closed      chan struct{}
	closeOnce   atomic.Bool
}

func (c *rxSnellBarrier) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err == io.EOF && c.cutOnce.Load() == false {
		close(c.observedEOF)
		<-c.cut
	}
	return n, err
}

func (c *rxSnellBarrier) SetReadDeadline(t time.Time) error {
	err := c.Conn.SetReadDeadline(t)
	if !t.IsZero() && !time.Now().Before(t) && c.cutOnce.CompareAndSwap(false, true) {
		close(c.cut)
	}
	return err
}

func (c *rxSnellBarrier) Close() error {
	err := c.Conn.Close()
	if c.closeOnce.CompareAndSwap(false, true) {
		close(c.closed)
	}
	return err
}

func TestRXRelaySnellNoReadAfterEOF(t *testing.T) {
	raw := &rxSnellWire{extraStart: make(chan struct{})}
	pool := snell.NewPool(func(context.Context) (*snell.Snell, error) {
		return &snell.Snell{Conn: raw}, nil
	})
	first, err := pool.Get()
	require.NoError(t, err)
	first.(*snell.PoolConn).MarkReusable()
	wrapped := &rxSnellBarrier{
		Conn:        outbound.NewConn(first, &rxE2ENode{Direct: outbound.NewDirect(), name: "snell"}),
		observedEOF: make(chan struct{}), cut: make(chan struct{}), closed: make(chan struct{}),
	}
	loser := rxLeaf("snell", func(context.Context, *C.Metadata) (net.Conn, error) { return wrapped, nil }, 100)
	srv := rxServe(t, func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		<-wrapped.observedEOF
		_, _ = c.Write(rxServerHello)
		_, _ = io.Copy(io.Discard, c)
	})
	winner := rxLeaf("working", rxTo(srv), 100)
	f, _ := rxFbGroup(t, rxRelayOpt, loser, winner)
	conn, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer conn.Close()
	reply, err := rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, rxServerHello, reply)
	select {
	case <-wrapped.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the loser was not closed")
	}
	select {
	case <-raw.extraStart:
		t.Fatal("a read on the Snell stream past its EOF")
	case <-time.After(300 * time.Millisecond):
	}
}
