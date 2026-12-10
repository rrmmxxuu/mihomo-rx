package outboundgroup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxFoNode is a fake member whose dials are scripted; health state comes from rxFakeProxy.
type rxFoNode struct {
	*rxFakeProxy
	dials  atomic.Int32
	dial   func(ctx context.Context, k int32) (net.Conn, error) // k: 1-based dial count
	listen func(ctx context.Context, m *C.Metadata) (C.PacketConn, error)
}

func (n *rxFoNode) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	k := n.dials.Add(1)
	nc, err := n.dial(ctx, k)
	if err != nil {
		return nil, err
	}
	return outbound.NewConn(nc, &rxE2ENode{Direct: outbound.NewDirect(), name: n.name}), nil
}

func (n *rxFoNode) ListenPacketContext(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
	n.dials.Add(1)
	return n.listen(ctx, m)
}

func (n *rxFoNode) SupportUDP() bool { return true }

func rxFoNodeOf(name string, dial func(ctx context.Context, k int32) (net.Conn, error), delays ...uint16) *rxFoNode {
	return &rxFoNode{rxFakeProxy: rxNode(name, delays...), dial: dial}
}

func rxDialTo(addr string) func(ctx context.Context, k int32) (net.Conn, error) {
	return func(ctx context.Context, _ int32) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
}

// HealthCheck: upstream's onDialFailed runs one at once on "connection refused".
func (p *rxFakeProvider) HealthCheck() {}

func rxRefuse(context.Context, int32) (net.Conn, error) { return nil, errors.New("connection refused") }

// rxServe runs handle for every accepted connection until the test ends.
func rxServe(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	closing := false
	wg.Add(1) // the accept loop: Add never races with Wait
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			if closing {
				mu.Unlock()
				_ = c.Close()
				return
			}
			conns = append(conns, c)
			wg.Add(1)
			mu.Unlock()
			go func() {
				defer wg.Done()
				defer c.Close()
				handle(c)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		closing = true
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().String()
}

// rxHello is a fake TLS ClientHello record of 64 bytes.
var rxHello = func() []byte {
	b := make([]byte, 64)
	copy(b, []byte{0x16, 0x03, 0x01, 0x00, 0x3b, 0x01})
	for i := 6; i < len(b); i++ {
		b[i] = byte(i)
	}
	return b
}()

// rxEchoAfter reads the 64-byte hello, waits delay, echoes it, then echoes everything.
func rxEchoAfter(delay time.Duration) func(net.Conn) {
	return func(c net.Conn) {
		hello := make([]byte, len(rxHello))
		if _, err := io.ReadFull(c, hello); err != nil {
			return
		}
		time.Sleep(delay)
		if _, err := c.Write(hello); err != nil {
			return
		}
		_, _ = io.Copy(c, c)
	}
}

func rxBlackhole(c net.Conn) { _, _ = io.Copy(io.Discard, c) }
func rxCloseAtOnce(net.Conn) {}

func rxFoGroup(t *testing.T, opt URLTestOption, nodes ...C.Proxy) *URLTest {
	t.Helper()
	g, err := NewURLTest(GroupCommonOption{Name: "g", URL: rxTestURL, TestTimeout: 200},
		opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: nodes, version: 1}})
	require.NoError(t, err)
	return g
}

var rxFoOpt = URLTestOption{Failover: true, FailoverTimeout: 500} // T = 500 ms for 100 ms nodes

func rxMeta(t *testing.T) *C.Metadata {
	m := &C.Metadata{NetWork: C.TCP}
	require.NoError(t, m.SetRemoteAddress("example.com:443"))
	return m
}

// rxExchange writes the hello and reads the echo; it returns what came back.
func rxExchange(t *testing.T, c net.Conn, deadline time.Duration) ([]byte, error) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(deadline))
	defer func() { _ = c.SetDeadline(time.Time{}) }()
	if _, err := c.Write(rxHello[:20]); err != nil { // two writes: both must be replayed
		return nil, err
	}
	if _, err := c.Write(rxHello[20:]); err != nil {
		return nil, err
	}
	got := make([]byte, len(rxHello))
	_, err := io.ReadFull(c, got)
	return got, err
}

func rxRealFails(g *URLTest, p C.Proxy) int {
	g.rx.mu.Lock()
	defer g.rx.mu.Unlock()
	return len(g.rx.realFails[p])
}

const rxMetaTarget = "example.com" // rxTargetKey(rxMeta(t))

// rxBlamed reports whether p carries a live per-target blame for target.
func rxBlamed(g *URLTest, p C.Proxy, target string) bool {
	g.rx.mu.Lock()
	defer g.rx.mu.Unlock()
	return g.rx.targetBadLocked(target, p, time.Now())
}

// rxTargetEntries counts the per-target entries of all members.
func rxTargetEntries(g *URLTest) int {
	g.rx.mu.Lock()
	defer g.rx.mu.Unlock()
	n := 0
	for _, members := range g.rx.targetFails {
		n += len(members)
	}
	return n
}

// rxBlamedForTarget asserts the blame of one proof: p avoided for target only.
func rxBlamedForTarget(t *testing.T, g *URLTest, p C.Proxy, target string) {
	t.Helper()
	require.Eventually(t, func() bool { return rxBlamed(g, p, target) }, time.Second, 5*time.Millisecond)
	assert.Equal(t, 0, rxRealFails(g, p), "one target: no group-wide failure")
	assert.False(t, rxIsSuspect(g, p), "one target: not suspect")
}

// rxNoBlame asserts that no blame of either kind was given.
func rxNoBlame(t *testing.T, g *URLTest, p C.Proxy, msgAndArgs ...any) {
	t.Helper()
	assert.Equal(t, 0, rxRealFails(g, p), msgAndArgs...)
	assert.Equal(t, 0, rxTargetEntries(g), msgAndArgs...)
}

func rxWaiting(g *URLTest) int {
	g.rx.wmu.Lock()
	defer g.rx.wmu.Unlock()
	n := 0
	for _, set := range g.rx.waiting {
		n += len(set)
	}
	return n
}

func TestRXFailoverOffIsUpstream(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	for _, opt := range []URLTestOption{{}, {ScoreWindow: 10, Recheck: true}} {
		a := rxFoNodeOf("a", rxDialTo(ok), 100)
		g := rxFoGroup(t, opt, a, rxFoNodeOf("b", rxDialTo(ok), 200))
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, wrapped := c.(*rxFailoverConn)
		assert.False(t, wrapped, "%+v", opt)
		_ = c.Close()
		if opt.ScoreWindow == 0 {
			assert.Nil(t, g.rx)
		}
	}
	g := rxFoGroup(t, URLTestOption{Failover: true}, rxFoNodeOf("a", rxRefuse, 100))
	require.NotNil(t, g.rx)
	assert.Equal(t, rxDefaultFailoverTimeout, g.rx.failoverTimeout)
	assert.Equal(t, rxMinFailoverTimeout, newRXURLTest(URLTestOption{Failover: true, FailoverTimeout: 1}, 0).failoverTimeout)
	assert.Equal(t, rxMaxFailoverTimeout, newRXURLTest(URLTestOption{Failover: true, FailoverTimeout: 1 << 30}, 0).failoverTimeout)
}

func TestRXFailoverReplyTimeout(t *testing.T) {
	r := newRXURLTest(URLTestOption{Failover: true}, 0) // cap 3000
	assert.Equal(t, 1500*time.Millisecond, r.replyTimeout(rxNode("fast", 100, 120, 110), rxTestURL))
	assert.Equal(t, 2400*time.Millisecond, r.replyTimeout(rxNode("mid", 0, 1200, 1100, 1300), rxTestURL))
	assert.Equal(t, 3000*time.Millisecond, r.replyTimeout(rxNode("slow", 2000), rxTestURL))
	assert.Equal(t, 3000*time.Millisecond, r.replyTimeout(rxNode("untested"), rxTestURL))
	r = newRXURLTest(URLTestOption{Failover: true, FailoverTimeout: 800}, 0)
	assert.Equal(t, 800*time.Millisecond, r.replyTimeout(rxNode("fast", 100), rxTestURL), "the cap wins over the floor")
}

// The node accepts and never answers (the Zgo case): retried, and blamed.
func TestRXFailoverSilentNode(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	require.Equal(t, "a", g.fast(false).Name())

	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	// sing's copy must not see past the wrapper before the first byte
	assert.Equal(t, io.Reader(c), N.UnwrapReader(c))
	assert.Equal(t, io.Writer(c), N.UnwrapWriter(c))
	start := time.Now()
	got, err := rxExchange(t, c, 3*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got, "the replay is the client's bytes, in order")
	took := time.Since(start)
	assert.GreaterOrEqual(t, took, 450*time.Millisecond)
	assert.Less(t, took, 1500*time.Millisecond)
	assert.Equal(t, int32(1), b.dials.Load())

	// the blame follows the winning bytes right after the lock is released, for this
	// target only: the group's choice stays
	rxBlamedForTarget(t, g, a, rxMetaTarget)
	assert.Equal(t, "a", g.fast(false).Name(), "one target does not move the group")
	assert.Equal(t, C.Chain{"b", "g"}, c.Chains())

	// the connection keeps working on b, and is a pass-through now
	fc := c.(*rxFailoverConn)
	assert.NotNil(t, fc.passConn())
	assert.True(t, fc.ReaderReplaceable())
	assert.True(t, fc.WriterReplaceable())
	assert.NotEqual(t, io.Reader(c), N.UnwrapReader(c), "unwrapped once passing through")
	_, err = c.Write([]byte("more"))
	require.NoError(t, err)
	more := make([]byte, 4)
	_, err = io.ReadFull(c, more)
	require.NoError(t, err)
	assert.Equal(t, "more", string(more))
	assert.Equal(t, 0, rxWaiting(g))
	g.rx.mu.Lock()
	assert.Equal(t, int64(100), g.rx.score(a, rxTestURL), "per-target blame is not in the score")
	g.rx.mu.Unlock()
}

// A refused dial is retried through the other member at once; the blame waits for b's
// first byte.
func TestRXFailoverDialRefused(t *testing.T) {
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)

	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	assert.Equal(t, C.Chain{"b", "g"}, c.Chains())
	assert.False(t, rxBlamed(g, a, rxMetaTarget), "no blame before b answered")
	got, err := rxExchange(t, c, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
	rxBlamedForTarget(t, g, a, rxMetaTarget)
	assert.Equal(t, int32(1), a.dials.Load())
	assert.Equal(t, int32(1), b.dials.Load())
}

// When the other member fails too it is the destination's problem: nobody is blamed.
func TestRXFailoverDestinationDown(t *testing.T) {
	t.Run("both refuse", func(t *testing.T) {
		a, b := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxRefuse, 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		_, err := g.DialContext(context.Background(), rxMeta(t))
		require.Error(t, err)
		assert.Equal(t, int32(1), b.dials.Load())
		assert.False(t, rxIsSuspect(g, a))
		assert.False(t, rxIsSuspect(g, b))
		assert.Equal(t, 0, rxTargetEntries(g))
	})
	t.Run("both close before a reply", func(t *testing.T) {
		eof := rxServe(t, rxCloseAtOnce)
		a, b := rxFoNodeOf("a", rxDialTo(eof), 100), rxFoNodeOf("b", rxDialTo(eof), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = rxExchange(t, c, 2*time.Second)
		require.Error(t, err)
		assert.Equal(t, int32(1), b.dials.Load(), "the early close was retried once")
		rxNoBlame(t, g, a)
		assert.False(t, rxIsSuspect(g, a))
	})
	t.Run("both silent", func(t *testing.T) {
		hole := rxServe(t, rxBlackhole)
		a, b := rxFoNodeOf("a", rxDialTo(hole), 100), rxFoNodeOf("b", rxDialTo(hole), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = rxExchange(t, c, 1500*time.Millisecond)
		require.Error(t, err)
		assert.True(t, errors.Is(err, os.ErrDeadlineExceeded), "%v", err)
		assert.Equal(t, int32(1), b.dials.Load(), "one retry only, the second connection has no timer")
		assert.Equal(t, int32(1), a.dials.Load())
		rxNoBlame(t, g, a)
	})
	t.Run("slow destination", func(t *testing.T) {
		slow := rxServe(t, rxEchoAfter(900*time.Millisecond)) // slower than T through both
		a, b := rxFoNodeOf("a", rxDialTo(slow), 100), rxFoNodeOf("b", rxDialTo(slow), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		got, err := rxExchange(t, c, 3*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		assert.Equal(t, int32(1), b.dials.Load())
		rxNoBlame(t, g, a, "b answered after T too: no proof against a")
		assert.False(t, rxIsSuspect(g, a))
	})
}

// The first member answers while the other one is still being dialed: it is kept.
func TestRXFailoverFirstAnswerWins(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxEchoAfter(700*time.Millisecond))), 100)
	var bCanceled atomic.Bool
	b := rxFoNodeOf("b", func(ctx context.Context, _ int32) (net.Conn, error) {
		select {
		case <-ctx.Done():
			bCanceled.Store(true)
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return nil, errors.New("too late")
		}
	}, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchange(t, c, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
	assert.Equal(t, int32(1), b.dials.Load())
	assert.Eventually(t, bCanceled.Load, time.Second, 10*time.Millisecond, "the retry's dial is canceled")
	rxNoBlame(t, g, a)
	assert.Equal(t, C.Chain{"a", "g"}, c.Chains())
}

func TestRXFailoverBufferCapDisarms(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	fc := c.(*rxFailoverConn)
	_, err = c.Write(rxHello)
	require.NoError(t, err)
	assert.Equal(t, 1, rxWaiting(g))
	big := make([]byte, rxFailoverBufCap-len(rxHello)) // exactly at the cap: still kept
	_, err = c.Write(big)
	require.NoError(t, err)
	assert.Nil(t, fc.passConn())
	_, err = c.Write([]byte{1}) // one byte over the cap
	require.NoError(t, err)
	assert.NotNil(t, fc.passConn())
	assert.Equal(t, 0, rxWaiting(g))
	time.Sleep(700 * time.Millisecond) // past T
	assert.Equal(t, int32(0), b.dials.Load())
	fc.mu.Lock()
	assert.Nil(t, fc.buf)
	assert.Nil(t, fc.timer)
	fc.mu.Unlock()
}

func TestRXFailoverNotArmed(t *testing.T) {
	hole := rxServe(t, rxBlackhole)
	banner := rxServe(t, func(c net.Conn) {
		_, _ = c.Write([]byte("SSH-2.0-test\r\n"))
		rxBlackhole(c)
	})
	ok := rxServe(t, rxEchoAfter(0))
	cases := map[string]struct {
		addr string
		run  func(t *testing.T, c net.Conn)
	}{
		"plain http": {hole, func(t *testing.T, c net.Conn) {
			_, err := c.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\n\r\n"))
			require.NoError(t, err)
		}},
		"server first": {banner, func(t *testing.T, c net.Conn) {
			line := make([]byte, 14)
			_, err := io.ReadFull(c, line)
			require.NoError(t, err)
			_, err = c.Write(rxHello) // looks like TLS, but the server spoke first
			require.NoError(t, err)
		}},
		"plain http in pieces": {hole, func(t *testing.T, c net.Conn) {
			for _, piece := range []string{"PO", "ST / HTTP/1.1\r\n", "Host: x\r\n\r\n"} {
				_, err := c.Write([]byte(piece))
				require.NoError(t, err)
			}
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := rxFoNodeOf("a", rxDialTo(tc.addr), 100)
			b := rxFoNodeOf("b", rxDialTo(ok), 200)
			g := rxFoGroup(t, rxFoOpt, a, b)
			c, err := g.DialContext(context.Background(), rxMeta(t))
			require.NoError(t, err)
			defer c.Close()
			tc.run(t, c)
			assert.NotNil(t, c.(*rxFailoverConn).passConn())
			time.Sleep(700 * time.Millisecond)
			assert.Equal(t, int32(0), b.dials.Load())
			assert.Equal(t, 0, rxWaiting(g))
		})
	}

	// an empty first write (tunnel's handshake with nothing peeked) decides nothing
	a := rxFoNodeOf("a", rxDialTo(hole), 100)
	b := rxFoNodeOf("b", rxDialTo(ok), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Write(nil)
	require.NoError(t, err)
	got, err := rxExchange(t, c, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
	assert.Equal(t, int32(1), b.dials.Load())
}

// Once a node is proven bad, connections still waiting on it retry at once instead of
// waiting for their own timer.
func TestRXFailoverWaitersReleasedOnProof(t *testing.T) {
	hole := rxServe(t, rxBlackhole)
	eof := rxServe(t, rxCloseAtOnce)
	// a's first two connections are silent, the third closes at once
	a := rxFoNodeOf("a", func(ctx context.Context, k int32) (net.Conn, error) {
		if k == 3 {
			return rxDialTo(eof)(ctx, k)
		}
		return rxDialTo(hole)(ctx, k)
	}, 2000) // T = cap 3000 ms
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 2500)
	g := rxFoGroup(t, URLTestOption{Failover: true}, a, b)
	require.Equal(t, "a", g.fast(false).Name())

	var waiters []net.Conn
	for i := 0; i < 2; i++ {
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write(rxHello)
		require.NoError(t, err)
		waiters = append(waiters, c)
	}
	require.Equal(t, 2, rxWaiting(g))

	start := time.Now()
	type result struct {
		got []byte
		err error
	}
	results := make(chan result, len(waiters))
	for _, c := range waiters {
		go func(c net.Conn) {
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			got := make([]byte, len(rxHello))
			_, err := io.ReadFull(c, got)
			results <- result{got, err}
		}(c)
	}

	c3, err := g.DialContext(context.Background(), rxMeta(t)) // still a: no proof yet
	require.NoError(t, err)
	defer c3.Close()
	got, err := rxExchange(t, c3, 3*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)

	for range waiters {
		r := <-results
		require.NoError(t, r.err)
		assert.Equal(t, rxHello, r.got)
	}
	assert.Less(t, time.Since(start), 1500*time.Millisecond, "released long before their own 3 s timers")
	assert.Equal(t, int32(3), b.dials.Load())
	rxBlamedForTarget(t, g, a, rxMetaTarget) // one target, however many connections
	assert.Equal(t, 0, rxWaiting(g))
}

// trackedConn records Close.
type trackedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *trackedConn) Close() error { c.closed.Store(true); return c.Conn.Close() }

func TestRXFailoverCloseDuringRetry(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))

	t.Run("dial in progress is canceled", func(t *testing.T) {
		dialing := make(chan struct{})
		var canceled atomic.Bool
		a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
		b := rxFoNodeOf("b", func(ctx context.Context, _ int32) (net.Conn, error) {
			close(dialing)
			<-ctx.Done()
			canceled.Store(true)
			return nil, ctx.Err()
		}, 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, err = c.Write(rxHello)
		require.NoError(t, err)

		readErr := make(chan error, 1)
		go func() {
			_, err := c.Read(make([]byte, 8))
			readErr <- err
		}()
		<-dialing // the retry is running
		writeErr := make(chan error, 1)
		go func() {
			_, err := c.Write([]byte("x")) // waits for the replay
			writeErr <- err
		}()
		time.Sleep(50 * time.Millisecond)
		require.NoError(t, c.Close())
		for _, ch := range []chan error{readErr, writeErr} {
			select {
			case err := <-ch:
				assert.Error(t, err)
			case <-time.After(time.Second):
				t.Fatal("blocked after Close")
			}
		}
		assert.Eventually(t, canceled.Load, time.Second, 10*time.Millisecond)
		assert.Equal(t, 0, rxWaiting(g))
		rxNoBlame(t, g, a)
	})

	t.Run("late dial result is closed", func(t *testing.T) {
		release := make(chan struct{})
		dialing := make(chan struct{})
		var late *trackedConn
		var lateMu sync.Mutex
		a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
		b := rxFoNodeOf("b", func(ctx context.Context, _ int32) (net.Conn, error) {
			close(dialing)
			<-release // ignores ctx, like a dialer that does
			var d net.Dialer
			nc, err := d.Dial("tcp", ok)
			if err != nil {
				return nil, err
			}
			lateMu.Lock()
			late = &trackedConn{Conn: nc}
			lateMu.Unlock()
			return late, nil
		}, 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, err = c.Write(rxHello)
		require.NoError(t, err)
		<-dialing
		require.NoError(t, c.Close())
		close(release)
		assert.Eventually(t, func() bool {
			lateMu.Lock()
			defer lateMu.Unlock()
			return late != nil && late.closed.Load()
		}, 2*time.Second, 10*time.Millisecond, "the retry's connection must not leak")
		fc := c.(*rxFailoverConn)
		fc.mu.Lock()
		assert.Nil(t, fc.timer)
		assert.True(t, fc.sw.finished)
		fc.mu.Unlock()
	})

	t.Run("close while armed stops the timer", func(t *testing.T) {
		a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, err = c.Write(rxHello)
		require.NoError(t, err)
		require.NoError(t, c.Close())
		assert.Equal(t, 0, rxWaiting(g))
		time.Sleep(700 * time.Millisecond)
		assert.Equal(t, int32(0), b.dials.Load())
		_, err = c.Write(rxHello)
		assert.ErrorIs(t, err, net.ErrClosed)
	})
}

// The caller's own read deadline is not a node failure.
func TestRXFailoverCallerDeadlineIsNoFailure(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Write(rxHello)
	require.NoError(t, err)
	require.NoError(t, c.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
	_, err = c.Read(make([]byte, 8))
	assert.True(t, errors.Is(err, os.ErrDeadlineExceeded), "%v", err)
	time.Sleep(150 * time.Millisecond) // a retry would dial asynchronously; T is 500 ms
	assert.Equal(t, int32(0), b.dials.Load())
	// the timer still runs: the retry happens at T and a later read gets b's answer
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	got := make([]byte, len(rxHello))
	_, err = io.ReadFull(c, got)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
}

func TestRXFailoverSkips(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	t.Run("pinned member", func(t *testing.T) {
		a, b := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxDialTo(ok), 50)
		g := rxFoGroup(t, rxFoOpt, a, b)
		require.NoError(t, g.Set("a"))
		_, err := g.DialContext(context.Background(), rxMeta(t))
		assert.Error(t, err)
		assert.Equal(t, int32(0), b.dials.Load())
	})
	t.Run("health check", func(t *testing.T) {
		a, b := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		ctx, _ := C.WithURLTestTrace(context.Background())
		_, err := g.DialContext(ctx, rxMeta(t))
		assert.Error(t, err)
		assert.Equal(t, int32(0), b.dials.Load())
	})
	t.Run("single member", func(t *testing.T) {
		g := rxFoGroup(t, rxFoOpt, rxFoNodeOf("a", rxDialTo(ok), 100))
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, wrapped := c.(*rxFailoverConn)
		assert.False(t, wrapped)
		_ = c.Close()
	})
	t.Run("canceled dial", func(t *testing.T) {
		a, b := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := g.DialContext(ctx, rxMeta(t))
		assert.Error(t, err)
		assert.Equal(t, int32(0), b.dials.Load())
	})
}

func TestRXFailoverUDP(t *testing.T) {
	m := &C.Metadata{NetWork: C.UDP}
	require.NoError(t, m.SetRemoteAddress("127.0.0.1:9"))
	direct := outbound.NewDirect()
	listenOK := func(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
		return direct.ListenPacketContext(ctx, m)
	}
	listenFail := func(context.Context, *C.Metadata) (C.PacketConn, error) { return nil, errors.New("udp down") }

	a, b := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxRefuse, 200)
	a.listen, b.listen = listenFail, listenOK
	g := rxFoGroup(t, rxFoOpt, a, b)
	pc, err := g.ListenPacketContext(context.Background(), m)
	require.NoError(t, err)
	assert.Equal(t, C.Chain{"DIRECT", "g"}, pc.Chains())
	_ = pc.Close()
	assert.True(t, rxIsSuspect(g, a))
	assert.Equal(t, 1, rxRealFails(g, a), "a listen is blamed for the group")
	assert.Equal(t, 0, rxTargetEntries(g))

	a2, b2 := rxFoNodeOf("a", rxRefuse, 100), rxFoNodeOf("b", rxRefuse, 200)
	a2.listen, b2.listen = listenFail, listenFail
	g2 := rxFoGroup(t, rxFoOpt, a2, b2)
	_, err = g2.ListenPacketContext(context.Background(), m)
	assert.EqualError(t, err, "udp down")
	assert.Equal(t, int32(1), b2.dials.Load())
	assert.False(t, rxIsSuspect(g2, a2))
}

func TestRXRealFailsInScore(t *testing.T) {
	p := rxNode("p", 100, 100)
	q := rxNode("q", 150)
	g := rxGroup(t, URLTestOption{Failover: true, ScoreWindow: 10}, p, q)
	r := g.rx
	r.charge(g, p, "")
	r.charge(g, p, "") // same incident
	r.mu.Lock()
	assert.Equal(t, int64(1100), r.score(p, rxTestURL))
	r.realFails[p] = []time.Time{time.Now().Add(-11 * time.Minute), time.Now().Add(-9 * time.Minute), time.Now()}
	assert.Equal(t, int64(2100), r.score(p, rxTestURL), "only the last 10 minutes count")
	r.pruneRealFailsLocked([]C.Proxy{p, q}, time.Now())
	assert.Len(t, r.realFails[p], 2)
	r.pruneRealFailsLocked([]C.Proxy{q}, time.Now())
	assert.Empty(t, r.realFails, "gone members are dropped")
	assert.Equal(t, rxNoScore, r.score(rxNode("dead", 0), rxTestURL))
	r.mu.Unlock()

	// without a score window the penalty keeps a node below the "no sample" mark
	r2 := newRXURLTest(URLTestOption{Failover: true, FailPenalty: 60000}, 0)
	r2.mu.Lock()
	r2.realFails[p] = []time.Time{time.Now(), time.Now()}
	assert.Equal(t, int64(0xfffe), r2.score(p, rxTestURL))
	r2.realFails = map[C.Proxy][]time.Time{p: {time.Now()}}
	assert.Equal(t, int64(100+60000), r2.score(p, rxTestURL))
	r2.mu.Unlock()
}

// Many connections failing over at once (run with -race).
func TestRXFailoverConcurrent(t *testing.T) {
	hole := rxServe(t, rxBlackhole)
	ok := rxServe(t, rxEchoAfter(0))
	a := rxFoNodeOf("a", rxDialTo(hole), 100)
	b := rxFoNodeOf("b", rxDialTo(ok), 200)
	c := rxFoNodeOf("c", rxDialTo(ok), 300)
	g := rxFoGroup(t, rxFoOpt, a, b, c)
	var wg sync.WaitGroup
	var fails atomic.Int32
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := g.DialContext(context.Background(), rxMeta(t))
			if err != nil {
				fails.Add(1)
				return
			}
			defer conn.Close()
			if i%4 == 0 {
				go func() { time.Sleep(time.Duration(i*40) * time.Millisecond); _ = conn.Close() }()
			}
			got, err := rxExchange(t, conn, 3*time.Second)
			if i%4 != 0 && (err != nil || !bytes.Equal(got, rxHello)) {
				fails.Add(1)
			}
		}(i)
		go func() {
			g.fastSingle.Reset()
			_ = g.fast(true)
		}()
	}
	wg.Wait()
	assert.Equal(t, int32(0), fails.Load())
	assert.Eventually(t, func() bool { return rxWaiting(g) == 0 }, time.Second, 10*time.Millisecond)
}

// scriptConn is a first connection whose Read returns stale bytes only when released,
// after the retry has replaced it (Close does not unblock it).
type scriptConn struct {
	net.Conn // a real connection for Write/Close/addresses
	release  chan struct{}
}

func (c *scriptConn) Read(p []byte) (int, error) {
	<-c.release
	return copy(p, "STALE"), nil
}

// Bytes the replaced connection returns late belong to the abandoned stream: dropped.
func TestRXFailoverDropsStaleBytes(t *testing.T) {
	hole := rxServe(t, rxBlackhole)
	release := make(chan struct{})
	a := rxFoNodeOf("a", func(ctx context.Context, k int32) (net.Conn, error) {
		nc, err := rxDialTo(hole)(ctx, k)
		if err != nil {
			return nil, err
		}
		return &scriptConn{Conn: nc, release: release}, nil
	}, 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(200*time.Millisecond))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	fc := c.(*rxFailoverConn)
	_, err = c.Write(rxHello)
	require.NoError(t, err)

	got := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len(rxHello))
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, _ := io.ReadFull(c, buf)
		got <- buf[:n]
	}()
	require.Eventually(t, func() bool {
		fc.mu.Lock()
		defer fc.mu.Unlock()
		return fc.gen == 1
	}, 2*time.Second, 5*time.Millisecond, "the retry replaced the connection")
	close(release) // a's late bytes arrive now, before b's echo
	assert.Equal(t, rxHello, <-got)
	rxBlamedForTarget(t, g, a, rxMetaTarget)
}

// headroomConn needs 2 bytes of front headroom, as vision does, and panics without it.
type headroomConn struct{ net.Conn }

func (c *headroomConn) FrontHeadroom() int { return 2 }

func (c *headroomConn) ReadBuffer(b *buf.Buffer) error {
	n, err := c.Read(b.FreeBytes())
	b.Truncate(n)
	return err
}

func (c *headroomConn) WriteBuffer(b *buf.Buffer) error {
	defer b.Release()
	b.ExtendHeader(2) // panics: buffer overflow when the caller left no room
	_, err := c.Write(b.Bytes()[2:])
	return err
}

// Production panic 2026-12-10: the copy loop sized its buffers for the first member
// (no headroom); after a switch to a member needing headroom, WriteBuffer overflowed.
func TestRXFailoverWriteBufferHeadroomAfterSwitch(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
	echo := rxDialTo(rxServe(t, rxEchoAfter(0)))
	b := rxFoNodeOf("b", func(ctx context.Context, k int32) (net.Conn, error) {
		nc, err := echo(ctx, k)
		if err != nil {
			return nil, err
		}
		return &headroomConn{Conn: nc}, nil
	}, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	fc := c.(*rxFailoverConn)
	_, err = c.Write(rxHello)
	require.NoError(t, err)
	got := make([]byte, len(rxHello))
	require.NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = io.ReadFull(c, got)
	require.NoError(t, err)
	require.Equal(t, rxHello, got)
	require.NotNil(t, fc.passConn(), "switched to b and passing through")

	data := []byte("after-switch")
	buffer := buf.New() // no front headroom, as the copy loop sized it for a
	buffer.Write(data)
	require.NotPanics(t, func() { require.NoError(t, fc.WriteBuffer(buffer)) })
	got = make([]byte, len(data))
	_, err = io.ReadFull(c, got)
	require.NoError(t, err)
	assert.Equal(t, data, got)
}

// Review: a ClientHello split across writes is still recognised.
func TestRXFailoverFragmentedClientHello(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxBlackhole)), 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	fc := c.(*rxFailoverConn)
	for _, piece := range [][]byte{rxHello[:3], rxHello[3:5]} {
		_, err = c.Write(piece)
		require.NoError(t, err)
		fc.mu.Lock()
		assert.Equal(t, rxFoIdle, fc.phase, "undecided below 6 bytes")
		fc.mu.Unlock()
	}
	_, err = c.Write(rxHello[5:20])
	require.NoError(t, err)
	fc.mu.Lock()
	assert.Equal(t, rxFoArmed, fc.phase)
	fc.mu.Unlock()
	_, err = c.Write(rxHello[20:])
	require.NoError(t, err)
	got := make([]byte, len(rxHello))
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = io.ReadFull(c, got)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got, "the replay includes the undecided pieces")
}

// Review: a member whose dial hangs until the caller's deadline must leave time for
// another member.
func TestRXFailoverHangingDial(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	t.Run("other member gets the rest of the time", func(t *testing.T) {
		a := rxFoNodeOf("a", func(ctx context.Context, _ int32) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
		defer cancel()
		start := time.Now()
		c, err := g.DialContext(ctx, rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		assert.Less(t, time.Since(start), 600*time.Millisecond, "a gets half the time at most")
		assert.Equal(t, int32(1), b.dials.Load())
		assert.False(t, rxBlamed(g, a, rxMetaTarget), "no blame before b answered")
		got, err := rxExchange(t, c, 2*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		rxBlamedForTarget(t, g, a, rxMetaTarget)
	})
	t.Run("late member wins when the other fails", func(t *testing.T) {
		a := rxFoNodeOf("a", func(ctx context.Context, k int32) (net.Conn, error) {
			time.Sleep(700 * time.Millisecond) // over the 500 ms budget
			return rxDialTo(ok)(ctx, k)
		}, 100)
		b := rxFoNodeOf("b", rxRefuse, 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		assert.Equal(t, C.Chain{"a", "g"}, c.Chains())
		got, err := rxExchange(t, c, 2*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		rxNoBlame(t, g, a)
	})
	t.Run("abandoned late connection is closed", func(t *testing.T) {
		var late atomic.Pointer[trackedConn]
		a := rxFoNodeOf("a", func(ctx context.Context, k int32) (net.Conn, error) {
			time.Sleep(700 * time.Millisecond)
			nc, err := rxDialTo(ok)(context.Background(), k)
			if err != nil {
				return nil, err
			}
			tc := &trackedConn{Conn: nc}
			late.Store(tc)
			return tc, nil
		}, 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		assert.Equal(t, C.Chain{"b", "g"}, c.Chains())
		assert.Eventually(t, func() bool {
			tc := late.Load()
			return tc != nil && tc.closed.Load()
		}, 2*time.Second, 10*time.Millisecond)
	})
}

// Review: after the replay, a slow but working first member that answers first wins over
// a silent other member, and is not blamed.
func TestRXFailoverRaceFirstMemberWins(t *testing.T) {
	a := rxFoNodeOf("a", rxDialTo(rxServe(t, rxEchoAfter(800*time.Millisecond))), 100)
	var bConn atomic.Pointer[trackedConn]
	hole := rxServe(t, rxBlackhole)
	b := rxFoNodeOf("b", func(ctx context.Context, k int32) (net.Conn, error) {
		nc, err := rxDialTo(hole)(ctx, k)
		if err != nil {
			return nil, err
		}
		tc := &trackedConn{Conn: nc}
		bConn.Store(tc)
		return tc, nil
	}, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchange(t, c, 3*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
	assert.Equal(t, int32(1), b.dials.Load(), "the retry happened at T")
	rxNoBlame(t, g, a)
	assert.False(t, rxIsSuspect(g, a))
	assert.Equal(t, C.Chain{"a", "g"}, c.Chains())
	assert.Eventually(t, func() bool { tc := bConn.Load(); return tc != nil && tc.closed.Load() },
		time.Second, 10*time.Millisecond, "the losing connection is closed")
	assert.NotNil(t, c.(*rxFailoverConn).passConn())
	_, err = c.Write([]byte("more"))
	require.NoError(t, err)
	more := make([]byte, 4)
	_, err = io.ReadFull(c, more)
	require.NoError(t, err)
	assert.Equal(t, "more", string(more))
}

// Review case with in-memory pipes: the first member answers after the replay reached a
// silent other member.
func TestRXFailoverRaceWithPipes(t *testing.T) {
	primary, origin := net.Pipe()
	candidate, alt := net.Pipe()
	defer origin.Close()
	defer alt.Close()
	replayed := make(chan struct{})
	go func() {
		_, _ = io.ReadFull(origin, make([]byte, len(rxHello)))
		<-replayed
		time.Sleep(30 * time.Millisecond)
		_, _ = origin.Write([]byte("working primary"))
	}()
	go func() {
		_, _ = io.ReadFull(alt, make([]byte, len(rxHello)))
		close(replayed)
	}()
	a := rxFoNodeOf("a", func(context.Context, int32) (net.Conn, error) { return primary, nil }, 100)
	b := rxFoNodeOf("b", func(context.Context, int32) (net.Conn, error) { return candidate, nil }, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	c, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(time.Second)))
	_, err = c.Write(rxHello)
	require.NoError(t, err)
	c.(*rxFailoverConn).onTimeout()
	reply := make([]byte, len("working primary"))
	_, err = io.ReadFull(c, reply)
	require.NoError(t, err)
	assert.Equal(t, "working primary", string(reply))
	rxNoBlame(t, g, a)
}

func rxHang(ctx context.Context, _ int32) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func rxAfter(d time.Duration, dial func(ctx context.Context, k int32) (net.Conn, error)) func(ctx context.Context, k int32) (net.Conn, error) {
	return func(ctx context.Context, k int32) (net.Conn, error) {
		time.Sleep(d)
		return dial(ctx, k)
	}
}

// Real-log case: in a general slowdown every first member overran its budget and every
// other member "succeeded" later, blaming the members one after another. The other
// member must do better within the same budget to blame the first.
func TestRXFailoverDialBlameIsFair(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	slowReply := rxServe(t, rxEchoAfter(800*time.Millisecond)) // over T = 500 ms
	exchange := func(t *testing.T, g *URLTest) C.Conn {
		c, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		got, err := rxExchange(t, c, 3*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		return c
	}
	settle := func() { time.Sleep(50 * time.Millisecond) } // a blame would follow the reply

	t.Run("other member slow too", func(t *testing.T) {
		a := rxFoNodeOf("a", rxHang, 100)
		b := rxFoNodeOf("b", rxAfter(700*time.Millisecond, rxDialTo(ok)), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		c := exchange(t, g)
		assert.Equal(t, C.Chain{"b", "g"}, c.Chains())
		settle()
		rxNoBlame(t, g, a)
		assert.False(t, rxIsSuspect(g, a))
	})
	t.Run("other member answers within the budget", func(t *testing.T) {
		a := rxFoNodeOf("a", rxHang, 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		exchange(t, g)
		rxBlamedForTarget(t, g, a, rxMetaTarget)
	})
	t.Run("late first member connects first", func(t *testing.T) {
		var bConn atomic.Pointer[trackedConn]
		a := rxFoNodeOf("a", rxAfter(700*time.Millisecond, rxDialTo(ok)), 100)
		b := rxFoNodeOf("b", rxAfter(1500*time.Millisecond, func(ctx context.Context, k int32) (net.Conn, error) {
			nc, err := rxDialTo(ok)(context.Background(), k)
			if err != nil {
				return nil, err
			}
			tc := &trackedConn{Conn: nc}
			bConn.Store(tc)
			return tc, nil
		}), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		start := time.Now()
		c := exchange(t, g)
		assert.Less(t, time.Since(start), 1300*time.Millisecond)
		assert.Equal(t, C.Chain{"a", "g"}, c.Chains())
		assert.Equal(t, int32(1), b.dials.Load())
		assert.Eventually(t, func() bool { tc := bConn.Load(); return tc != nil && tc.closed.Load() },
			3*time.Second, 10*time.Millisecond, "the losing dial is closed")
		rxNoBlame(t, g, a)
	})
	t.Run("refused: blamed whenever the other answers", func(t *testing.T) {
		a := rxFoNodeOf("a", rxRefuse, 100)
		b := rxFoNodeOf("b", rxDialTo(slowReply), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		exchange(t, g)
		rxBlamedForTarget(t, g, a, rxMetaTarget)
	})
	timeoutErr := func(context.Context, int32) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}
	}
	t.Run("own timeout: other member slow too", func(t *testing.T) {
		a := rxFoNodeOf("a", timeoutErr, 100)
		b := rxFoNodeOf("b", rxDialTo(slowReply), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		exchange(t, g)
		settle()
		rxNoBlame(t, g, a)
	})
	t.Run("own timeout: other member answers within T", func(t *testing.T) {
		a := rxFoNodeOf("a", timeoutErr, 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, rxFoOpt, a, b)
		exchange(t, g)
		rxBlamedForTarget(t, g, a, rxMetaTarget)
	})
}

// Real-log case: blame hitting several members within a minute is a widespread
// problem: the blame is taken back and suspended, failover itself goes on.
func TestRXCascadeGuard(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxDialTo(ok), 110)
	c := rxFoNodeOf("c", rxDialTo(ok), 120)
	d := rxFoNodeOf("d", rxDialTo(ok), 130)
	e := rxFoNodeOf("e", rxDialTo(ok), 140)
	g := rxFoGroup(t, rxFoOpt, a, b, c, d, e)
	r := g.rx
	earlier := time.Now().Add(-time.Second)
	r.mu.Lock()
	r.suspect[e] = earlier // e.g. from a recheck
	r.mu.Unlock()

	old := time.Now().Add(-2 * time.Minute)
	r.mu.Lock()
	r.targetFails["old.com"] = map[C.Proxy]time.Time{d: old} // blame from before the window
	r.mu.Unlock()

	// group-wide blame counts: a by escalation, b by a UDP listen; per-target blame
	// alone (c) does not
	r.charge(g, a, "t1.com")
	r.charge(g, a, "t2.com")
	r.charge(g, b, "")
	r.charge(g, c, "x.com")
	assert.True(t, rxIsSuspect(g, a))
	assert.Equal(t, 1, rxRealFails(g, a))
	assert.True(t, rxIsSuspect(g, b))
	assert.Equal(t, 1, rxRealFails(g, b))
	assert.True(t, rxBlamed(g, c, "x.com"))
	assert.False(t, rxIsSuspect(g, c))
	r.mu.Lock()
	assert.True(t, r.guardUntil.IsZero(), "two members blamed for the group, one for a target")
	r.mu.Unlock()

	r.charge(g, d, "") // third distinct member blamed for the group within 60 s
	for _, p := range []C.Proxy{a, b, c, d} {
		assert.False(t, rxIsSuspect(g, p), p.Name())
		assert.Equal(t, 0, rxRealFails(g, p), p.Name())
	}
	assert.False(t, rxBlamed(g, a, "t1.com"), "per-target blame of the window is taken back")
	assert.False(t, rxBlamed(g, a, "t2.com"))
	assert.False(t, rxBlamed(g, c, "x.com"))
	assert.True(t, rxBlamed(g, d, "old.com"), "blame from before the window stays")
	assert.Equal(t, 1, rxTargetEntries(g))
	assert.True(t, rxIsSuspect(g, e), "a mark from a recheck stays")
	r.charge(g, d, "") // held
	r.charge(g, e, rxMetaTarget)
	assert.False(t, rxIsSuspect(g, d))
	assert.Equal(t, 0, rxRealFails(g, d))
	assert.False(t, rxBlamed(g, e, rxMetaTarget), "held: no per-target blame either")
	assert.Equal(t, 1, rxTargetEntries(g))
	assert.Equal(t, "a", g.fast(false).Name(), "selection is back to the best member")

	// failover still works during the hold, without blame
	conn, err := g.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer conn.Close()
	got, err := rxExchange(t, conn, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxHello, got)
	assert.Equal(t, int32(1), a.dials.Load())
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 0, rxRealFails(g, a))
	assert.Equal(t, 1, rxTargetEntries(g), "no blame from the retried connection")

	// after the hold, blame works again; old charges outside the window do not count
	r.mu.Lock()
	r.guardUntil = time.Time{}
	r.charged = map[C.Proxy]time.Time{b: old, c: old}
	r.mu.Unlock()
	r.charge(g, a, "t1.com")
	assert.True(t, rxBlamed(g, a, "t1.com"))
	r.charge(g, a, "") // a group-wide charge
	assert.True(t, rxIsSuspect(g, a))
	assert.Equal(t, 1, rxRealFails(g, a))
}

func TestRXFallbackReasonNamesTheNewMember(t *testing.T) {
	x, y := rxNode("x", 100), rxNode("y", 100)
	f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL}, FallbackOption{}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{x, y}, version: 1}})
	require.NoError(t, err)
	assert.Equal(t, "x is back or earlier in order", rxFallbackReason(f, "y", "x"))
	x.add(0)
	assert.Equal(t, "x failed its test", rxFallbackReason(f, "x", "y"))
}
