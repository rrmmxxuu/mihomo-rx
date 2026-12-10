package outboundgroup

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	"github.com/metacubex/mihomo/common/structure"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var rxRelayOpt = FallbackOption{Failover: true}

func TestRXFallbackOptions(t *testing.T) {
	decoder := structure.NewDecoder(structure.Option{TagName: "group", WeaklyTypedInput: true})
	var opt FallbackOption
	require.NoError(t, decoder.Decode(map[string]any{
		"name": "CDN", "type": "fallback", "failover": true, "failover-timeout": 1200, "degrade": true,
		"good-delay": 800, "recover-interval": 20, "recover-checks": 4, "recover-hold": 60,
	}, &opt))
	assert.Equal(t, FallbackOption{Failover: true, FailoverTimeout: 1200, Degrade: true, GoodDelay: 800,
		RecoverInterval: 20, RecoverChecks: 4, RecoverHold: 60}, opt)

	ok := rxLeaf("a", rxRefused, 100)
	f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL}, opt, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{ok}, version: 1}})
	require.NoError(t, err)
	s := f.rx.st
	require.NotNil(t, s)
	defer f.RXRetire()
	assert.Equal(t, 1200*time.Millisecond, s.timing.t0Max)
	assert.Equal(t, 800*time.Millisecond, s.goodDelay)
	assert.Equal(t, 20*time.Second, s.recoverInterval)
	assert.Equal(t, 4, s.recoverChecks)
	assert.Equal(t, 60*time.Second, s.recoverHold)
	assert.Equal(t, C.DefaultTCPTimeout, s.timing.deadline)
	assert.True(t, s.expected.Check(204))
	assert.False(t, s.expected.Check(200), "probes want 204 unless the group says otherwise")

	// defaults, and failover-timeout only within 1.0-1.5 s
	s = newRXFb(f, FallbackOption{Degrade: true, FailoverTimeout: 5000})
	assert.Equal(t, rxT0Max, s.timing.t0Max)
	assert.Equal(t, rxDefaultGoodDelay, s.goodDelay)
	assert.Equal(t, rxDefaultRecoverInterval, s.recoverInterval)
	assert.Equal(t, rxDefaultRecoverChecks, s.recoverChecks)
	assert.Equal(t, rxDefaultRecoverHold, s.recoverHold)
	assert.Equal(t, rxT0Min, newRXFb(f, FallbackOption{Failover: true, FailoverTimeout: 10}).timing.t0Max)

	// nothing set: upstream
	f2, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL}, FallbackOption{}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{ok}, version: 1}})
	require.NoError(t, err)
	assert.Nil(t, f2.rx.st)
}

func TestRXRelayOffIsUpstream(t *testing.T) {
	srv := rxServe(t, rxTLSServer(0))
	a := rxLeaf("a", rxTo(srv), 100)
	f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL}, FallbackOption{Degrade: true}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{a}, version: 1}})
	require.NoError(t, err)
	defer f.RXRetire()
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, relayed := c.(*rxRelayConn)
	assert.False(t, relayed, "degrade alone does not relay")
	assert.Equal(t, C.Chain{"a", "fb"}, c.Chains())
}

// The first route answers in time: one dial, the winner's chain, nothing left behind.
func TestRXRelayCommonPath(t *testing.T) {
	srv := rxServe(t, rxTLSServer(0))
	l1, l2 := rxLeaf("l1", rxTo(srv), 100), rxLeaf("l2", rxTo(srv), 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxTo(srv), 100)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2)
	base := runtime.NumGoroutine()

	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	rc, ok := c.(*rxRelayConn)
	require.True(t, ok)
	assert.True(t, rc.NeedHandshake(), "undecided: the tunnel writes the first bytes at once")
	assert.Equal(t, C.Chain{"l1", "m1", "fb"}, c.Chains())
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	assert.Equal(t, C.Chain{"l1", "m1", "fb"}, c.Chains())
	assert.NotNil(t, rc.passConn(), "passing through")
	assert.False(t, rc.NeedHandshake())
	assert.Equal(t, int32(1), l1.dials.Load())
	assert.Equal(t, int32(0), l2.dials.Load()+m2.dials.Load())
	assert.Equal(t, 0, rxWaiting(inner))
	assert.Equal(t, 0, rxWaitingOuter(s))
	rc.mu.Lock()
	assert.Nil(t, rc.hello, "the ClientHello is released")
	rc.mu.Unlock()

	// data flows both ways after the race
	_, err = c.Write([]byte("ping"))
	require.NoError(t, err)
	b := make([]byte, 4)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, err = io.ReadFull(c, b)
	require.NoError(t, err)
	assert.Equal(t, "ping", string(b))
	require.NoError(t, c.Close())
	rxGoroutines(t, base)
}

// §9.1: one node of the first member is silent: its other node rescues the connection,
// the url-test blames that node for the target; the fallback blames nobody.
func TestRXRelayNodeOfFirstMemberSilent(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	l1, l2 := rxLeaf("l1", rxTo(hole), 100), rxLeaf("l2", rxTo(ok), 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxTo(ok), 100)
	_, s := rxFbGroup(t, FallbackOption{Failover: true, Degrade: true}, m1, m2)
	s.probe = func(context.Context, C.Proxy, time.Duration) (uint16, error) {
		t.Error("no verification expected")
		return 0, errors.New("no")
	}

	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	start := time.Now()
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	assert.GreaterOrEqual(t, time.Since(start), 120*time.Millisecond, "a1 waits for T0")
	assert.Equal(t, C.Chain{"l2", "m1", "fb"}, c.Chains())
	assert.Equal(t, int32(0), m2.dials.Load(), "a2 not needed")
	rxBlamedForTarget(t, inner, l1, rxMetaTarget)
	assert.Equal(t, 0, rxAvoidEntries(s), "no member proof")
	st, verifying := rxState(s, m1)
	assert.False(t, verifying)
	assert.NotEqual(t, rxDegraded, st)
	assert.Equal(t, 0, rxWaiting(inner))
}

// §9.2: the whole first member is silent: the second member rescues; the first is
// avoided for that target (member proof), its nodes are not blamed in the url-test.
func TestRXRelayFirstMemberSilent(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	l1, l2 := rxLeaf("l1", rxTo(hole), 100), rxLeaf("l2", rxTo(hole), 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2)

	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	assert.Equal(t, C.Chain{"m2", "fb"}, c.Chains())
	require.Eventually(t, func() bool { return rxAvoided(s, m1, rxMetaTarget) }, time.Second, 5*time.Millisecond)
	assert.False(t, rxAvoided(s, m2, rxMetaTarget))
	rxNoBlame(t, inner, l1, "cross-member proofs stay in the fallback")

	// the next connection to that target starts at m2
	before := l1.dials.Load() + l2.dials.Load()
	c2, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c2.Close()
	_, err = rxExchangeTLS(t, c2, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	assert.Equal(t, before, l1.dials.Load()+l2.dials.Load())
	// another target still starts at m1
	assert.Equal(t, "m1", s.f.Now())
}

// §12.11: the first three attempts stuck in dial, replay write and first read: a3
// starts on time, wins, and the others are reclaimed.
func TestRXRelayThreeStuckAttempts(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	var pipeClosed atomic.Bool
	dialCancelled := make(chan struct{})
	l1 := rxLeaf("l1", func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		<-ctx.Done()
		close(dialCancelled)
		return nil, ctx.Err()
	}, 100)
	l2 := rxLeaf("l2", rxStuckWrite(&pipeClosed), 100)
	_, m1 := rxInner(t, "m1", l1, l2)
	var holeConn atomic.Pointer[net.Conn]
	m2 := rxLeaf("m2", func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		c, err := rxTo(hole)(ctx, m)
		if err == nil {
			holeConn.Store(&c)
		}
		return c, err
	}, 100)
	m3 := rxLeaf("m3", rxTo(ok), 100)
	m3.starts = make(chan time.Time, 1)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2, m3)
	base := runtime.NumGoroutine()

	start := time.Now()
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	a3 := <-m3.starts
	// T0 = 150 ms (100 ms nodes, capped), a3 at T0 + 2 x 100 ms
	assert.InDelta(t, 350, a3.Sub(start).Milliseconds(), 120, "a3 starts on its slot")
	assert.Equal(t, C.Chain{"m3", "fb"}, c.Chains())
	select {
	case <-dialCancelled:
	case <-time.After(time.Second):
		t.Fatal("a0's dial was not cancelled")
	}
	require.Eventually(t, pipeClosed.Load, time.Second, 5*time.Millisecond, "a1's stuck connection closed")
	hc := holeConn.Load()
	require.NotNil(t, hc)
	// a2 is a witness until its budget (150 ms from 250 ms) is over, then closed
	require.Eventually(t, func() bool {
		_, err := (*hc).Write([]byte{0})
		return err != nil
	}, time.Second, 10*time.Millisecond, "a2's connection closed")
	require.NoError(t, c.Close())
	rxGoroutines(t, base)
	assert.Equal(t, 0, rxWaitingOuter(s))
}

// §12.3: a ClientHello offering early_data is not replayed: the first route keeps it.
func TestRXRelayEarlyDataNotReplayed(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	a := rxLeaf("a", rxTo(hole), 100)
	b := rxLeaf("b", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = rxExchangeTLS(t, c, rxClientHello(true, 0), 0, 400*time.Millisecond)
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)
	assert.Equal(t, int32(0), b.dials.Load(), "no other route for an unreplayable start")
	assert.Equal(t, 0, rxAvoidEntries(s))
}

// §12.3: an alert neither wins nor blames; with nothing better it reaches the client.
func TestRXRelayAlert(t *testing.T) {
	ok, alert := rxServe(t, rxTLSServer(0)), rxServe(t, rxAlertServer)
	t.Run("a valid reply wins over an alert", func(t *testing.T) {
		a := rxLeaf("a", rxTo(alert), 100)
		b := rxLeaf("b", rxTo(ok), 100)
		_, s := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		start := time.Now()
		got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxServerHello, got)
		assert.Less(t, time.Since(start), 120*time.Millisecond, "an alert moves the next attempt up")
		assert.Equal(t, C.Chain{"b", "fb"}, c.Chains())
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, 0, rxAvoidEntries(s), "an alert is no proof")
	})
	t.Run("only alerts: the first is passed on", func(t *testing.T) {
		a := rxLeaf("a", rxTo(alert), 100)
		b := rxLeaf("b", rxTo(alert), 100)
		_, s := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		require.NoError(t, err)
		got := make([]byte, len(rxAlert))
		_, err = io.ReadFull(c, got)
		require.NoError(t, err)
		assert.Equal(t, rxAlert, got)
		assert.Equal(t, C.Chain{"a", "fb"}, c.Chains())
		assert.Equal(t, 0, rxAvoidEntries(s))
	})
}

// §9.5: every route fails: one error that stops the tunnel's retry, nobody blamed.
func TestRXRelayDestinationDown(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 100)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2)
	base := runtime.NumGoroutine()
	start := time.Now()
	_, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.Error(t, err)
	assert.ErrorIs(t, err, C.ErrRXPlanExhausted)
	assert.Less(t, time.Since(start), 300*time.Millisecond, "failures move the plan along")
	assert.Equal(t, int32(1), l1.dials.Load())
	assert.Equal(t, int32(1), l2.dials.Load())
	assert.Equal(t, int32(1), m2.dials.Load())
	rxNoBlame(t, inner, l1)
	assert.Equal(t, 0, rxAvoidEntries(s))
	rxGoroutines(t, base+2) // upstream's dial-failure checks may still be finishing
	assert.Equal(t, 0, rxWaitingOuter(s))
	assert.Equal(t, 0, rxWaiting(inner))

	// silent everywhere: the plan ends at its deadline
	hole := rxServe(t, rxBlackhole)
	a, b := rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(hole), 100)
	_, s2 := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := s2.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = c.Write(rxClientHello(false, 0))
	assert.ErrorIs(t, err, C.ErrRXPlanExhausted)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Equal(t, 0, rxAvoidEntries(s2))
}

// Non-TLS first bytes and a server that speaks first keep the first route.
func TestRXRelayNotReplayable(t *testing.T) {
	echo := rxServe(t, func(c net.Conn) { _, _ = io.Copy(c, c) })
	greet := rxServe(t, func(c net.Conn) { _, _ = c.Write([]byte("220 hi\r\n")); _, _ = io.Copy(io.Discard, c) })
	t.Run("plain text", func(t *testing.T) {
		a, b := rxLeaf("a", rxTo(echo), 100), rxLeaf("b", rxTo(echo), 100)
		_, s := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
		require.NoError(t, err)
		got := make([]byte, 18)
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err = io.ReadFull(c, got)
		require.NoError(t, err)
		assert.Equal(t, "GET / HTTP/1.1\r\n\r\n", string(got))
		assert.NotNil(t, c.(*rxRelayConn).passConn())
	})
	t.Run("server first", func(t *testing.T) {
		a, b := rxLeaf("a", rxTo(greet), 100), rxLeaf("b", rxTo(greet), 100)
		_, s := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		got := make([]byte, 8)
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err = io.ReadFull(c, got)
		require.NoError(t, err)
		assert.Equal(t, "220 hi\r\n", string(got))
		assert.Equal(t, int32(0), b.dials.Load())
	})
	t.Run("empty handshake write", func(t *testing.T) {
		a, b := rxLeaf("a", rxTo(greet), 100), rxLeaf("b", rxTo(greet), 100)
		_, s := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		n, err := c.Write(nil)
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.False(t, c.(*rxRelayConn).NeedHandshake())
	})
}

// A ClientHello in pieces (a big one spans two TCP segments) is collected by record
// length and replayed whole.
func TestRXRelayFragmentedHello(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	a, b := rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	hello := rxClientHello(false, 1500)
	got, err := rxExchangeTLS(t, c, hello, 3, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	assert.Equal(t, C.Chain{"b", "fb"}, c.Chains())
	rc := c.(*rxRelayConn)
	rc.mu.Lock()
	assert.Nil(t, rc.hello)
	rc.mu.Unlock()
}

// The winner leaves the plan's deadline: it keeps working past it.
func TestRXRelayWinnerOutlivesDeadline(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	a, b := rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	time.Sleep(rxFast.deadline + 200*time.Millisecond)
	for i := 0; i < 3; i++ {
		_, err = c.Write([]byte("data"))
		require.NoError(t, err)
		got := make([]byte, 4)
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err = io.ReadFull(c, got)
		require.NoError(t, err)
	}
}

// §9.9: a winner needing front headroom (vision) after the copy sized its buffer for
// another route; concurrent close and deadlines during a race.
func TestRXRelayHeadroomAndConcurrency(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	a := rxLeaf("a", rxTo(hole), 100)
	b := rxLeaf("b", func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		nc, err := rxTo(ok)(ctx, m)
		if err != nil {
			return nil, err
		}
		return &headroomConn{Conn: nc}, nil
	}, 100)
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	rc := c.(*rxRelayConn)
	require.NotNil(t, rc.passConn())
	buffer := buf.New() // no front headroom
	buffer.Write([]byte("after"))
	require.NotPanics(t, func() { require.NoError(t, rc.WriteBuffer(buffer)) })
	got := make([]byte, 5)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, err = io.ReadFull(c, got)
	require.NoError(t, err)
	assert.Equal(t, "after", string(got))

	// close and deadlines while the race runs
	for i := 0; i < 20; i++ {
		a2, b2 := rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(ok), 100)
		_, s2 := rxFbGroup(t, rxRelayOpt, a2, b2)
		c, err := s2.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = c.Write(rxClientHello(false, 0))
			_, _ = c.Read(make([]byte, 16))
		}()
		time.Sleep(time.Duration(i*10) * time.Millisecond)
		_ = c.SetDeadline(time.Now().Add(time.Millisecond))
		_ = c.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("I/O did not end on close")
		}
	}
}
