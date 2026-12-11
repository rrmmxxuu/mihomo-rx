package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/shadowsocks/shadowaead"
	"github.com/metacubex/mihomo/transport/snell"

	"github.com/stretchr/testify/assert"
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

// §14 item 2: a cooldown starting voids a pending confirm (and its suspect state): the
// member is not degraded during the cooldown.
func TestRXConfirmDroppedByCooldown(t *testing.T) {
	a := rxLeaf("a", rxRefused, 100)
	b := rxLeaf("b", rxRefused, 100)
	_, c := rxInner(t, "c", a)
	e := newRXDeg(t, rxDegOpt, a, b, c).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("a", 80, "b", 0)
	e.cue(b, nil)
	require.NotNil(t, e.member(b).confirm)

	e.pr.set("a", 0)
	e.cue(a, nil) // b suspect, c on a's node: widespread
	require.True(t, e.s.cooling())
	st := e.member(b)
	assert.Nil(t, st.confirm, "the confirm is cancelled")
	assert.False(t, st.verifying, "b is no longer suspect")
	assert.Contains(t, e.planMembers(), "b")
	logs.wait(t, "1 pending verification(s) or confirm(s) dropped)")

	e.pr.reset()
	e.pr.set("a", 80)
	e.clk.Add(rxDegradeConfirm)
	e.s.confirmDue()
	e.s.wg.Wait()
	require.True(t, e.s.cooling())
	assert.NotEqual(t, rxDegraded, e.member(b).state, "probes %v", e.pr.callList())
	assert.Empty(t, e.pr.callList(), "no confirm ran")
}

// §14 item 2: a verification running when a cooldown starts is void.
func TestRXVerifyDroppedByCooldown(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3).gate()
	e.pr.set("m1", 0, "m2", 0, "m3", 80)
	g := e.pr.gate("m1")
	e.s.cue(m1, "test cue", nil)
	require.Equal(t, "m1", <-e.pr.entered)
	e.s.mu.Lock()
	e.s.coolUntil = e.clk.Now().Add(time.Minute)
	e.s.coolStartLocked(e.clk.Now())
	e.s.mu.Unlock()
	close(g)
	e.waitVerify()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.Nil(t, st.confirm)
	assert.False(t, st.verifying)
}

// §14 item 2: an inner charge decided before a cooldown started is dropped.
func TestRXChargeVoidAfterCooldown(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 100)
	u, _ := rxInner(t, "m1", l1, l2)
	u.rx.chargeIf(u, l1, "x.example", func() bool { return false })
	u.rx.mu.Lock()
	n := len(u.rx.targetFails)
	u.rx.mu.Unlock()
	assert.Zero(t, n, "void charge: no per-target blame")
	u.rx.chargeIf(u, l1, "x.example", func() bool { return true })
	u.rx.mu.Lock()
	n = len(u.rx.targetFails)
	u.rx.mu.Unlock()
	assert.NotZero(t, n)
}

// §14 item 3: the original control down at the confirm, another later member up: the
// confirm uses it.
func TestRXConfirmOtherControl(t *testing.T) {
	a, b, c := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100), rxLeaf("c", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, a, b, c).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("a", 0, "b", 80, "c", 80)
	e.cue(a, nil)
	require.NotNil(t, e.member(a).confirm)
	e.pr.reset()
	e.pr.set("b", 0)
	e.confirm()
	require.Equal(t, rxDegraded, e.member(a).state, "probes %v", e.pr.callList())
	assert.Equal(t, []string{"a", "b", "c"}, e.pr.callList())
	logs.wait(t, "still failing 10s after the first evidence [failed], control c 80 ms)")

	// negative: no later member passes: not degraded
	a2, b2, c2 := rxLeaf("a2", rxRefused, 100), rxLeaf("b2", rxRefused, 100), rxLeaf("c2", rxRefused, 100)
	e2 := newRXDeg(t, rxDegOpt, a2, b2, c2).gate()
	e2.pr.set("a2", 0, "b2", 80, "c2", 80)
	e2.cue(a2, nil)
	e2.pr.set("b2", 0, "c2", 0)
	e2.confirm()
	assert.NotEqual(t, rxDegraded, e2.member(a2).state)

	// negative: the control passes its probe but is suspect itself by the commit
	a3, b3 := rxLeaf("a3", rxRefused, 100), rxLeaf("b3", rxRefused, 100)
	e3 := newRXDeg(t, rxDegOpt, a3, b3).gate()
	e3.pr.set("a3", 0, "b3", 80)
	e3.cue(a3, nil)
	e3.s.mu.Lock()
	e3.s.memberLocked(b3).verifying = true
	e3.s.mu.Unlock()
	e3.confirm()
	assert.NotEqual(t, rxDegraded, e3.member(a3).state, "no usable control at the commit")
}

// §14 item 4: the gate is judged on the member's own sample time. The member failed at
// its sample, the serial controls then took 12 s, the member was up again at 8 s: not
// degraded at once; the confirm measures it again.
func TestRXGateOnOwnSample(t *testing.T) {
	a := rxLeaf("a", rxRefused, 100)
	members := []C.Proxy{a}
	for _, name := range []string{"b", "c", "d", "e", "f", "g", "rescue"} {
		members = append(members, rxLeaf(name, rxRefused, 100))
	}
	e := newRXDeg(t, rxDegOpt, members...).gate()
	start := e.clk.Now()
	e.s.probe = func(_ context.Context, p C.Proxy, timeout time.Duration) (uint16, error) {
		switch p.Name() {
		case "a":
			if e.clk.Now().Sub(start) >= 8*time.Second {
				return 80, nil
			}
			return 0, errors.New("a briefly down")
		case "rescue":
			return 80, nil
		default:
			e.clk.Add(timeout)
			return 0, context.DeadlineExceeded
		}
	}
	e.cue(a, nil)
	require.GreaterOrEqual(t, e.clk.Now().Sub(start), 10*time.Second)
	st := e.member(a)
	require.NotEqual(t, rxDegraded, st.state, "a already healthy when the controls finished")
	require.NotNil(t, st.confirm)
	assert.Equal(t, e.clk.Now(), st.confirm.at, "its failing sample older than the gate: measured again at once")
	assert.Equal(t, start, st.lastBad, "the bad time ends at its own sample")
	e.confirm()
	assert.Equal(t, rxGood, e.member(a).state, "a transient")
}

// §14 item 4: a passing regular test ends the evidence episode: a cue record from
// before it does not date the next episode back.
func TestRXPassEndsEpisode(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.s.memberCue(m1, "a.example", m2)
	e.clk.Add(10 * time.Second)
	m1.mu.Lock()
	m1.history = append(m1.history, C.DelayHistory{Time: e.clk.Now(), Delay: 90}) // a passing regular test
	m1.mu.Unlock()
	e.s.observe(e.f.GetProxies(false))
	assert.Equal(t, e.clk.Now(), e.member(m1).epEnd)
	e.clk.Add(time.Second)
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state, "no bypass through the old cue")
	assert.Equal(t, e.clk.Now(), st.badSince)
}

// §14 item 6: the carried per-target avoidance of a member whose provider loads after
// the reload is kept (parked by name) and applies when the member appears.
func TestRXCarryAvoidanceLateMember(t *testing.T) {
	r := newRXReload(t)
	a := rxLeaf("a", rxRefused, 100)
	old := r.install(r.gen(rxDegOpt, a, rxLeaf("b", rxRefused, 100)))
	old.s.memberProof(a, "x.example", "", old.f.GetProxies(false)[1])
	next := r.install(r.gen(rxDegOpt, rxLeaf("b", rxRefused, 100)))
	require.True(t, rxAvoided(next.s, a, "x.example"))
	next.s.observe(next.f.GetProxies(false)) // only b: a's active entries would be pruned
	a2 := rxLeaf("a", rxRefused, 100)
	next.prov.set(a2, next.f.GetProxies(false)[0])
	require.True(t, rxAvoided(next.s, a2, "x.example"), "unexpired avoidance of late-loaded a")
	assert.Equal(t, []string{"b", "a"}, rxOrderFor(next, "x.example"), "a tried after b for that target")

	// carried on through another reload before a appears
	third := r.install(r.gen(rxDegOpt, rxLeaf("b", rxRefused, 100)))
	assert.True(t, rxAvoided(third.s, a2, "x.example"))
	// and past its TTL it is gone, swept by observe
	r.clk.Add(rxTargetTTL + time.Second)
	third.s.mu.Lock()
	third.s.lastObserve = time.Time{}
	third.s.mu.Unlock()
	third.s.observe(third.f.GetProxies(false))
	third.s.mu.Lock()
	n := len(third.s.parked)
	third.s.mu.Unlock()
	assert.Zero(t, n)
}

func rxOrderFor(e *rxDegEnv, target string) []string {
	views := e.s.views(e.f.GetProxies(false))
	e.s.mu.Lock()
	defer e.s.mu.Unlock()
	order, _ := e.s.orderLocked(views, target, e.s.now())
	var out []string
	for _, p := range order {
		out = append(out, p.Name())
	}
	return out
}

// §14 item 7: the later member's regular test failed (stale: it is up again); a cue in
// the cooldown checks it with a cold probe, ends the cooldown, and it is the control of
// the verification that follows.
func TestRXCooldownCheckStaleLater(t *testing.T) {
	a, b := rxLeaf("a", rxRefused, 0), rxLeaf("b", rxRefused, 0)
	e := newRXDeg(t, rxDegOpt, a, b).gate()
	logs := rxCaptureFresh(t)
	e.cue(a, nil) // a fails, b suspect by its failed test: widespread
	require.True(t, e.s.cooling())
	e.pr.reset()
	e.pr.set("b", 80)
	e.clk.Add(rxCooldownCheckEvery)
	checked := make(chan struct{}, 1)
	e.s.checkDone = func() { checked <- struct{}{} }
	e.s.cue(a, "continued failure", b)
	select {
	case <-checked:
	case <-time.After(time.Second):
		t.Fatal("cooldown did not run a check")
	}
	require.Contains(t, e.pr.callList(), "b")
	require.False(t, e.s.cooling())
	e.waitVerify()
	st := e.member(a)
	assert.NotNil(t, st.confirm, "verified against b: waits for its confirm")
	logs.wait(t, "fb: b passed a check (80 ms on b) while a continued failure: not widespread, cooldown over, verifying a")
	logs.wait(t, "control b 80 ms: degraded if still failing in")

	// rate-limited: a second cue right away does not probe again
	e2 := newRXDeg(t, rxDegOpt, rxLeaf("c", rxRefused, 0), rxLeaf("d", rxRefused, 0)).gate()
	c, d := e2.f.GetProxies(false)[0], e2.f.GetProxies(false)[1]
	e2.cue(c, nil)
	require.True(t, e2.s.cooling())
	e2.pr.reset()
	e2.s.cue(c, "continued failure", d)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, e2.pr.callList(), "the verification checked the later members just now")
}

// The lab's pmtu-blackhole shape: the first route delivers part of the ServerHello
// flight and stalls (no EOF); the second answers. The client gets the second's reply,
// through real TCP (the goroutine path) and through pipes.
func TestRXRelayPartialReplyThenStall(t *testing.T) {
	for _, n := range []int{1, 5, 20, len(rxBareServerHello) - 1} {
		n := n
		t.Run(fmt.Sprintf("tcp %d bytes", n), func(t *testing.T) {
			stall := make(chan struct{})
			first := rxServe(t, func(c net.Conn) {
				if _, err := rxReadRecord(c); err != nil {
					return
				}
				_, _ = c.Write(rxBareServerHello[:n])
				<-stall
			})
			t.Cleanup(func() { close(stall) }) // before rxServe's own cleanup waits for it
			second := rxServe(t, rxTLSServer(0))
			f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("first", rxTo(first), 100), rxLeaf("second", rxTo(second), 100))
			conn, err := f.DialContext(context.Background(), rxMeta(t))
			require.NoError(t, err)
			defer conn.Close()
			got, err := rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, 3*time.Second)
			require.NoError(t, err)
			require.Equal(t, rxServerHello, got)
			assert.Equal(t, "second", conn.Chains()[0])
		})
		t.Run(fmt.Sprintf("pipe %d bytes", n), func(t *testing.T) {
			stall := make(chan struct{})
			t.Cleanup(func() { close(stall) })
			first := rxLeaf("first", func(context.Context, *C.Metadata) (net.Conn, error) {
				a, b := net.Pipe()
				go func() {
					defer b.Close()
					if _, err := rxReadRecord(b); err != nil {
						return
					}
					_, _ = b.Write(rxBareServerHello[:n])
					<-stall
				}()
				return outbound.NewConn(a, &rxE2ENode{Direct: outbound.NewDirect(), name: "first"}), nil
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
			got, err := rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, 3*time.Second)
			require.NoError(t, err)
			require.Equal(t, rxServerHello, got)
		})
	}
}
