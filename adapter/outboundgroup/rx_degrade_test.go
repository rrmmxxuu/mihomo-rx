package outboundgroup

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxProbeScript answers verification and regression probes by node name: a delay, 0 for
// a failure. A gated node's probe waits for its gate (or the group's context).
type rxProbeScript struct {
	mu      sync.Mutex
	res     map[string]uint16
	calls   []string
	gates   map[string]chan struct{}
	entered chan string
}

func newRXProbeScript() *rxProbeScript {
	return &rxProbeScript{res: map[string]uint16{}, gates: map[string]chan struct{}{}, entered: make(chan string, 64)}
}

// set takes name, delay pairs.
func (p *rxProbeScript) set(kv ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := 0; i+1 < len(kv); i += 2 {
		p.res[kv[i].(string)] = uint16(kv[i+1].(int))
	}
}

func (p *rxProbeScript) gate(name string) chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := make(chan struct{})
	p.gates[name] = g
	return g
}

func (p *rxProbeScript) ungate(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.gates, name)
}

func (p *rxProbeScript) probe(ctx context.Context, leaf C.Proxy, _ time.Duration) (uint16, error) {
	name := leaf.Name()
	p.mu.Lock()
	p.calls = append(p.calls, name)
	g := p.gates[name]
	p.mu.Unlock()
	select {
	case p.entered <- name:
	default:
	}
	if g != nil {
		select {
		case <-g:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	p.mu.Lock()
	d := p.res[name]
	p.mu.Unlock()
	if d == 0 {
		return 0, errors.New("probe failed")
	}
	return d, nil
}

func (p *rxProbeScript) callList() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

// reset forgets the probes so far (calls and entries).
func (p *rxProbeScript) reset() {
	p.mu.Lock()
	p.calls = nil
	p.mu.Unlock()
	for {
		select {
		case <-p.entered:
		default:
			return
		}
	}
}

// rxDegEnv is a fallback with degrade under a virtual clock, scripted probes and
// manually driven regression rounds.
type rxDegEnv struct {
	t    *testing.T
	f    *Fallback
	s    *rxFb
	pr   *rxProbeScript
	clk  *rxClock
	prov *rxFakeProvider
	done chan struct{}
}

var rxDegOpt = FallbackOption{Failover: true, Degrade: true}

func newRXDeg(t *testing.T, opt FallbackOption, members ...C.Proxy) *rxDegEnv {
	t.Helper()
	prov := &rxFakeProvider{proxies: members, version: 1}
	f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, TestTimeout: 2000},
		opt, rxNode("COMPATIBLE"), []P.ProxyProvider{prov})
	require.NoError(t, err)
	s := f.rx.st
	require.NotNil(t, s)
	e := &rxDegEnv{t: t, f: f, s: s, pr: newRXProbeScript(), clk: newRXClock(), prov: prov, done: make(chan struct{}, 64)}
	s.timing = rxFast
	s.noScheduler = true
	s.now = e.clk.Now
	s.probe = e.pr.probe
	s.verifyDone = func() { e.done <- struct{}{} }
	// the verification mechanics as before §13: no confirm gate, a fixed hold; e.gate()
	// turns the production behaviour on (its confirms run on the virtual clock)
	s.degradeConfirm, s.fixedHold = 0, true
	s.after = func(time.Duration, func()) func() { return func() {} }
	t.Cleanup(func() {
		f.RXRetire()
		s.wg.Wait()
	})
	return e
}

// cue starts a verification of m and waits for its end.
func (e *rxDegEnv) cue(m, rescuer C.Proxy) {
	e.t.Helper()
	e.s.cue(m, "test cue", rescuer)
	e.waitVerify()
}

// gate turns on the production degrade (§13): the confirm gate, the hold proportional
// to the bad time, the short-outage rounds.
func (e *rxDegEnv) gate() *rxDegEnv {
	e.s.mu.Lock()
	e.s.degradeConfirm, e.s.fixedHold = rxDegradeConfirm, false
	e.s.mu.Unlock()
	return e
}

// confirm advances the clock to the pending confirm and waits for it.
func (e *rxDegEnv) confirm() {
	e.t.Helper()
	var at time.Time
	e.s.mu.Lock()
	for _, m := range e.s.members {
		if m.confirm != nil && (at.IsZero() || m.confirm.at.Before(at)) {
			at = m.confirm.at
		}
	}
	e.s.mu.Unlock()
	require.False(e.t, at.IsZero(), "no confirm pending")
	if d := at.Sub(e.clk.Now()); d > 0 {
		e.clk.Add(d)
	}
	e.s.confirmDue()
	e.waitVerify()
}

func (e *rxDegEnv) waitVerify() {
	e.t.Helper()
	select {
	case <-e.done:
	case <-time.After(3 * time.Second):
		e.t.Fatal("verification did not end")
	}
}

// noVerify asserts that a cue starts no verification.
func (e *rxDegEnv) noVerify(m C.Proxy) {
	e.t.Helper()
	e.s.cue(m, "test cue", nil)
	select {
	case <-e.done:
		e.t.Fatal("unexpected verification")
	case <-time.After(50 * time.Millisecond):
	}
}

// round advances the clock by d and runs one regression round.
func (e *rxDegEnv) round(d time.Duration) bool {
	e.clk.Add(d)
	return e.s.regressRound()
}

// member returns a copy of m's rx state.
func (e *rxDegEnv) member(p C.Proxy) rxMember {
	e.s.mu.Lock()
	defer e.s.mu.Unlock()
	if m := e.s.peekLocked(p); m != nil {
		return *m
	}
	return rxMember{}
}

func (e *rxDegEnv) firstMember() string {
	e.t.Helper()
	cands, _, ok := e.s.plan(rxMeta(e.t), rxMetaTarget, false)
	require.True(e.t, ok)
	require.NotEmpty(e.t, cands)
	return cands[0].member.Name()
}

func (e *rxDegEnv) planMembers() []string {
	e.t.Helper()
	cands, _, ok := e.s.plan(rxMeta(e.t), rxMetaTarget, false)
	require.True(e.t, ok)
	var out []string
	for _, c := range cands {
		if len(out) == 0 || out[len(out)-1] != c.member.Name() {
			out = append(out, c.member.Name())
		}
	}
	return out
}

// rxLogs collects log lines of the group "fb".
type rxLogs struct {
	mu    sync.Mutex
	lines []string
}

func rxCaptureLogs(t *testing.T) *rxLogs {
	l := &rxLogs{}
	sub := log.Subscribe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range sub {
			if strings.Contains(ev.Payload, " fb: ") {
				l.mu.Lock()
				l.lines = append(l.lines, ev.Payload)
				l.mu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		log.UnSubscribe(sub)
		<-done
	})
	return l
}

// wait waits for a line containing want.
func (l *rxLogs) wait(t *testing.T, want string) {
	t.Helper()
	ok := assert.Eventually(t, func() bool { return l.has(want) }, 2*time.Second, 5*time.Millisecond)
	if !ok {
		l.mu.Lock()
		t.Errorf("no log line with %q in:\n%s", want, strings.Join(l.lines, "\n"))
		l.mu.Unlock()
	}
}

func (l *rxLogs) has(want string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.lines {
		if strings.Contains(s, want) {
			return true
		}
	}
	return false
}

// --- verification -----------------------------------------------------------------

// §12.7: both nodes of a url-test member bad and a later member passing: degraded.
func TestRXDegradeVerifyTwoOfTwo(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	_, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	logs := rxCaptureLogs(t)
	e.pr.set("l1", 0, "l2", 0, "m2", 80)

	assert.Equal(t, "m1", e.f.Now())
	e.cue(m1, nil)
	st := e.member(m1)
	require.Equal(t, rxDegraded, st.state)
	assert.False(t, st.verifying)
	assert.Equal(t, 120*time.Second, st.hold)
	calls := e.pr.callList()
	require.Len(t, calls, 3)
	assert.ElementsMatch(t, []string{"l1", "l2"}, calls[:2], "both nodes, cold")
	assert.Equal(t, "m2", calls[2], "control")
	assert.Equal(t, "m2", e.f.Now())
	assert.Equal(t, "m2", e.firstMember())
	logs.wait(t, "fb: m1 degraded (test cue, verified: 2/2 failed [failed, failed], control m2 80 ms), back in 120s at the earliest")
	logs.wait(t, "fb: m1 -> m2 (m1 degraded)")
}

// §12.7: a member with one path: 1/1.
func TestRXDegradeVerifyOneOfOne(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m1", 0, "m2", 90)
	e.cue(m1, nil)
	assert.Equal(t, rxDegraded, e.member(m1).state)
	assert.Equal(t, []string{"m1", "m2"}, e.pr.callList())
}

// §12.7: one node passing refutes; the member is Good, and not verified again for a
// minute.
func TestRXDegradeVerifyMixed(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	_, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("l1", 0, "l2", 150, "m2", 80)
	e.cue(m1, nil)
	st := e.member(m1)
	assert.Equal(t, rxGood, st.state)
	assert.ElementsMatch(t, []string{"l1", "l2"}, e.pr.callList(), "no control needed")

	e.clk.Add(59 * time.Second)
	e.noVerify(m1)
	e.clk.Add(2 * time.Second)
	e.pr.reset()
	e.cue(m1, nil)
	assert.Len(t, e.pr.callList(), 2, "verified again after a minute")
	assert.Equal(t, "m1", e.firstMember())
}

// "Bad" includes slower than 2 x good-delay; exactly 2 x good-delay passes.
func TestRXDegradeVerifySlowIsBad(t *testing.T) {
	for _, tc := range []struct {
		delay    int
		degraded bool
	}{{2001, true}, {2000, false}} {
		l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
		_, m1 := rxInner(t, "m1", l1, l2)
		m2 := rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		e.pr.set("l1", tc.delay, "l2", 0, "m2", 80)
		e.cue(m1, nil)
		assert.Equal(t, tc.degraded, e.member(m1).state == rxDegraded, "delay %d", tc.delay)
	}
}

// §12.7: no later member passing means a widespread problem: no change.
func TestRXDegradeNoPassingControl(t *testing.T) {
	t.Run("none passes", func(t *testing.T) {
		m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2, m3)
		logs := rxCaptureLogs(t)
		e.cue(m1, nil)
		assert.NotEqual(t, rxDegraded, e.member(m1).state)
		assert.Equal(t, []string{"m1", "m2", "m3"}, e.pr.callList(), "later members one by one")
		assert.Equal(t, "m1", e.firstMember())
		logs.wait(t, "fb: m1 test cue, verified 1/1 failed but no later member passed: widespread problem, no penalty")
		e.noVerify(m1) // quiet for a minute
	})
	t.Run("rescuer first", func(t *testing.T) {
		m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2, m3)
		e.pr.set("m2", 90, "m3", 90)
		e.cue(m1, m3)
		assert.Equal(t, rxDegraded, e.member(m1).state)
		assert.Equal(t, []string{"m1", "m3"}, e.pr.callList())
	})
	t.Run("then in order", func(t *testing.T) {
		m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2, m3)
		e.pr.set("m3", 90)
		e.cue(m1, nil)
		assert.Equal(t, rxDegraded, e.member(m1).state)
		assert.Equal(t, []string{"m1", "m2", "m3"}, e.pr.callList())
	})
	t.Run("a control slower than 2 x good-delay does not pass", func(t *testing.T) {
		m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		e.pr.set("m2", 2500)
		e.cue(m1, nil)
		assert.NotEqual(t, rxDegraded, e.member(m1).state)
	})
}

// §9.6b: during verification the member is suspect: new connections start at the next
// one; refuted, it is first again.
func TestRXDegradeSuspectDuringVerification(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	g := e.pr.gate("m1")
	e.s.cue(m1, "test cue", nil)
	select {
	case <-e.pr.entered:
	case <-time.After(time.Second):
		t.Fatal("no probe")
	}
	assert.True(t, e.member(m1).verifying)
	assert.Equal(t, "m2", e.firstMember())
	assert.Equal(t, "m2", e.f.Now())
	e.noVerify(m1) // one verification at a time

	e.pr.set("m1", 120)
	close(g)
	e.waitVerify()
	assert.Equal(t, rxGood, e.member(m1).state)
	assert.Equal(t, "m1", e.firstMember())
	assert.Equal(t, "m1", e.f.Now())
}

// §12.4 "on degrade waiting connections advance": a connection waiting on the member
// that was just degraded starts its next attempt at once, not at its slot.
func TestRXDegradeAdvancesWaitingConnections(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	m1 := rxLeaf("m1", rxTo(hole), 100)
	m2 := rxLeaf("m2", rxTo(ok), 100)
	m2.starts = make(chan time.Time, 1)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.s.timing = rxTiming{t0Min: time.Second, t0Max: 1500 * time.Millisecond, step: time.Second, deadline: 5 * time.Second}
	e.pr.set("m1", 0, "m2", 80)

	start := time.Now()
	c, err := e.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	res := make(chan error, 1)
	go func() {
		_, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 3*time.Second)
		res <- err
	}()
	time.Sleep(100 * time.Millisecond) // the ClientHello is out on m1
	e.cue(m1, nil)
	require.Equal(t, rxDegraded, e.member(m1).state)
	select {
	case at := <-m2.starts:
		assert.Less(t, at.Sub(start), 700*time.Millisecond, "a1 started at the degrade, not at T0 (1 s)")
	case <-time.After(2 * time.Second):
		t.Fatal("a1 did not start")
	}
	require.NoError(t, <-res)
	assert.Equal(t, C.Chain{"m2", "fb"}, c.Chains())
}

// A pin is upstream behaviour: no verification starts, a pin change voids one running.
func TestRXDegradePinVoidsVerification(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	e.pr.set("m1", 0, "m3", 90)

	require.NoError(t, e.f.Set("m2"))
	e.noVerify(m1)
	assert.Equal(t, "m2", e.f.Now())
	_, _, ok := e.s.plan(rxMeta(t), rxMetaTarget, false)
	assert.False(t, ok, "no relay plan under a pin")

	e.f.ForceSet("")
	e.pr.reset()
	g := e.pr.gate("m1")
	e.s.cue(m1, "test cue", nil)
	<-e.pr.entered
	require.NoError(t, e.f.Set("m3")) // pin change while verifying
	close(g)
	e.waitVerify()
	assert.NotEqual(t, rxDegraded, e.member(m1).state, "the verification of an older generation is void")
}

// --- regression -------------------------------------------------------------------

// rxDegrade degrades m (its probes failing, the next member passing).
func (e *rxDegEnv) degradeNow(m C.Proxy, paths ...string) {
	e.t.Helper()
	for _, p := range paths {
		e.pr.set(p, 0)
	}
	e.cue(m, nil)
	require.Equal(e.t, rxDegraded, e.member(m).state)
}

// recoverNow runs passing rounds every step until m is Good; it returns the time from
// the degrade to the return.
func (e *rxDegEnv) recoverNow(m C.Proxy, step time.Duration, paths ...string) time.Duration {
	e.t.Helper()
	for _, p := range paths {
		e.pr.set(p, 300)
	}
	at := e.member(m).degradedAt
	for i := 0; i < 200; i++ {
		e.round(step)
		if st := e.member(m); st.state == rxGood {
			return st.recoveredAt.Sub(at)
		}
	}
	e.t.Fatal("no recovery")
	return 0
}

// §9.6: good/bad/good x5: back only at the 5th good round in a row, past the hold.
func TestRXRegressGoodBadGood(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, FallbackOption{Failover: true, Degrade: true, RecoverInterval: 30}, m1, m2)
	logs := rxCaptureLogs(t)
	e.pr.set("m2", 80)
	e.degradeNow(m1, "l1", "l2")
	e.s.carried(m2)

	seq := []int{300, 0, 300, 300, 300, 300, 310}
	for i, d := range seq {
		e.pr.set("l1", d)
		e.pr.reset()
		still := e.round(30 * time.Second)
		assert.Equal(t, []string{"l1"}, e.pr.callList(), "round %d: the first-choice node only", i)
		st := e.member(m1)
		if i < len(seq)-1 {
			require.Equal(t, rxDegraded, st.state, "round %d", i)
			require.True(t, still)
		} else {
			require.Equal(t, rxGood, st.state, "back at the 5th good round in a row (210 s)")
			assert.False(t, still)
		}
	}
	inner.rx.mu.Lock()
	committed := inner.rx.committed
	inner.rx.mu.Unlock()
	assert.Same(t, l1, committed.(*rxNode2), "the leaf is committed to the url-test")
	assert.Equal(t, "m1", e.f.Now())
	logs.wait(t, "fb: m1 recovered (5 rounds, 300/300/300/300/310 ms on l1), back from m2")
}

// The hold binds when the passes come sooner; a pass must be within good-delay.
func TestRXRegressHoldAndGoodDelay(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m2", 80)
	e.degradeNow(m1, "m1")
	e.pr.set("m1", 300)
	for i := 1; i <= 7; i++ { // 15 ... 105 s: 7 passes, hold not over
		e.round(15 * time.Second)
		require.Equal(t, rxDegraded, e.member(m1).state, "%d s", 15*i)
	}
	e.pr.set("m1", 1001) // over good-delay: the count restarts
	e.round(15 * time.Second)
	require.Equal(t, rxDegraded, e.member(m1).state)
	assert.Equal(t, 0, e.member(m1).regPasses)
	e.pr.set("m1", 1000)
	for i := 0; i < 4; i++ {
		e.round(15 * time.Second)
		require.Equal(t, rxDegraded, e.member(m1).state)
	}
	e.round(15 * time.Second)
	assert.Equal(t, rxGood, e.member(m1).state)
}

// §9.6: degrading again within 10 minutes of a return backs off (300 s, then 600 s);
// 30 minutes after a return it resets. Between 10 and 30 minutes the level stays.
func TestRXRegressBackoff(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m2", 80)
	step := 15 * time.Second

	e.degradeNow(m1, "m1")
	assert.Equal(t, 120*time.Second, e.member(m1).hold)
	assert.Equal(t, 120*time.Second, e.recoverNow(m1, step, "m1"))

	e.clk.Add(5 * time.Minute)
	e.degradeNow(m1, "m1")
	assert.Equal(t, 300*time.Second, e.member(m1).hold)
	assert.Equal(t, 300*time.Second, e.recoverNow(m1, step, "m1"))

	e.clk.Add(9 * time.Minute)
	e.degradeNow(m1, "m1")
	assert.Equal(t, 600*time.Second, e.member(m1).hold)
	assert.Equal(t, 600*time.Second, e.recoverNow(m1, step, "m1"))

	e.clk.Add(10 * time.Minute)
	e.degradeNow(m1, "m1")
	assert.Equal(t, 600*time.Second, e.member(m1).hold, "capped at 600 s")
	e.recoverNow(m1, step, "m1")

	e.clk.Add(20 * time.Minute)
	e.degradeNow(m1, "m1")
	assert.Equal(t, 600*time.Second, e.member(m1).hold, "between 10 and 30 minutes: kept")
	e.recoverNow(m1, step, "m1")

	e.clk.Add(30 * time.Minute)
	e.degradeNow(m1, "m1")
	assert.Equal(t, 120*time.Second, e.member(m1).hold, "reset after 30 minutes")
}

// §12.9: a change of the member's first-choice node restarts the count; a result for a
// node that changed while it was measured is undecidable and ends the streak (review 2:
// no resuming it on a later return to that node); a new cue resets the count.
func TestRXRegressLeafChangeAndCue(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m2", 80)
	e.degradeNow(m1, "l1", "l2")
	e.pr.set("l1", 300, "l2", 300)

	for i := 0; i < 3; i++ {
		e.round(15 * time.Second)
	}
	st := e.member(m1)
	assert.Equal(t, 3, st.regPasses)
	assert.Same(t, l1, st.reg.leaf.(*rxNode2))

	// the node changes while it is measured: that round counts for nothing
	e.pr.reset()
	g := e.pr.gate("l1")
	res := make(chan bool, 1)
	go func() { res <- e.round(15 * time.Second) }()
	<-e.pr.entered
	require.True(t, inner.rxCommitLeaf(l2))
	close(g)
	<-res
	e.pr.ungate("l1")
	assert.Equal(t, 0, e.member(m1).regPasses)
	assert.Nil(t, e.member(m1).reg.leaf)

	// the next round is on l2: the count restarts
	e.round(15 * time.Second)
	st = e.member(m1)
	assert.Same(t, l2, st.reg.leaf.(*rxNode2))
	assert.Equal(t, 1, st.regPasses)

	// a new cue on a degraded member resets the count (no verification)
	e.round(15 * time.Second)
	require.Equal(t, 2, e.member(m1).regPasses)
	e.noVerify(m1)
	assert.Equal(t, 0, e.member(m1).regPasses)
	assert.Equal(t, rxDegraded, e.member(m1).state)
}

// §12.9: a later member's return restores only its eligibility as a relay route; the
// group keeps the member it uses.
func TestRXRegressLaterMemberEligibleAgain(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	logs := rxCaptureLogs(t)
	e.pr.set("m3", 80)
	e.degradeNow(m2, "m2")
	assert.Equal(t, []string{"m1", "m3"}, e.planMembers(), "a degraded member is not in the plan while others are eligible (§4.1)")
	e.s.carried(m1)
	e.recoverNow(m2, 15*time.Second, "m2")
	assert.Equal(t, []string{"m1", "m2", "m3"}, e.planMembers())
	assert.Equal(t, "m1", e.f.Now())
	logs.wait(t, "fb: m2 recovered (8 rounds, 300/300/300/300/300 ms on m2), eligible again") // 8 passes in a row by the end of the hold
}

// Regression probes every degraded member, front first, at most two at a time.
func TestRXRegressConcurrency(t *testing.T) {
	m1, m2, m3, m4 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100), rxLeaf("m4", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3, m4)
	e.pr.set("m4", 80)
	e.degradeNow(m1, "m1")
	e.degradeNow(m2, "m2")
	e.degradeNow(m3, "m3")
	gates := []chan struct{}{e.pr.gate("m1"), e.pr.gate("m2"), e.pr.gate("m3")}
	e.pr.reset()
	res := make(chan bool, 1)
	go func() { res <- e.round(15 * time.Second) }()
	first := map[string]bool{<-e.pr.entered: true, <-e.pr.entered: true}
	select {
	case n := <-e.pr.entered:
		t.Fatalf("third probe %s while two run", n)
	case <-time.After(100 * time.Millisecond):
	}
	assert.Equal(t, map[string]bool{"m1": true, "m2": true}, first, "front members first")
	for _, g := range gates {
		close(g)
	}
	assert.True(t, <-res)
	assert.ElementsMatch(t, []string{"m1", "m2", "m3"}, e.pr.callList())
}

// A pin pauses regression (no probes) and, being upstream behaviour, wins.
func TestRXRegressPinPauses(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m2", 80)
	e.degradeNow(m1, "m1")
	e.pr.set("m1", 300)
	require.NoError(t, e.f.Set("m1"))
	assert.Equal(t, "m1", e.f.Now(), "the pin wins over the state")
	e.pr.reset()
	for i := 0; i < 10; i++ {
		assert.True(t, e.round(15*time.Second))
	}
	assert.Empty(t, e.pr.callList())
	assert.Equal(t, rxDegraded, e.member(m1).state)
	e.f.ForceSet("")
	assert.Equal(t, "m2", e.f.Now())
	e.recoverNow(m1, 15*time.Second, "m1")
	assert.Equal(t, "m1", e.f.Now())
}

// The scheduler: started by a degrade, ticking only while a member is degraded, gone
// after a return, a reload (RXRetire) or a provider replacing the member; no leaks.
func TestRXRegressSchedulerLifecycle(t *testing.T) {
	setup := func(t *testing.T) (*rxDegEnv, chan time.Time, C.Proxy, int) {
		m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		tick := make(chan time.Time)
		e.s.noScheduler = false
		e.s.newTicker = func(time.Duration) (<-chan time.Time, func()) { return tick, func() {} }
		e.pr.set("m2", 80)
		base := runtime.NumGoroutine()
		e.degradeNow(m1, "m1")
		require.Eventually(t, func() bool {
			e.s.mu.Lock()
			defer e.s.mu.Unlock()
			return e.s.scheduling
		}, time.Second, 5*time.Millisecond)
		return e, tick, m1, base
	}
	scheduling := func(e *rxDegEnv) bool {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		return e.s.scheduling
	}

	t.Run("stops after the return", func(t *testing.T) {
		e, tick, m1, base := setup(t)
		e.pr.set("m1", 300)
		for i := 0; i < 8; i++ { // 8 rounds of 15 s: back at the end of the hold
			e.clk.Add(15 * time.Second)
			tick <- time.Now()
			// the round finishes before the clock moves on
			require.Eventually(t, func() bool {
				st := e.member(m1)
				return st.regPasses == i+1 || st.state == rxGood
			}, time.Second, time.Millisecond)
		}
		require.Eventually(t, func() bool { return e.member(m1).state == rxGood }, time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return !scheduling(e) }, time.Second, 5*time.Millisecond)
		rxGoroutines(t, base)
	})
	t.Run("stops on reload", func(t *testing.T) {
		e, tick, _, base := setup(t)
		e.clk.Add(15 * time.Second)
		tick <- time.Now()
		e.f.RXRetire()
		done := make(chan struct{})
		go func() { e.s.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("scheduler still running after RXRetire")
		}
		assert.False(t, scheduling(e))
		rxGoroutines(t, base)
		e.noVerify(e.f.GetProxies(false)[1]) // retired: no new work
	})
	t.Run("stops when the provider replaces the member", func(t *testing.T) {
		e, tick, _, base := setup(t)
		e.prov.set(rxLeaf("m1", rxRefused, 100), e.f.GetProxies(false)[1])
		e.clk.Add(15 * time.Second)
		tick <- time.Now()
		require.Eventually(t, func() bool { return !scheduling(e) }, time.Second, 5*time.Millisecond)
		rxGoroutines(t, base)
		assert.Equal(t, "m1", e.f.Now(), "the new m1 is Unknown and alive")
	})
	t.Run("a verification running at the reload ends", func(t *testing.T) {
		m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		base := runtime.NumGoroutine()
		e.pr.gate("m1")
		e.s.cue(m1, "test cue", nil)
		<-e.pr.entered
		e.f.RXRetire()
		e.waitVerify()
		assert.NotEqual(t, rxDegraded, e.member(m1).state)
		rxGoroutines(t, base)
	})
}
