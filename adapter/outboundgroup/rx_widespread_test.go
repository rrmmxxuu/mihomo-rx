package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lab (global slowdown, rx8): the line of a plan that ended with a0's answer passed on
// read a0 after the commit had kept only the winner and released its candidate:
// "%!s(PANIC=String method: ... nil pointer dereference) ..., 0 attempt(s) failed too".
func TestRXRelayFailedPlanLogLine(t *testing.T) {
	alert := rxServe(t, rxAlertServer)
	part := rxServe(t, func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		_, _ = c.Write([]byte{0x16, 3, 3, 0, 0x50, 2})
	})
	logs := rxCaptureLogs(t)
	f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(part), 100), rxLeaf("b", rxTo(alert), 100))
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = c.Write(rxClientHello(false, 0))
	require.NoError(t, err)
	_, _ = io.ReadAll(c)
	logs.wait(t, "fb: a closed before reply")
	logs.wait(t, "1 attempt(s) failed too: its answer is passed on, no penalty")
	assert.False(t, logs.has("PANIC"))
	_ = c.Close()
}

// --- the evidence rules --------------------------------------------------------------

// A cue (verification trigger) and a proof (blame) of the relay (rx_relay.go).
func TestRXEvidenceRules(t *testing.T) {
	m1, m2 := rxNode("m1"), rxNode("m2")
	l1, l2, l3 := rxNode("l1"), rxNode("l2"), rxNode("l3")
	base := time.Now()
	ms := func(n int) time.Time { return base.Add(time.Duration(n) * time.Millisecond) }
	rec := func(idx int, member, leaf C.Proxy, start int, state rxAtState, silent bool) rxRec {
		return rxRec{idx: idx, cand: rxCand{member: member, leaf: leaf}, budget: 150 * time.Millisecond,
			start: ms(start), state: state, silent: silent}
	}
	w := rec(2, m2, l3, 250, rxAtWon, false)
	tw := ms(300) // the winner answered 50 ms after its start
	cases := []struct {
		name         string
		loser        rxRec
		cue, proof   bool
		otherwiseWhy string
	}{
		{"failed outright", rec(0, m1, l1, 0, rxAtFailed, false), true, true, ""},
		{"silent up to the plan's deadline", rec(0, m1, l1, 0, rxAtTimedOut, true), true, true, ""},
		{"silent for its budget, answered later: lost the race", rec(0, m1, l1, 0, rxAtCancelled, true), true, false, ""},
		{"cancelled at the commit, budget over", rec(0, m1, l1, 0, rxAtReading, true), true, false, ""},
		{"answered within its budget", rec(0, m1, l1, 0, rxAtCancelled, false), false, false, ""},
		{"an alert", rec(0, m1, l1, 0, rxAtInvalid, false), false, false, ""},
		{"the winner started first", rec(3, m1, l1, 260, rxAtTimedOut, true), false, false, ""},
		{"the same node", rec(0, m1, l3, 0, rxAtTimedOut, true), false, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recs := []rxRec{tc.loser, w}
			assert.Equal(t, tc.cue, len(rxCued(recs, w, tw)) == 1, "cue")
			assert.Equal(t, tc.proof, len(rxProven(recs, w, tw)) == 1, "proof")
		})
	}
	t.Run("a winner slower than the loser's budget proves nothing", func(t *testing.T) {
		loser := rec(0, m1, l1, 0, rxAtTimedOut, true)
		recs := []rxRec{loser, w}
		assert.Empty(t, rxCued(recs, w, ms(401)))
		assert.Empty(t, rxProven(recs, w, ms(401)))
	})
	t.Run("a member is proven only with all its attempts", func(t *testing.T) {
		a0 := rec(0, m1, l1, 0, rxAtTimedOut, true)
		a1 := rec(1, m1, l2, 150, rxAtCancelled, true) // answered after the winner
		recs := []rxRec{a0, a1, w}
		assert.Equal(t, []C.Proxy{m1}, rxMembersProven(recs, w, rxCued(recs, w, tw)), "a member cue")
		assert.Empty(t, rxMembersProven(recs, w, rxProven(recs, w, tw)), "no member proof")
	})
}

// A loser that answers after the winner (before the plan's deadline) merely lost the
// race: its node is not blamed. One that stays silent is, once the deadline is over. In
// both cases the client is not held up by the witness, even when the loser is the first
// route, which the client's own goroutine serves.
func TestRXRelayLoserIsNotBlamed(t *testing.T) {
	run := func(t *testing.T, first func(net.Conn), cool bool) (*URLTest, C.Proxy, time.Duration) {
		slow, ok := rxServe(t, first), rxServe(t, rxTLSServer(0))
		l1, l2 := rxLeaf("l1", rxTo(slow), 100), rxLeaf("l2", rxTo(ok), 100)
		inner, m1 := rxInner(t, "m1", l1, l2)
		_, s := rxFbGroup(t, rxRelayOpt, m1, rxLeaf("m2", rxTo(ok), 100))
		s.timing.deadline = 1200 * time.Millisecond
		if cool {
			s.mu.Lock()
			s.coolUntil = time.Now().Add(time.Hour)
			s.mu.Unlock()
		}
		c, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		start := time.Now()
		got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
		took := time.Since(start)
		require.NoError(t, err)
		assert.Equal(t, rxServerHello, got)
		assert.Equal(t, C.Chain{"l2", "m1", "fb"}, c.Chains())
		return inner, l1, took
	}
	t.Run("answers after the winner", func(t *testing.T) {
		inner, l1, took := run(t, rxTLSServer(400*time.Millisecond), false)
		assert.Less(t, took, 400*time.Millisecond, "the client has the winner's reply at once")
		time.Sleep(1300 * time.Millisecond) // past the plan's deadline: the witness is done
		rxNoBlame(t, inner, l1, "lost the race")
	})
	t.Run("silent up to the deadline", func(t *testing.T) {
		start := time.Now()
		inner, l1, took := run(t, rxBlackhole, false)
		assert.Less(t, took, 400*time.Millisecond, "the client has the winner's reply at once")
		assert.False(t, rxBlamed(inner, l1, rxMetaTarget), "not before the plan's deadline")
		require.Eventually(t, func() bool { return rxBlamed(inner, l1, rxMetaTarget) }, 3*time.Second, 5*time.Millisecond)
		assert.GreaterOrEqual(t, time.Since(start), 1100*time.Millisecond, "blamed once the deadline is over")
		assert.Equal(t, 0, rxRealFails(inner, l1), "one target: no group-wide failure")
	})
	t.Run("silent up to the deadline, the group in its widespread cooldown", func(t *testing.T) {
		logs := rxCaptureLogs(t)
		inner, l1, _ := run(t, rxBlackhole, true)
		logs.wait(t, "fb: 1 attempt(s) failed for example.com, not blamed: widespread problem")
		rxNoBlame(t, inner, l1, "nobody blamed in the cooldown")
	})
}

// §5.2 (lab: global slowdown): one slow regular test of a member is a spike, not a cue;
// two in a row are. A failed test is a cue at once.
func TestRXObserveSlowTestTwice(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.pr.set("m1", 0, "m2", 80)
	observe := func() {
		e.clk.Add(2 * time.Second)
		e.s.observe(e.f.GetProxies(false))
	}
	observe() // the samples so far are known
	m1.add(2500)
	observe()
	select {
	case <-e.done:
		t.Fatal("one slow test started a verification")
	case <-time.After(50 * time.Millisecond):
	}
	m1.add(2600)
	observe()
	e.waitVerify()
	assert.Equal(t, rxDegraded, e.member(m1).state, "two slow tests: verified")

	m2.add(0)
	observe()
	e.waitVerify() // m2, the last member, is verified on one failed test
}

// --- the widespread cooldown, rule by rule ---------------------------------------------

// rxCoolEnv is a fallback of three plain members with scripted probes.
type rxCoolEnv struct {
	*rxDegEnv
	m1, m2, m3 *rxNode2
	checks     chan struct{}
	logs       *rxLogs
}

func newRXCoolEnv(t *testing.T) *rxCoolEnv {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := &rxCoolEnv{rxDegEnv: newRXDeg(t, rxDegOpt, m1, m2, m3), m1: m1, m2: m2, m3: m3, checks: make(chan struct{}, 64)}
	e.logs = rxCaptureLogs(t)
	e.s.checkDone = func() { e.checks <- struct{}{} }
	return e
}

func (e *rxCoolEnv) waitCheck() {
	e.t.Helper()
	select {
	case <-e.checks:
	case <-time.After(3 * time.Second):
		e.t.Fatal("no check")
	}
}

// quiet asserts that a cue of m starts neither a verification nor a check.
func (e *rxCoolEnv) quiet(m C.Proxy) {
	e.t.Helper()
	e.s.cue(m, "test cue", nil)
	select {
	case <-e.done:
		e.t.Fatal("unexpected verification")
	case <-e.checks:
		e.t.Fatal("unexpected check")
	case <-time.After(50 * time.Millisecond):
	}
}

func (e *rxCoolEnv) coolUntil() time.Time {
	e.s.mu.Lock()
	defer e.s.mu.Unlock()
	return e.s.coolUntil
}

func TestRXWidespreadCooldown(t *testing.T) {
	t.Run("a widespread verdict starts it and takes back the member's recent avoidance", func(t *testing.T) {
		e := newRXCoolEnv(t)
		now := e.clk.Now()
		e.s.mu.Lock()
		e.s.markAvoidLocked("old.example", "m1", now.Add(-2*time.Minute))
		e.s.markAvoidLocked("new.example", "m1", now.Add(-10*time.Second))
		e.s.markAvoidLocked("new.example", "m2", now.Add(-10*time.Second))
		e.s.mu.Unlock()
		e.cue(e.m1, nil) // every probe fails
		assert.Equal(t, now.Add(rxWidespreadCooldown), e.coolUntil())
		e.logs.wait(t, "fb: m1 test cue, verified 1/1 failed but no later member passed: widespread problem, no penalty")
		e.logs.wait(t, "fb: widespread cooldown for 120s: no verification and no blame unless a later member passes a check (1 avoidance(s) of m1 taken back, 0 pending verification(s) or confirm(s) dropped)")
		assert.True(t, rxAvoided(e.s, e.m1, "old.example"), "older than the evidence window: kept")
		assert.False(t, rxAvoided(e.s, e.m1, "new.example"))
		assert.True(t, rxAvoided(e.s, e.m2, "new.example"), "another member's: kept")
		assert.Equal(t, "m1", e.firstMember(), "no verification runs: the normal pick")
	})
	t.Run("the last member has nothing to compare with: no cooldown", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m3, nil)
		assert.True(t, e.coolUntil().IsZero())
		e.logs.wait(t, "fb: m3 test cue, verified 1/1 failed but no later member to compare with: no penalty")
		assert.False(t, e.logs.has("widespread"))
	})
	t.Run("cues only check, at most every 10 s; a failed check extends it", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		until := e.coolUntil()
		e.pr.reset()
		e.clk.Add(5 * time.Second)
		e.quiet(e.m1) // too soon after the verification, which checked the later members
		e.quiet(e.m2)
		assert.Empty(t, e.pr.callList(), "no probe")
		e.clk.Add(5 * time.Second)
		e.s.cue(e.m1, "test cue", nil)
		e.waitCheck()
		assert.Equal(t, []string{"m2", "m3"}, e.pr.callList(), "the later members, one at a time; m1 is not measured")
		assert.Equal(t, e.clk.Now().Add(rxWidespreadCooldown), e.coolUntil(), "extended")
		assert.True(t, e.coolUntil().After(until))
		assert.Equal(t, rxUnknown, e.member(e.m1).state)
		assert.False(t, e.member(e.m1).verifying, "never suspect: new connections stay on m1")
		e.clk.Add(5 * time.Second)
		e.quiet(e.m1)
		select {
		case <-e.done:
			t.Fatal("verification")
		default:
		}
	})
	t.Run("a later member within 2 x good-delay but not good-delay: still widespread", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		e.pr.set("m2", 1500, "m3", 1900)
		e.clk.Add(rxCooldownCheckEvery)
		e.s.cue(e.m1, "test cue", nil)
		e.waitCheck()
		assert.True(t, e.s.cooling())
		assert.False(t, e.logs.has("not widespread"))
		e.logs.wait(t, "fb: m1 test cue, no later member passed a check (2 tried): still widespread, cooldown extended")
	})
	t.Run("a later member passing ends it: verified and degraded at once", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		e.clk.Add(30 * time.Second) // within the minute after the verification (no re-verification then)
		e.pr.set("m3", 150)
		e.s.cue(e.m1, "failed for 2 targets", nil)
		e.waitCheck()
		e.waitVerify()
		assert.False(t, e.s.cooling())
		e.logs.wait(t, "fb: m3 passed a check (150 ms on m3) while m1 failed for 2 targets: not widespread, cooldown over, verifying m1")
		assert.Equal(t, rxDegraded, e.member(e.m1).state)
		e.logs.wait(t, "fb: m1 degraded (failed for 2 targets, verified: 1/1 failed [failed], control m3 150 ms)")
		assert.Equal(t, "m2", e.firstMember(), "m2 is not degraded: its regular test passed")
	})
	t.Run("it runs out: cues verify again", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		e.clk.Add(rxWidespreadCooldown)
		e.s.observe(e.f.GetProxies(false))
		e.logs.wait(t, "fb: widespread cooldown over: no check found the problem widespread for 120s")
		e.cue(e.m2, nil)
		e.logs.wait(t, "fb: m2 test cue, verified 1/1 failed but no later member passed")
	})
	t.Run("nobody is blamed meanwhile", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		e.s.memberProof(e.m1, "x.example", "", e.m2)
		assert.False(t, rxAvoided(e.s, e.m1, "x.example"))
		e.clk.Add(rxWidespreadCooldown)
		e.s.memberProof(e.m1, "x.example", "", e.m2)
		assert.True(t, rxAvoided(e.s, e.m1, "x.example"))
	})
	t.Run("verifications queued before the verdict are dropped", func(t *testing.T) {
		m1, m2, m3, m4 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100), rxLeaf("m4", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2, m3, m4)
		logs := rxCaptureLogs(t)
		g1, g2 := e.pr.gate("m1"), e.pr.gate("m2")
		e.s.cue(m1, "test cue", nil)
		e.s.cue(m2, "test cue", nil) // the second worker
		e.s.cue(m3, "test cue", nil) // queued
		assert.True(t, e.member(m3).verifying)
		require.Eventually(t, func() bool { // both workers at their probes
			calls := e.pr.callList()
			return assert.ObjectsAreEqual(2, len(calls)) && rxContains(calls, "m1") && rxContains(calls, "m2")
		}, 2*time.Second, time.Millisecond)
		close(g1) // m1 fails, and so does its control m4: widespread
		e.waitVerify()
		e.waitVerify() // m3's job, dropped by m1's worker
		logs.wait(t, "fb: m1 test cue, verified 1/1 failed but no later member passed: widespread problem, no penalty")
		assert.False(t, e.member(m3).verifying, "no longer suspect")
		assert.False(t, e.member(m2).verifying, "no longer suspect: its running verification is void (§14)")
		logs.wait(t, "fb: m3 test cue: verification dropped, widespread cooldown")
		logs.wait(t, "2 pending verification(s) or confirm(s) dropped)")
		close(g2)
		e.waitVerify()
		logs.wait(t, "fb: m2 test cue: verification void, a widespread cooldown started meanwhile")
		assert.False(t, logs.has("fb: m2 test cue, verified"))
		assert.Equal(t, 1, rxLogCount(logs, "fb: widespread cooldown for"), "started once")
		assert.False(t, logs.has("fb: m3 test cue, verified"))
	})
	t.Run("the later members suspect too: widespread", func(t *testing.T) {
		// a regular test round failed for every member: all are cued at once, and none
		// can be another's control
		e := newRXCoolEnv(t)
		for _, m := range []*rxNode2{e.m1, e.m2, e.m3} {
			m.add(0)
		}
		g := e.pr.gate("m1") // m1's verification waits until all are cued
		e.s.observe(e.f.GetProxies(false))
		e.waitVerify() // m2: its later member m3 queued, suspect
		e.waitVerify() // m3: dropped
		close(g)
		e.waitVerify()
		e.logs.wait(t, "fb: m2 its test failed, verified 1/1 failed and the later members are suspect too (1 being verified or failed their test): widespread problem, no penalty")
		// m1's verification ran when m2's verdict started the cooldown: void (§14)
		e.logs.wait(t, "fb: m1 its test failed: verification void, a widespread cooldown started meanwhile")
		e.logs.wait(t, "fb: m3 its test failed: verification dropped, widespread cooldown")
		e.logs.wait(t, "fb: widespread cooldown for 120s")
		assert.True(t, e.s.cooling())
		for _, m := range []C.Proxy{e.m1, e.m2, e.m3} {
			assert.NotEqual(t, rxDegraded, e.member(m).state)
			assert.False(t, e.member(m).verifying)
		}
		// m2 and m3 suspect only by their failed tests: a check probes them cold (§14),
		// both still fail, the cooldown goes on; the next check comes checkEvery later
		e.pr.reset()
		e.clk.Add(rxCooldownCheckEvery)
		e.s.cue(e.m1, "test cue", nil)
		e.waitCheck()
		assert.ElementsMatch(t, []string{"m2", "m3"}, e.pr.callList())
		assert.True(t, e.s.cooling())
		// m3 passes again: the next check finds it, and m1 is degraded
		e.pr.set("m3", 150)
		e.clk.Add(rxCooldownCheckEvery)
		e.s.cue(e.m1, "failed for 2 targets", nil)
		e.waitCheck()
		e.waitVerify()
		assert.Equal(t, rxDegraded, e.member(e.m1).state)
	})
	t.Run("a pin: no check", func(t *testing.T) {
		e := newRXCoolEnv(t)
		e.cue(e.m1, nil)
		e.f.setSelected("m2")
		e.clk.Add(rxCooldownCheckEvery)
		e.quiet(e.m1)
	})
}

// --- the lab, on a virtual clock ------------------------------------------------------

// rxJitter answers each ClientHello after a delay drawn from [lo, hi).
type rxJitter struct {
	mu     sync.Mutex
	rng    *rand.Rand
	lo, hi time.Duration
}

func (j *rxJitter) serve(c net.Conn) {
	j.mu.Lock()
	d := j.lo + time.Duration(j.rng.Int63n(int64(j.hi-j.lo)))
	j.mu.Unlock()
	rxTLSServer(d)(c)
}

// rxLabTest is what a test of a member's node measures at a time into the scenario: a
// cold probe of the group, and the member's regular test.
type rxLabTest func(member string, at time.Duration, rng *rand.Rand) (uint16, error)

// rxSlowLab is the netlab's fallback (甲骨文, 低倍率, 优化, each an rx url-test of two
// nodes) under a virtual clock: route says where a member's dials go at a time into the
// scenario, test what its probes and regular tests measure. The relay runs on real time
// with the test schedule (T0 150 ms, steps of 100 ms; plan deadline 800 ms).
type rxSlowLab struct {
	t        *testing.T
	e        *rxDegEnv
	start    time.Time
	members  []*rxGroupMember
	inners   []*URLTest
	memberOf map[string]string // node -> member
	test     rxLabTest
	rng      *rand.Rand // test's, under rngMu
	rngMu    sync.Mutex
	logs     *rxLogs // every [SmartLite] line, debug ones too

	mu         sync.Mutex
	lastIDs    map[string]uint64
	verifyAt   []rxLabEvent // verifications queued (a member suspect: a move)
	checkAt    []time.Duration
	degradedAt map[string]time.Duration
}

type rxLabEvent struct {
	member string
	at     time.Duration
}

var rxLabMembers = []string{"甲骨文", "低倍率", "优化"}

func newRXSlowLab(t *testing.T, route func(member string, at time.Duration) string, test rxLabTest) *rxSlowLab {
	l := &rxSlowLab{t: t, memberOf: map[string]string{}, degradedAt: map[string]time.Duration{},
		test: test, rng: rand.New(rand.NewSource(1))}
	l.logs = rxCaptureAll(t)
	var proxies []C.Proxy
	for _, name := range rxLabMembers {
		name := name
		var nodes []C.Proxy
		for i, d := range []uint16{100, 110} {
			leaf := fmt.Sprintf("%s-%d", name, i+1)
			l.memberOf[leaf] = name
			nodes = append(nodes, rxLeaf(leaf, func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
				return rxTo(route(name, l.at()))(ctx, m)
			}, d))
		}
		u, m := rxInner(t, name, nodes...)
		l.inners = append(l.inners, u)
		l.members = append(l.members, m)
		proxies = append(proxies, m)
	}
	l.e = newRXDeg(t, rxDegOpt, proxies...)
	s := l.e.s
	s.timing.deadline = 800 * time.Millisecond
	s.verifyDone = nil
	s.checkDone = func() {
		l.mu.Lock()
		l.checkAt = append(l.checkAt, l.at())
		l.mu.Unlock()
	}
	s.probe = func(_ context.Context, p C.Proxy, _ time.Duration) (uint16, error) {
		return l.measure(l.memberOf[p.Name()])
	}
	l.start = l.e.clk.Now()
	return l
}

func (l *rxSlowLab) at() time.Duration { return l.e.clk.Now().Sub(l.start) }

func (l *rxSlowLab) measure(member string) (uint16, error) {
	l.rngMu.Lock()
	defer l.rngMu.Unlock()
	return l.test(member, l.at(), l.rng)
}

// round is a regular test of the fallback (every member at once, as its health check
// does), then the rx look at the new samples; fail makes every test fail.
func (l *rxSlowLab) round(fail bool) {
	for _, m := range l.members {
		d, err := l.measure(m.Name())
		if fail || err != nil {
			d = 0
		}
		m.add(d)
	}
	l.e.s.observe(l.e.f.GetProxies(false))
	l.settle()
}

// recheck is a url-test's recheck failing (its every-minute cue of the fallback).
func (l *rxSlowLab) recheck() {
	for _, u := range l.inners {
		u.rx.cmu.Lock()
		u.rx.lastCue = map[string]time.Time{} // a new minute: not deduplicated (real time)
		u.rx.cmu.Unlock()
		u.rxCue("recheck failed twice")
	}
	l.settle()
}

func (l *rxSlowLab) verifyIDs() map[string]uint64 {
	s := l.e.s
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := map[string]uint64{}
	for _, m := range l.members {
		if ms := s.peekLocked(m); ms != nil {
			ids[m.Name()] = ms.verifyID
		}
	}
	return ids
}

// settle waits for the verifications and checks to end, and records what they did.
func (l *rxSlowLab) settle() {
	require.Eventually(l.t, func() bool {
		s := l.e.s
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.checking || len(s.vqueue) > 0 || s.vrunning > 0 {
			return false
		}
		for _, m := range s.members {
			if m.verifying {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond)
	for _, m := range l.members {
		if _, seen := l.degradedAt[m.Name()]; !seen && l.e.member(m).state == rxDegraded {
			l.degradedAt[m.Name()] = l.at()
		}
	}
	l.noteVerifications()
}

// step runs n connections at once to rotating sites, lets verifications and checks
// settle, and advances the clock by d. It returns the failures.
func (l *rxSlowLab) step(i, n int, d time.Duration) int {
	t := l.t
	var wg sync.WaitGroup
	var mu sync.Mutex
	failed := 0
	for k := 0; k < n; k++ {
		host := fmt.Sprintf("site%02d.example", (i*n+k)%40)
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := &C.Metadata{NetWork: C.TCP}
			_ = m.SetRemoteAddress(host + ":443")
			c, err := l.e.f.DialContext(context.Background(), m)
			if err == nil {
				_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
				_ = c.Close()
			}
			if err != nil {
				mu.Lock()
				failed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	time.Sleep(l.e.s.timing.deadline) // the witnesses' evidence comes at the plan's deadline
	l.settle()
	l.e.clk.Add(d)
	return failed
}

// noteVerifications records the verifications queued since it last looked.
func (l *rxSlowLab) noteVerifications() {
	ids := l.verifyIDs()
	l.mu.Lock()
	defer l.mu.Unlock()
	for name, id := range ids {
		for n := l.lastIDs[name]; n < id; n++ {
			l.verifyAt = append(l.verifyAt, rxLabEvent{member: name, at: l.at()})
		}
	}
	l.lastIDs = ids
}

// innerSwitches lists the changes of choice the url-tests logged.
func (l *rxSlowLab) innerSwitches() []string {
	re := regexp.MustCompile(`\[SmartLite\] (甲骨文|低倍率|优化): \S+ -> \S+ \(`)
	l.logs.mu.Lock()
	defer l.logs.mu.Unlock()
	var out []string
	for _, line := range l.logs.lines {
		if re.MatchString(line) {
			out = append(out, line)
		}
	}
	return out
}

func (l *rxSlowLab) count(want string) int {
	l.logs.mu.Lock()
	defer l.logs.mu.Unlock()
	return strings.Count(strings.Join(l.logs.lines, "\n"), want)
}

// rxCaptureAll collects every [SmartLite] line.
func rxCaptureAll(t *testing.T) *rxLogs {
	l := &rxLogs{}
	sub := log.Subscribe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range sub {
			if strings.Contains(ev.Payload, "[SmartLite]") {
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

var errRXSlowProbe = errors.New("probe timed out")

// rxSlow is a test in the slowdown: over 2 x good-delay, jittered; failed (timed out)
// one time in failEvery when failEvery > 0.
func rxSlow(rng *rand.Rand, failEvery int) (uint16, error) {
	if failEvery > 0 && rng.Intn(failEvery) == 0 {
		return 0, errRXSlowProbe
	}
	return uint16(2100 + rng.Intn(1900)), nil
}

// The lab's global-slowdown scenario (results/*-global-slowdown-rx8): every path slow
// and jittered for 5 minutes (replies after 30-320 ms against node budgets of 150 ms,
// every probe and test over 2 x good-delay or failed), a first regular test round
// failing for every member, the url-tests' rechecks failing every minute. Nothing is
// broken: nothing may be degraded; verifications (which make a member suspect, moving
// new connections off it) happen in the first round only, never during the cooldown;
// and relay losers that merely answered late are not blamed - the url-tests keep their
// choice.
func TestRXWidespreadGlobalSlowdown(t *testing.T) {
	j := &rxJitter{rng: rand.New(rand.NewSource(7)), lo: 30 * time.Millisecond, hi: 320 * time.Millisecond}
	srv := rxServe(t, j.serve)
	l := newRXSlowLab(t, func(string, time.Duration) string { return srv },
		func(_ string, _ time.Duration, rng *rand.Rand) (uint16, error) { return rxSlow(rng, 3) })
	const steps, per, every = 60, 3, 5 * time.Second
	failed := 0
	l.round(true)
	require.True(t, l.e.s.cooling(), "the slowdown is found widespread in the first round")
	for i := 0; i < steps; i++ {
		switch i % 12 {
		case 6: // the regular tests, between the rechecks
			l.round(false)
		case 0:
			l.recheck()
		}
		failed += l.step(i, per, every)
		assert.True(t, l.e.s.cooling(), "at %v: still widespread", l.at())
	}

	l.mu.Lock()
	verifyAt, checks := l.verifyAt, l.checkAt
	l.mu.Unlock()
	t.Logf("connections %d, failed %d; verifications queued %v; checks at %v; relay rescues %d",
		steps*per, failed, verifyAt, checks, l.count("retried via"))

	assert.Equal(t, 0, failed, "every connection answered")
	assert.Empty(t, l.degradedAt, "nothing degraded")
	assert.Equal(t, 1, l.count("fb: widespread cooldown for"), "one cooldown, extended")
	assert.Zero(t, l.count("not widespread, cooldown over"))
	assert.Zero(t, l.count("widespread cooldown over"))
	for _, v := range verifyAt {
		assert.Equal(t, time.Duration(0), v.at, "verification of %s queued during the cooldown", v.member)
	}
	assert.LessOrEqual(t, len(verifyAt), len(l.members), "at most one per member: the first round")
	assert.NotEmpty(t, checks, "cues during the cooldown check the later members")
	for i := 1; i < len(checks); i++ {
		assert.GreaterOrEqual(t, checks[i]-checks[i-1], rxCooldownCheckEvery, "checks %v", checks)
	}
	assert.Empty(t, l.innerSwitches(), "no url-test changed its choice")
	for _, u := range l.inners {
		assert.Equal(t, 0, rxTargetEntries(u), "%s: no node blamed for a target", u.Name())
		for _, p := range u.GetProxies(false) {
			assert.Equal(t, 0, rxRealFails(u, p), "%s: not blamed for the group", p.Name())
		}
	}
	assert.Equal(t, 0, rxAvoidEntries(l.e.s), "no member avoided for a target")
	assert.Zero(t, l.count("avoiding it for"))
}

// A real outage that starts during a global slowdown is still caught: 60 s into the
// slowdown (between two regular test rounds) 甲骨文 goes dark while the later members
// are back to normal speed. The cooldown must not hold the degrade back: within ~15 s
// of the later member passing, from the relay's evidence alone. The double outage
// (低倍率 dark too) degrades both.
func TestRXWidespreadThenOutage(t *testing.T) {
	for _, double := range []bool{false, true} {
		t.Run(map[bool]string{false: "甲骨文 dark", true: "甲骨文 and 低倍率 dark"}[double], func(t *testing.T) {
			j := &rxJitter{rng: rand.New(rand.NewSource(11)), lo: 30 * time.Millisecond, hi: 320 * time.Millisecond}
			slow, ok, hole := rxServe(t, j.serve), rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
			const outage = 60 * time.Second
			dark := func(member string) bool {
				return member == "甲骨文" || (double && member == "低倍率")
			}
			l := newRXSlowLab(t, func(member string, at time.Duration) string {
				switch {
				case at < outage:
					return slow
				case dark(member):
					return hole
				default:
					return ok
				}
			}, func(member string, at time.Duration, rng *rand.Rand) (uint16, error) {
				switch {
				case at < outage:
					return rxSlow(rng, 0)
				case dark(member):
					return 0, errRXSlowProbe
				default:
					return 150, nil
				}
			})
			l.round(true) // the slowdown begins: widespread
			require.True(t, l.e.s.cooling())
			failed := 0
			for i := 0; i < 24; i++ {
				if i%12 == 6 { // regular tests at 30 s and 90 s
					l.round(false)
				}
				if l.at() == outage {
					require.True(t, l.e.s.cooling(), "the outage starts during the cooldown")
				}
				failed += l.step(i, 3, 5*time.Second)
			}
			l.mu.Lock()
			t.Logf("degraded at %v; checks at %v; verifications queued %v", l.degradedAt, l.checkAt, l.verifyAt)
			l.mu.Unlock()
			assert.Equal(t, 0, failed, "every connection rescued")
			require.Contains(t, l.degradedAt, "甲骨文")
			assert.LessOrEqual(t, l.degradedAt["甲骨文"], outage+15*time.Second, "甲骨文 degraded within ~15 s")
			assert.Equal(t, 1, l.count("not widespread, cooldown over, verifying 甲骨文"))
			if double {
				require.Contains(t, l.degradedAt, "低倍率")
				assert.LessOrEqual(t, l.degradedAt["低倍率"], outage+30*time.Second)
				assert.Equal(t, "优化", l.e.firstMember())
			} else {
				assert.NotContains(t, l.degradedAt, "低倍率")
				assert.Equal(t, "低倍率", l.e.firstMember())
			}
		})
	}
}

func rxContains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// rxLogCount counts the occurrences of want in the lines so far.
func rxLogCount(l *rxLogs, want string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(strings.Join(l.lines, "\n"), want)
}
