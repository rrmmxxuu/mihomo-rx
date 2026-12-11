package outboundgroup

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k (layer 2 acting, §20): an aggregate of the stall detector about member M of a live
// rx fallback F is evidence as relay proofs are; the confirm does not let a passing probe
// overrule stalls still going on; stalls on two members at once are nobody's fault; a
// failed target handshake in a regression round renews that target's avoidance.

// rxStallInstall makes e's group the tunnel's "fb", with extra proxies by name, for the
// sink (an empty map first: no "fb" of an earlier test hands its state over).
func rxStallInstall(t *testing.T, e *rxDegEnv, extra ...C.Proxy) {
	t.Helper()
	saved, savedProviders := tunnel.Proxies(), tunnel.Providers()
	t.Cleanup(func() { tunnel.UpdateProxies(saved, savedProviders) })
	tunnel.UpdateProxies(map[string]C.Proxy{}, map[string]P.ProxyProvider{})
	m := map[string]C.Proxy{"fb": adapter.NewProxy(e.f)}
	for _, p := range extra {
		m[p.Name()] = p
	}
	tunnel.UpdateProxies(m, map[string]P.ProxyProvider{})
}

func rxStallAgg(member, group string, targets ...string) rxstall.Event {
	return rxstall.Event{Kind: rxstall.Aggregate, Agg: &rxstall.AggInfo{Member: member, Group: group, Conns: len(targets), Targets: targets}}
}

// rxStallAggVia is rxStallAgg with its requests, one per target, through node leaf (a
// url-test member is judged by its current node's: rx_stall_leaf_test.go).
func rxStallAggVia(member, group, leaf string, targets ...string) rxstall.Event {
	e := rxStallAgg(member, group, targets...)
	for i, tg := range targets {
		e.Agg.Events = append(e.Agg.Events, rxstall.AggConn{ID: fmt.Sprint(i), Target: tg, Leaf: leaf})
	}
	return e
}

// A flat member: the sink (registered at init) avoids it for every target and cues it
// (two domains: a verification), one Info line for the aggregate.
func TestRXStallActsOnFlatMember(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	rxStallInstall(t, e)
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	rxstall.Deliver(rxStallAgg("m1", "fb", "a.example", "b.example"))
	e.waitVerify()
	assert.True(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m1, "b.example"))
	assert.Equal(t, rxDegraded, e.member(m1).state, "the verification found it bad, m2 passing")
	assert.False(t, rxAvoided(e.s, m2, "a.example"))
	logs.wait(t, "fb: m1 stalled on 2 connections to 2 targets (a.example, b.example), avoiding them")
	assert.False(t, logs.has("avoiding it for that target"), "one line per aggregate")
}

// The aggregate's group must be a live rx fallback and its member one of the group's: a
// node within a url-test member, a plain fallback, an unknown member or group, an event
// that is no aggregate change nothing. The url-test member itself is acted on.
func TestRXStallResolvesMemberOfLiveRXFallback(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	plain, err := NewFallback(GroupCommonOption{Name: "plain", URL: rxTestURL, TestTimeout: 2000}, FallbackOption{},
		rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{m2}, version: 1}})
	require.NoError(t, err)
	require.Nil(t, plain.rx.st)
	rxStallInstall(t, e, adapter.NewProxy(inner), adapter.NewProxy(plain))
	e.pr.set("l1", 120, "l2", 120, "m2", 80)
	for _, ev := range []rxstall.Event{
		{Kind: rxstall.Unanswered, Chains: []string{"l1", "m1", "fb"}, TargetKey: "a.example"},
		rxStallAgg("l1", "m1", "a.example", "b.example"),    // a node of the url-test member
		rxStallAgg("m2", "plain", "a.example", "b.example"), // a fallback without rx
		rxStallAgg("m3", "fb", "a.example", "b.example"),    // no such member
		rxStallAgg("m1", "gone", "a.example", "b.example"),  // no such group
	} {
		rxstall.Deliver(ev)
	}
	assert.Zero(t, rxAvoidEntries(e.s))
	assert.False(t, e.member(m1).verifying)
	require.Equal(t, "l1", inner.rxFirstLeaf().Name())
	rxstall.Deliver(rxStallAggVia("m1", "fb", "l1", "a.example", "b.example"))
	e.waitVerify()
	assert.True(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m1, "b.example"))
	assert.Equal(t, 2, rxAvoidEntries(e.s))
}

// Guard: aggregates of two members of one group within the detector's window are a local
// or ISP problem: a widespread cooldown, the first member's avoidances taken back, the
// second neither avoided nor verified.
func TestRXStallTwoMembersWidespread(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 120, "m2", 120, "m3", 80) // passing: m1's verification does not confirm
	e.s.stalled(m1, rxStallAgg("m1", "fb", "a.example", "b.example").Agg)
	e.waitVerify()
	require.True(t, rxAvoided(e.s, m1, "a.example"))
	e.clk.Add(20 * time.Second)
	e.s.stalled(m2, rxStallAgg("m2", "fb", "c.example", "d.example").Agg)
	select {
	case <-e.done:
		t.Fatal("m2 verified")
	case <-time.After(50 * time.Millisecond):
	}
	assert.True(t, e.s.cooling())
	assert.False(t, rxAvoided(e.s, m1, "a.example"), "taken back")
	assert.False(t, rxAvoided(e.s, m1, "b.example"))
	assert.Zero(t, rxAvoidEntries(e.s), "m2 not avoided")
	assert.False(t, e.member(m2).verifying)
	logs.wait(t, "fb: m2 stalled on 2 targets 20s after m1 did: widespread problem, no penalty (cooldown 120s, 2 avoidance(s) taken back)")
}

// Negative: the second member's aggregate after the window is its own evidence.
func TestRXStallTwoMembersApart(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	e.pr.set("m1", 120, "m2", 120, "m3", 80)
	e.s.stalled(m1, rxStallAgg("m1", "fb", "a.example", "b.example").Agg)
	e.waitVerify()
	e.clk.Add(31 * time.Second)
	e.s.stalled(m2, rxStallAgg("m2", "fb", "c.example", "d.example").Agg)
	e.waitVerify()
	assert.False(t, e.s.cooling())
	assert.True(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m2, "c.example"))
}

// rxStallLab drives a real stall detector on e's clock as the sampler does: connections
// through [member, fb], one sweep a second, the sampler's publish after each sweep, and
// the aggregates of the members in deliver handed to the group as the sink does (only
// those: a control's own aggregate would start the guard, which is tested apart).
type rxStallLab struct {
	e       *rxDegEnv
	d       *rxstall.Detector
	conns   map[string]*rxstall.Sample
	members map[string]C.Proxy
	deliver map[string]bool
	flowing []string // hosts receiving data at every sweep
	mu      sync.Mutex
	closed  []string // by the closer (rx_stall_close_test.go); gone from the next sweep on
}

func newRXStallLab(t *testing.T, e *rxDegEnv, deliver ...string) *rxStallLab {
	t.Cleanup(func() { rxstall.Publish(nil) })
	l := &rxStallLab{e: e, d: rxstall.New(rxstall.DefaultParams()), conns: map[string]*rxstall.Sample{},
		members: map[string]C.Proxy{}, deliver: map[string]bool{}}
	for _, p := range e.f.GetProxies(false) {
		l.members[p.Name()] = p
	}
	for _, m := range deliver {
		l.deliver[m] = true
	}
	return l
}

// open adds connections of member, one per host, past their handshake (seen at the next
// sweep).
func (l *rxStallLab) open(member string, hosts ...string) {
	for _, h := range hosts {
		l.conns[h] = &rxstall.Sample{ID: h, Up: 100, Down: 5000, Chains: []string{member, "fb"}, Host: h, Port: "443", Network: "tcp"}
	}
}

func (l *rxStallLab) request(hosts ...string) {
	for _, h := range hosts {
		l.conns[h].Up += 300
	}
}

func (l *rxStallLab) answer(hosts ...string) {
	for _, h := range hosts {
		l.conns[h].Down += 3000
	}
}

// step is one sweep, 1 s later; it reports whether it delivered an aggregate.
func (l *rxStallLab) step() bool {
	l.e.clk.Add(time.Second)
	now := l.e.clk.Now()
	for _, h := range l.flowing {
		l.conns[h].Down += 1000
	}
	l.mu.Lock()
	gone := map[string]bool{}
	for _, id := range l.closed {
		gone[id] = true
	}
	l.mu.Unlock()
	ids := make([]string, 0, len(l.conns))
	for id := range l.conns {
		if !gone[id] {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	samples := make([]rxstall.Sample, 0, len(ids))
	for _, id := range ids {
		samples = append(samples, *l.conns[id])
	}
	evs := l.d.Step(now, samples)
	rxstall.Publish(l.d.Pending(now)) // what the sampler publishes
	delivered := false
	for _, ev := range evs {
		if ev.Kind == rxstall.Aggregate && ev.Agg.Group == "fb" && l.deliver[ev.Agg.Member] {
			l.e.s.stalled(l.members[ev.Agg.Member], ev.Agg)
			delivered = true
		}
	}
	return delivered
}

func (l *rxStallLab) steps(n int) {
	for i := 0; i < n; i++ {
		l.step()
	}
}

// rxStallLabConfirm: m1's connections to t011.lab and t012.lab go unanswered (an
// aggregate: both avoided, a verification with m1 failing and m2 passing, the confirm
// pending 10 s on); during scripts the sweeps until the confirm, where m1's probe and
// the control pass. The lab goes on: a stall re-check (rxStallRecheck) is swept up to.
func rxStallLabConfirm(t *testing.T, during func(l *rxStallLab)) (*rxDegEnv, C.Proxy, *rxLogs, *rxStallLab) {
	t.Helper()
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	l := newRXStallLab(t, e, "m1")
	e.pr.set("m1", 0, "m2", 80)
	l.open("m1", "t011.lab", "t012.lab", "t021.lab", "t022.lab")
	l.open("m2", "t031.lab", "t032.lab")
	l.step()
	l.request("t011.lab", "t012.lab")
	delivered := false
	for i := 0; i < 10 && !delivered; i++ {
		delivered = l.step()
	}
	require.True(t, delivered)
	e.waitVerify()
	require.NotNil(t, e.member(m1).confirm)
	logs := rxCaptureFresh(t)
	during(l)
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	return e, m1, logs, l
}

// §2.2 (pmtu-vision): the probe passes again, but m1's connections are still unanswered
// at the confirm - the aggregate's own, avoided targets count. The stall term alone: not
// decided yet; still unanswered at the re-check 8 s later: degraded then.
func TestRXStallConfirmStillUnanswered(t *testing.T) {
	e, m1, logs, l := rxStallLabConfirm(t, func(l *rxStallLab) { l.steps(3) })
	first := e.clk.Now()
	st := e.member(m1)
	require.NotEqual(t, rxDegraded, st.state, "the stall term alone: re-checked first")
	require.NotNil(t, st.confirm)
	assert.True(t, st.verifying, "suspect meanwhile")
	assert.Equal(t, first.Add(rxStallRecheck), st.confirm.at)
	e.s.mu.Lock()
	assert.Equal(t, first.Add(rxStallRecheck), e.s.confirmAt, "the timer armed for it")
	e.s.mu.Unlock()
	logs.wait(t, "fb: m1 passing again [120 ms] but still unanswered on t011.lab, t012.lab: decided again in 8s")
	l.steps(8)
	e.confirm()
	st = e.member(m1)
	assert.Equal(t, rxDegraded, st.state)
	assert.Equal(t, first.Add(rxStallRecheck), st.degradedAt, "8 s after the confirm")
	logs.wait(t, "fb: m1 degraded (failed for 2 targets, verified: 1/1 failed [failed, unanswered on t011.lab, t012.lab], control m2 80 ms; still failing 18s after the first evidence [120 ms, still unanswered on t011.lab, t012.lab], control m2 80 ms)")
}

// Lab blip-a-8s (1df2e67d): at the confirm, 2 s after the path came back, requests of the
// blip still wait on TCP's retransmission backoff - unanswered on two targets, the probe
// passing. Answered within the re-check's 8 s: not degraded, a transient as if they had
// not been unanswered at the confirm.
func TestRXStallRecheckBlip(t *testing.T) {
	e, m1, logs, l := rxStallLabConfirm(t, func(l *rxStallLab) { l.steps(3) })
	require.NotNil(t, e.member(m1).confirm)
	l.steps(3)
	l.answer("t011.lab", "t012.lab")
	l.steps(5)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.Nil(t, st.confirm)
	assert.False(t, st.verifying)
	logs.wait(t, "fb: m1 transient, not degraded")
}

// The control check holds at the re-check too: m2's own connections unanswered on two
// targets by then - no passing control, not degraded.
func TestRXStallRecheckControlUnanswered(t *testing.T) {
	e, m1, _, l := rxStallLabConfirm(t, func(l *rxStallLab) { l.steps(3) })
	require.NotNil(t, e.member(m1).confirm)
	l.request("t031.lab", "t032.lab")
	l.steps(8)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m2", Group: "fb"}), 2)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.False(t, st.refutedAt.IsZero(), "refuted")
}

// A widespread cooldown while the re-check waits drops it, as any pending confirm.
func TestRXStallRecheckDroppedByCooldown(t *testing.T) {
	e, m1, _, l := rxStallLabConfirm(t, func(l *rxStallLab) { l.steps(3) })
	require.NotNil(t, e.member(m1).confirm)
	e.s.mu.Lock()
	e.s.coolStartLocked(e.clk.Now())
	e.s.coolUntil = e.clk.Now().Add(e.s.cooldown)
	e.s.mu.Unlock()
	l.steps(8)
	e.s.confirmDue()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.Nil(t, st.confirm)
	assert.False(t, st.verifying)
}

// Lab blip-a-8s: requests sent during the blackhole, after the verification, go
// unanswered (events after armedAt) and are answered late once the path is back, before
// the confirm: nothing is unanswered at the confirm - not degraded. Nor with one target
// still unanswered.
func TestRXStallConfirmLateAnswered(t *testing.T) {
	e, m1, logs, _ := rxStallLabConfirm(t, func(l *rxStallLab) {
		l.request("t021.lab", "t022.lab")
		l.steps(5) // unanswered 4 s after the request
		l.answer("t011.lab", "t012.lab", "t021.lab", "t022.lab")
		l.step()
	})
	assert.NotEqual(t, rxDegraded, e.member(m1).state)
	logs.wait(t, "fb: m1 transient, not degraded")
	assert.False(t, logs.has("still unanswered"))

	e, m1, _, _ = rxStallLabConfirm(t, func(l *rxStallLab) {
		l.answer("t012.lab")
		l.step()
	})
	assert.NotEqual(t, rxDegraded, e.member(m1).state, "one target still unanswered")
}

// §2.4: a control whose own connections are unanswered at the confirm is no passing
// control: not degraded. Its connections unanswered after the verification but answered
// late before the confirm: a control - degraded (m1's still hang, at the re-check too).
func TestRXStallControlUnanswered(t *testing.T) {
	run := func(late bool) (rxMember, *rxLogs) {
		e, m1, logs, l := rxStallLabConfirm(t, func(l *rxStallLab) {
			l.request("t031.lab", "t032.lab")
			l.steps(5)
			if late {
				l.answer("t031.lab", "t032.lab")
			}
			l.step()
		})
		if e.member(m1).confirm != nil { // the stall re-check
			l.steps(8)
			e.confirm()
		}
		return e.member(m1), logs
	}
	st, logs := run(false)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.False(t, st.refutedAt.IsZero())
	logs.wait(t, "fb: m1 failed for 2 targets, confirm undecidable or no control passed (120 ms, still unanswered on t011.lab, t012.lab): not degraded")
	st, _ = run(true)
	assert.Equal(t, rxDegraded, st.state)
}

// Design §3: a regression round whose target handshake fails renews that target's
// avoidance (its sample kept), not the others'. Negative: a passing handshake renews
// nothing.
func TestRXStallRenewOnFailedHandshake(t *testing.T) {
	at := func(e *rxDegEnv, target string) time.Time {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		return e.s.avoid[target]["m1"]
	}
	e, m1, tgt := rxPMTUDegraded(t, rxTwoDomains)
	a0, b0 := at(e, "a.example"), at(e, "b.example")
	tgt.broken.Store(true)
	e.pr.set("m1", 120)
	e.round(5 * time.Second)
	require.Len(t, tgt.handshakes(), 1)
	assert.Equal(t, e.clk.Now(), at(e, "b.example"), "the target shaken: renewed")
	assert.Equal(t, a0, at(e, "a.example"), "the other: not")
	assert.True(t, b0.Before(at(e, "b.example")))
	e.s.mu.Lock()
	assert.Equal(t, "cdn.b.example:443", e.s.avoidAddr["b.example"]["m1"], "its sample kept")
	e.s.mu.Unlock()
	assert.Equal(t, rxDegraded, e.member(m1).state)

	e, _, tgt = rxPMTUDegraded(t, rxTwoDomains)
	b0 = at(e, "b.example")
	e.pr.set("m1", 120)
	e.round(5 * time.Second)
	require.Len(t, tgt.handshakes(), 1)
	assert.Equal(t, b0, at(e, "b.example"), "the handshake passed: not renewed")
}

// §20 follow-up: the path broken for good after rxTwoDomains. a.example's avoidance
// expires 10 minutes after the evidence; the renewed b.example alone keeps the
// regression handshake going (it passes through the control m2), so m1 stays degraded
// past that (before: back at 10m50s, still broken) and returns once the path heals.
func TestRXStallRenewKeepsBrokenMemberOut(t *testing.T) {
	e, m1, tgt := rxPMTUDegraded(t, rxTwoDomains)
	logs := rxCaptureFresh(t)
	start := e.clk.Now() // 70 s after the evidence
	tgt.broken.Store(true)
	e.pr.set("m1", 120)
	for e.clk.Now().Sub(start) < 12*time.Minute {
		e.round(5 * time.Second)
		require.Equal(t, rxDegraded, e.member(m1).state, "%v after the evidence", e.clk.Now().Sub(start)+70*time.Second)
	}
	assert.False(t, rxAvoided(e.s, m1, "a.example"), "expired: not renewed")
	assert.True(t, rxAvoided(e.s, m1, "b.example"), "renewed")
	assert.NotEmpty(t, tgt.ctl.handshakes(), "through the control")
	logs.wait(t, "fb: m1 round on m1 failed: the probe passed (120 ms), the handshake with cdn.b.example:443 did not (")
	logs.wait(t, "), through m2 it did: avoidance renewed")

	tgt.broken.Store(false)
	healed := e.clk.Now()
	e.recoverNow(m1, 5*time.Second, "m1")
	assert.LessOrEqual(t, e.member(m1).recoveredAt.Sub(healed), 5*rxDefaultRecoverInterval+5*time.Second)
}

// The guard: a target that fails through the control too is down for everyone (or
// rejects these handshakes): no evidence against m1. Its sample is dropped, nothing is
// renewed, the round is the probe's - m1 returns when it does without any evidence.
func TestRXStallRegressTargetDownForAll(t *testing.T) {
	run := func(evidence func(e *rxDegEnv, m1, m2 C.Proxy), breakAll bool) (time.Duration, *rxDegEnv, *rxLogs) {
		e, m1, tgt := rxPMTUDegraded(t, evidence)
		logs := rxCaptureFresh(t)
		tgt.broken.Store(breakAll)
		tgt.ctl.broken.Store(breakAll)
		return e.recoverNow(m1, 5*time.Second, "m1"), e, logs
	}
	baseTook, _, _ := run(nil, false)
	took, e, logs := run(rxTwoDomains, true)
	assert.Equal(t, baseTook, took, "not held")
	e.s.mu.Lock()
	assert.Empty(t, e.s.avoidAddr, "both samples dropped")
	e.s.mu.Unlock()
	logs.wait(t, "fb: m1 round on m1: the handshake with cdn.b.example:443 failed (")
	logs.wait(t, "), through m2 too (")
	logs.wait(t, "): inconclusive, its sample dropped")
}

// The re-check is for the stall term alone: with the handshake failing, or the probe,
// besides connections unanswered, the confirm decides at once as before.
func TestRXStallRecheckOnlyForStallAlone(t *testing.T) {
	for _, shake := range []bool{true, false} {
		e, m1, tgt := rxPMTUEnv(t, rxTwoDomains)
		rxstall.Publish(map[rxstall.Pair]*rxstall.Waiting{{Member: "m1", Group: "fb"}: {Targets: []string{"t011.lab", "t012.lab"}}})
		t.Cleanup(func() { rxstall.Publish(nil) })
		logs := rxCaptureFresh(t)
		if shake {
			tgt.broken.Store(true)
			e.pr.set("m1", 120, "m2", 80)
		} else {
			e.pr.set("m1", 0, "m2", 80)
		}
		e.confirm()
		st := e.member(m1)
		require.Equal(t, rxDegraded, st.state, "shake %v", shake)
		assert.Nil(t, st.confirm)
		logs.wait(t, "still unanswered on t011.lab, t012.lab], control m2 80 ms)")
		assert.False(t, logs.has("decided again"))
	}
}
