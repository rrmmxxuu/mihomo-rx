package outboundgroup

import (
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

// rxStallPublish publishes stalls of member in "fb" at the given offsets from at.
func rxStallPublish(t *testing.T, member string, at time.Time, kv ...any) {
	t.Cleanup(func() { rxstall.Publish(nil) })
	var st []rxstall.Stall
	for i := 0; i+1 < len(kv); i += 2 {
		st = append(st, rxstall.Stall{At: at.Add(kv[i].(time.Duration)), Target: kv[i+1].(string)})
	}
	rxstall.Publish(map[rxstall.Pair][]rxstall.Stall{{Member: member, Group: "fb"}: st})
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
	rxstall.Deliver(rxStallAgg("m1", "fb", "a.example", "b.example"))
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

// rxStallConfirm: m1 found bad by an aggregate (a.example, b.example avoided), m2 the
// control, the confirm pending; publish then sets the stalls seen since; at the confirm
// m1's probe passes again and the control passes.
func rxStallConfirm(t *testing.T, publish func(armed time.Time)) (*rxDegEnv, C.Proxy, *rxLogs) {
	t.Helper()
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m1", 0, "m2", 80)
	e.s.stalled(m1, rxStallAgg("m1", "fb", "a.example", "b.example").Agg)
	e.waitVerify()
	c := e.member(m1).confirm
	require.NotNil(t, c)
	logs := rxCaptureFresh(t)
	e.clk.Add(3 * time.Second)
	publish(c.armedAt)
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	return e, m1, logs
}

// §2.2: the probe passes, but m1's traffic still stalls on targets it is not avoided
// for: degraded.
func TestRXStallConfirmStillStalling(t *testing.T) {
	e, m1, logs := rxStallConfirm(t, func(armed time.Time) {
		rxStallPublish(t, "m1", armed, -time.Second, "x.example", time.Second, "a.example", 2*time.Second, "c.example", 3*time.Second, "d.example", 4*time.Second, "c.example")
	})
	assert.Equal(t, rxDegraded, e.member(m1).state)
	logs.wait(t, "fb: m1 degraded (failed for 2 targets, verified: 1/1 failed [failed], control m2 80 ms; still failing 10s after the first evidence [120 ms, stalls on c.example, d.example since the verification], control m2 80 ms)")
}

// Negatives: one target not avoided, stalls before the verification, avoided targets
// only, another member's stalls: the probe decides as before (a transient).
func TestRXStallConfirmNotStalling(t *testing.T) {
	for name, kv := range map[string][]any{
		"one new target":          {time.Second, "a.example", 2 * time.Second, "c.example", 3 * time.Second, "c.example"},
		"before the verification": {-2 * time.Second, "c.example", -time.Second, "d.example"},
		"avoided targets only":    {time.Second, "a.example", 2 * time.Second, "b.example"},
	} {
		kv := kv
		t.Run(name, func(t *testing.T) {
			e, m1, logs := rxStallConfirm(t, func(armed time.Time) { rxStallPublish(t, "m1", armed, kv...) })
			assert.Equal(t, rxGood, e.member(m1).state)
			logs.wait(t, "fb: m1 transient, not degraded")
			assert.False(t, logs.has("stalls on"))
		})
	}
	t.Run("another member", func(t *testing.T) {
		e, m1, logs := rxStallConfirm(t, func(armed time.Time) {
			rxStallPublish(t, "m2", armed, time.Second, "c.example", 2*time.Second, "d.example")
		})
		assert.Equal(t, rxGood, e.member(m1).state)
		logs.wait(t, "fb: m1 transient, not degraded")
	})
}

// §2.4: a control that passes its probe but whose own traffic stalls since the
// verification is no passing control: not degraded. Negative: one target only.
func TestRXStallControlStalling(t *testing.T) {
	run := func(t *testing.T, kv ...any) (rxMember, *rxLogs) {
		m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2).gate()
		e.pr.set("m1", 0, "m2", 80)
		e.s.memberProof(m1, "a.example", "", m2)
		e.cue(m1, nil)
		c := e.member(m1).confirm
		require.NotNil(t, c)
		logs := rxCaptureFresh(t)
		rxStallPublish(t, "m2", c.armedAt, kv...)
		e.confirm()
		return e.member(m1), logs
	}
	st, logs := run(t, time.Second, "c.example", 2*time.Second, "d.example")
	assert.NotEqual(t, rxDegraded, st.state)
	assert.False(t, st.refutedAt.IsZero())
	logs.wait(t, "fb: m1 test cue, confirm undecidable or no control passed (failed): not degraded")
	st, _ = run(t, time.Second, "c.example")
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
