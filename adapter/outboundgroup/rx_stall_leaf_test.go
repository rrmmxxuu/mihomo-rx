package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k lab one-node-bad, proxy-freeze (rx8k4): one node of the url-test 甲骨文 is bad,
// the url-test has moved on to a healthy node, and the fallbacks degraded 甲骨文 anyway:
// requests still hanging on connections through the old node counted as the member
// stalling, and the verification's passing probes (through the current node) were
// overruled by them. A fallback expresses the user's order: it leaves a member only when
// the member as a whole is bad, and a url-test with a healthy node is not. Stall evidence
// about a url-test member counts only its current node's connections (firstPath), read
// when the decision is made: at an aggregate, and in stalling (verification, confirm,
// re-check, quiet). A node member is unchanged. Closing at and while degraded is not
// filtered.
//
// Lab blip-a-20s (rx8k4): aggregates of a member already degraded (connections opened
// before the degrade) counted as new evidence: its bad time ran on (bad 318s, hold 300s).
// While M is degraded in F, an aggregate of (M, F) is no evidence: only the closing.

// openVia adds connections of member through node leaf ([leaf, member, fb]).
func (l *rxStallLab) openVia(leaf, member string, hosts ...string) {
	for _, h := range hosts {
		l.conns[h] = &rxstall.Sample{ID: h, Up: 100, Down: 5000, Chains: []string{leaf, member, "fb"}, Host: h, Port: "443", Network: "tcp"}
	}
}

// deliverAll sweeps until the lab delivers an aggregate (10 sweeps at most).
func (l *rxStallLab) deliverAll(t *testing.T) {
	t.Helper()
	for i := 0; i < 10; i++ {
		if l.step() {
			return
		}
	}
	t.Fatal("no aggregate delivered")
}

// rxStallNested: member m1 is an rx url-test of l1 and l2 whose l1 failed its last test,
// so that it uses l2; m2, a node, is the control. With the gate.
func rxStallNested(t *testing.T) (e *rxDegEnv, inner *URLTest, m1 C.Proxy, l1, l2 *rxNode2, l *rxStallLab) {
	t.Helper()
	l1, l2 = rxLeaf("l1", rxRefused, 100, 0), rxLeaf("l2", rxRefused, 200)
	inner, m1 = rxInner(t, "m1", l1, l2)
	e = newRXDeg(t, rxDegOpt, m1, rxLeaf("m2", rxRefused, 100)).gate()
	require.Equal(t, "l2", inner.rxFirstLeaf().Name(), "l1 failed its last test: the url-test moved to l2")
	return e, inner, m1, l1, l2, newRXStallLab(t, e, "m1")
}

// Lab one-node-bad: requests through the old node l1 hang on three targets, through l2
// on one. The aggregate of (m1, fb) is not m1's evidence: through l2 alone it falls short
// of two domains - no avoidance, no cue, a Debug line. A verification of m1 (another cue)
// finds l2 passing and m1 not stalling: refuted, and its quiet holds while l1's hang on.
func TestRXStallOldNodeNotEvidence(t *testing.T) {
	e, _, m1, _, _, l := rxStallNested(t)
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 0, "l2", 120, "m2", 80)
	l.openVia("l1", "m1", "t001.lab", "t002.lab", "t003.lab")
	l.openVia("l2", "m1", "t021.lab")
	l.step()
	l.request("t001.lab", "t002.lab", "t003.lab", "t021.lab")
	l.deliverAll(t)
	logs.wait(t, "fb: m1 stalled on 4 connections to 4 targets (t001.lab, t002.lab, t003.lab, t021.lab), too few through its node l2 now: not evidence")
	assert.Zero(t, rxAvoidEntries(e.s), "no avoidance")
	assert.False(t, e.member(m1).verifying, "no cue")
	assert.False(t, logs.has("avoiding them"))

	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 4, "all four still hang")
	assert.Nil(t, e.s.stalling(m1), "but one target through l2")
	e.cue(m1, nil)
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.Nil(t, st.confirm, "l2 passes, l1 failing alone: refuted")
	assert.False(t, st.refutedAt.IsZero())
	assert.False(t, st.refutedStalls)
	e.noVerify(m1) // the quiet holds: l1's hanging connections are not m1 stalling
}

// pmtu-vision through a url-test: every node is bad, so its current node's requests hang
// too. Through l2 on two targets: the aggregate acts on those (not on l1's t011.lab), the
// passing probes do not clear m1, the stall term re-checked 8 s later degrades it; the
// degrade closes m1's unanswered connections through any node.
func TestRXStallCurrentNodeStalls(t *testing.T) {
	e, _, m1, _, _, l := rxStallNested(t)
	closed := l.closer(t)
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 120, "l2", 120, "m2", 80)
	l.openVia("l1", "m1", "t011.lab")
	l.openVia("l2", "m1", "t021.lab", "t022.lab")
	l.open("m2", "t031.lab")
	l.step()
	l.request("t011.lab", "t021.lab", "t022.lab")
	l.deliverAll(t)
	e.waitVerify()
	logs.wait(t, "fb: m1 stalled on 2 connections to 2 targets (t021.lab, t022.lab), avoiding them")
	assert.True(t, rxAvoided(e.s, m1, "t021.lab"))
	assert.True(t, rxAvoided(e.s, m1, "t022.lab"))
	assert.False(t, rxAvoided(e.s, m1, "t011.lab"), "through l1: not m1's evidence")
	require.NotNil(t, e.member(m1).confirm, "unanswered through l2: the passing probes do not clear m1")
	l.steps(3)
	e.pr.reset()
	e.pr.set("l1", 120, "l2", 120, "m2", 80)
	e.confirm()
	logs.wait(t, "but still unanswered on t021.lab, t022.lab: decided again in 8s")
	l.steps(8)
	e.confirm()
	assert.Equal(t, rxDegraded, e.member(m1).state)
	assert.ElementsMatch(t, []string{"t011.lab", "t021.lab", "t022.lab"}, closed(), "closing is through any node")
}

// The current node is read when the decision is made: avoided and verified for stalls
// through l2, m1's url-test has moved to l1 by the confirm (l2 failed its test): l2's
// requests hanging still are not m1's - a transient, no re-check.
func TestRXStallNodeChangedByConfirm(t *testing.T) {
	e, inner, m1, l1, l2, l := rxStallNested(t)
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 120, "l2", 120, "m2", 80)
	l.openVia("l2", "m1", "t021.lab", "t022.lab")
	l.step()
	l.request("t021.lab", "t022.lab")
	l.deliverAll(t)
	e.waitVerify()
	require.NotNil(t, e.member(m1).confirm)
	l1.add(100)
	l2.add(0)
	inner.fastSingle.Reset()
	require.Equal(t, "l1", inner.rxFirstLeaf().Name())
	l.steps(3)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 2, "l2's still hang")
	e.pr.reset()
	e.pr.set("l1", 120, "l2", 120, "m2", 80)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.Nil(t, st.confirm, "decided now, no re-check")
	logs.wait(t, "fb: m1 transient, not degraded")
	assert.False(t, logs.has("decided again"))
}

// rxStallDegradedRun: m1 (a node) degraded by the confirm of an aggregate; a window
// later its requests on t013.lab and t014.lab, opened before the degrade, hang - closed
// while degraded, and aggregated: handed to the group when deliver. It returns m1's
// state before and after, the avoidances before and after, the closed connections, the
// time from the degrade to the return and the logs.
func rxStallDegradedRun(t *testing.T, deliver bool) (before, after rxMember, avBefore, avAfter int, closed []string, back time.Duration, logs *rxLogs) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	rxStallInstall(t, e)
	l := newRXStallLab(t, e, "m1")
	closer := l.closer(t)
	e.pr.set("m1", 0, "m2", 80)
	l.open("m1", "t011.lab", "t012.lab", "t013.lab", "t014.lab")
	l.step()
	l.request("t011.lab", "t012.lab")
	l.deliverAll(t)
	e.waitVerify()
	require.NotNil(t, e.member(m1).confirm)
	l.steps(3)
	e.confirm()
	require.Equal(t, rxDegraded, e.member(m1).state)
	require.True(t, e.round(10*time.Second), "a round")
	e.pr.set("m1", 300)
	e.round(10 * time.Second)
	before, avBefore = e.member(m1), rxAvoidEntries(e.s)
	require.Equal(t, 1, before.regPasses, "one passing round")
	logs = rxCaptureFresh(t)
	l.deliver["m1"] = deliver
	l.steps(10)
	l.request("t013.lab", "t014.lab")
	l.steps(6)
	after, avAfter = e.member(m1), rxAvoidEntries(e.s)
	closed = closer()
	back = e.recoverNow(m1, 10*time.Second, "m1")
	return
}

// Lab blip-a-20s: the aggregate of m1 while degraded changes nothing - no avoidance, the
// bad time, the regression count and the hold as without it - and m1 is back exactly when
// it would be without it; its connections are closed as without it. A Debug line.
func TestRXStallDegradedAggregateNotEvidence(t *testing.T) {
	var without, with struct {
		before, after     rxMember
		avBefore, avAfter int
		closed            []string
		back              time.Duration
	}
	t.Run("without", func(t *testing.T) {
		w := &without
		w.before, w.after, w.avBefore, w.avAfter, w.closed, w.back, _ = rxStallDegradedRun(t, false)
	})
	t.Run("with", func(t *testing.T) {
		w := &with
		var logs *rxLogs
		w.before, w.after, w.avBefore, w.avAfter, w.closed, w.back, logs = rxStallDegradedRun(t, true)
		logs.wait(t, "fb: m1 stalled on 2 connections to 2 targets (t013.lab, t014.lab) while degraded: not evidence")
		assert.False(t, logs.has("avoiding them"))
	})
	for _, w := range []*struct {
		before, after     rxMember
		avBefore, avAfter int
		closed            []string
		back              time.Duration
	}{&without, &with} {
		assert.Equal(t, w.avBefore, w.avAfter, "no avoidance")
		assert.Equal(t, w.before.lastBad, w.after.lastBad, "the bad time does not run on")
		assert.Equal(t, w.before.badSince, w.after.badSince)
		assert.Equal(t, 1, w.after.regPasses, "the regression count kept")
		assert.Equal(t, rxDegraded, w.after.state)
		assert.ElementsMatch(t, []string{"t011.lab", "t012.lab", "t013.lab", "t014.lab"}, w.closed, "closed while degraded")
	}
	assert.Equal(t, without.back, with.back, "back on the normal schedule")
}

// Nor does it count for the guard: m1's aggregate while degraded, then m2's within the
// window, is m2's own evidence, not a widespread problem.
func TestRXStallDegradedAggregateNoGuard(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	e.pr.set("m3", 80)
	e.degradeNow(m1, "m1")
	e.pr.set("m2", 120)
	logs := rxCaptureFresh(t)
	e.s.stalled(m1, rxStallAgg("m1", "fb", "a.example", "b.example").Agg)
	e.clk.Add(10 * time.Second)
	e.s.stalled(m2, rxStallAgg("m2", "fb", "c.example", "d.example").Agg)
	e.waitVerify()
	assert.False(t, e.s.cooling())
	assert.False(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m2, "c.example"))
	assert.False(t, logs.has("widespread problem"))
}

// The control check of the confirm reads stalling too: control m2, a url-test, has
// requests hanging on two targets through k1, a node it has left; through its current
// node k2 it passes and nothing hangs - a passing control, m1 (still failing) degraded.
func TestRXStallControlOldNodeCounts(t *testing.T) {
	k1, k2 := rxLeaf("k1", rxRefused, 100, 0), rxLeaf("k2", rxRefused, 200)
	inner, m2 := rxInner(t, "m2", k1, k2)
	m1 := rxLeaf("m1", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	require.Equal(t, "k2", inner.rxFirstLeaf().Name())
	l := newRXStallLab(t, e, "m1")
	e.pr.set("m1", 0, "k1", 0, "k2", 80)
	l.open("m1", "t011.lab", "t012.lab")
	l.openVia("k1", "m2", "t031.lab", "t032.lab")
	l.step()
	l.request("t011.lab", "t012.lab", "t031.lab", "t032.lab")
	l.deliverAll(t)
	e.waitVerify()
	require.NotNil(t, e.member(m1).confirm)
	l.steps(3)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m2", Group: "fb"}), 2, "k1's hang")
	e.confirm()
	assert.Equal(t, rxDegraded, e.member(m1).state, "control m2 passing through k2")
}
