package outboundgroup

import (
	"context"
	"fmt"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8m (rx_slow.go): the member carrying the traffic is degraded as too slow only when
// every one of its nodes is over slow-delay twice, rxSlowConfirm apart, and the next
// member is within slow-good-delay; a node within slow-delay keeps it (its url-test takes
// that node). It returns within slow-good-delay.

type rxSlowEnv struct {
	*rxDegEnv
	inner  *URLTest
	m1, m2 C.Proxy
	a1, a2 *rxNode2
	m1f    *rxGroupMember
	onWait func()
}

// newRXSlow: m1 = url-test of a1 (its choice) and a2, m2 = node b; slow-delay 500
// (slow-good-delay 300).
func newRXSlow(t *testing.T, opt FallbackOption) *rxSlowEnv {
	t.Helper()
	a1, a2 := rxLeaf("a1", rxRefused, 100), rxLeaf("a2", rxRefused, 200)
	inner, m1 := rxInner(t, "m1", a1, a2)
	m2 := rxLeaf("b", rxRefused, 100)
	e := &rxSlowEnv{rxDegEnv: newRXDeg(t, opt, m1, m2), inner: inner, m1: m1, m2: m2, a1: a1, a2: a2, m1f: m1}
	e.s.uprobe = func(ctx context.Context, p C.Proxy) (uint16, error) { return e.pr.probe(ctx, p, 0) }
	e.s.slowWait = func(d time.Duration) bool {
		e.clk.Add(d)
		if e.onWait != nil {
			e.onWait()
		}
		return true
	}
	require.Equal(t, "a1", inner.rxFirstLeaf().Name())
	return e
}

var rxSlowOpt = FallbackOption{Failover: true, Degrade: true, SlowDelay: 500}

// slowTest gives m1 a regular test of d ms and runs the too-slow cue; it waits for the
// check to end.
func (e *rxSlowEnv) slowTest(d uint16) {
	e.t.Helper()
	e.m1f.add(d)
	e.s.rxSlowCue(e.f.GetProxies(false), e.clk.Now())
	require.Eventually(e.t, func() bool { return !e.member(e.m1).slowRun }, 3*time.Second, 5*time.Millisecond)
}

func TestRXSlowDegrades(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	logs := rxCaptureLogs(t)
	e.pr.set("a1", 650, "a2", 700, "b", 120)
	e.slowTest(640)
	st := e.member(e.m1)
	require.Equal(t, rxDegraded, st.state)
	assert.True(t, st.slow)
	assert.Equal(t, "b", e.firstMember())
	logs.wait(t, "fb: m1 degraded (too slow, every node over 500 ms twice [a1 650 ms, a2 700 ms], then [a1 650 ms, a2 700 ms]; next b 120 ms)")
}

// A node of m1 within slow-delay: nothing is degraded, the url-test takes that node.
func TestRXSlowOtherNodeKeepsMember(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	logs := rxCaptureLogs(t)
	e.pr.set("a1", 650, "a2", 180, "b", 120)
	e.slowTest(640)
	assert.NotEqual(t, rxDegraded, e.member(e.m1).state)
	assert.Equal(t, "a2", e.inner.rxFirstLeaf().Name())
	assert.Equal(t, "m1", e.firstMember())
	logs.wait(t, "fb: m1 too slow on a1 (650 ms, then 650 ms), its node a2 180 ms: switched to it")

	// within slow-delay but over slow-good-delay is usable too: no degrade
	e2 := newRXSlow(t, rxSlowOpt)
	e2.pr.set("a1", 650, "a2", 480, "b", 120)
	e2.slowTest(640)
	assert.NotEqual(t, rxDegraded, e2.member(e2.m1).state)
	assert.Equal(t, "a2", e2.inner.rxFirstLeaf().Name())
}

// One slow measurement of its node is not enough: fine again rxSlowConfirm later, m1
// stays on it; and a node within slow-delay only in the first measurement is not taken.
func TestRXSlowInGroupConfirm(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	e.pr.set("a1", 650, "a2", 180, "b", 120)
	e.onWait = func() { e.pr.set("a1", 250) }
	e.slowTest(640)
	assert.Equal(t, "a1", e.inner.rxFirstLeaf().Name())
	assert.NotEqual(t, rxDegraded, e.member(e.m1).state)

	e2 := newRXSlow(t, rxSlowOpt)
	e2.pr.set("a1", 650, "a2", 180, "b", 120)
	e2.onWait = func() { e2.pr.set("a2", 700) }
	e2.slowTest(640)
	assert.Equal(t, "a1", e2.inner.rxFirstLeaf().Name())
	assert.NotEqual(t, rxDegraded, e2.member(e2.m1).state, "one round of every node over: no degrade")

	// every node over first, a2 within at the confirm: a1 was over twice, a2 taken
	e3 := newRXSlow(t, rxSlowOpt)
	e3.pr.set("a1", 650, "a2", 700, "b", 120)
	e3.onWait = func() { e3.pr.set("a2", 180) }
	e3.slowTest(640)
	assert.Equal(t, "a2", e3.inner.rxFirstLeaf().Name())
	assert.NotEqual(t, rxDegraded, e3.member(e3.m1).state)

	// a pin of the fallback during the wait: the url-test is not moved
	e4 := newRXSlow(t, rxSlowOpt)
	e4.pr.set("a1", 650, "a2", 180, "b", 120)
	e4.onWait = func() { require.NoError(t, e4.f.Set("b")) }
	e4.slowTest(640)
	assert.Equal(t, "a1", e4.inner.rxFirstLeaf().Name())
}

// The next member not within slow-good-delay: everything is slow, nothing moves; and a
// node failing outright counts as over slow-delay.
func TestRXSlowNextNotFaster(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	e.pr.set("a1", 650, "a2", 0, "b", 400)
	e.slowTest(640)
	assert.NotEqual(t, rxDegraded, e.member(e.m1).state)
	assert.Equal(t, "m1", e.firstMember())
	assert.Equal(t, "a1", e.inner.rxFirstLeaf().Name())
}

// Fine again at the confirm: not degraded. And the quiet: a new slow test within
// rxSlowQuiet starts no check; after it, one does.
func TestRXSlowConfirmAndQuiet(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	e.pr.set("a1", 650, "a2", 700, "b", 120)
	e.onWait = func() { e.pr.set("a1", 250) }
	e.slowTest(640)
	assert.NotEqual(t, rxDegraded, e.member(e.m1).state)

	e.onWait = nil
	e.pr.set("a1", 650)
	e.pr.reset()
	e.clk.Add(10 * time.Second)
	e.slowTest(660)
	assert.Empty(t, e.pr.callList(), "within the quiet: no check")
	e.clk.Add(rxSlowQuiet)
	e.slowTest(670)
	assert.Equal(t, rxDegraded, e.member(e.m1).state)
}

// Off unless slow-delay is set; one test within slow-delay starts nothing.
func TestRXSlowOffAndFast(t *testing.T) {
	e := newRXSlow(t, rxDegOpt)
	e.pr.set("a1", 650, "a2", 700, "b", 120)
	e.slowTest(900)
	assert.Empty(t, e.pr.callList())
	assert.NotEqual(t, rxDegraded, e.member(e.m1).state)

	e2 := newRXSlow(t, rxSlowOpt)
	e2.pr.set("a1", 650, "a2", 700, "b", 120)
	e2.slowTest(450)
	assert.Empty(t, e2.pr.callList())
}

// Back only within slow-good-delay (a cold pass within good-delay is not enough): five
// rounds in a row past the hold. The return commits the measured node.
func TestRXSlowRegression(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	logs := rxCaptureLogs(t)
	e.pr.set("a1", 650, "a2", 700, "b", 120)
	e.slowTest(640)
	require.Equal(t, rxDegraded, e.member(e.m1).state)
	e.s.carried(e.m2)

	e.pr.set("a1", 400, "a2", 450) // fine by good-delay, not by slow-good-delay
	for i := 0; i < 12; i++ {
		e.round(15 * time.Second)
		require.Equal(t, rxDegraded, e.member(e.m1).state, "round %d", i)
	}
	e.pr.set("a1", 250)
	for i := 0; i < 4; i++ {
		e.round(15 * time.Second)
		require.Equal(t, rxDegraded, e.member(e.m1).state, "round %d", i)
	}
	e.round(15 * time.Second)
	st := e.member(e.m1)
	require.Equal(t, rxGood, st.state)
	assert.False(t, st.slow)
	assert.Equal(t, "m1", e.firstMember())
	logs.wait(t, "fb: m1 recovered (5 rounds, 250/250/250/250/250 ms on a1), back from b")
}

// In regression the url-test takes its fastest node within slow-good-delay when its own
// is not: the rounds measure that node.
func TestRXSlowRegressionTakesFastNode(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	e.pr.set("a1", 650, "a2", 700, "b", 120)
	e.slowTest(640)
	require.Equal(t, rxDegraded, e.member(e.m1).state)
	e.pr.set("a2", 200)      // a1 still 650
	for i := 0; i < 9; i++ { // the hold (120 s) and five rounds
		e.round(15 * time.Second)
	}
	assert.Equal(t, "a2", e.inner.rxFirstLeaf().Name())
	assert.Equal(t, rxGood, e.member(e.m1).state)
}

// A member degraded by a failure (not too slow) returns by good-delay as before.
func TestRXSlowFailureDegradeUnchanged(t *testing.T) {
	e := newRXSlow(t, rxSlowOpt)
	e.pr.set("b", 80)
	e.degradeNow(e.m1, "a1", "a2")
	assert.False(t, e.member(e.m1).slow)
	e.pr.set("a1", 800) // within good-delay (cold), over slow-good-delay
	for i := 0; i < 9; i++ {
		e.round(15 * time.Second)
	}
	assert.Equal(t, rxGood, e.member(e.m1).state)
}

// Every node is measured (the router's 甲骨文 has 44): the only fast one, the 40th, keeps
// the member.
func TestRXSlowScansEveryNode(t *testing.T) {
	nodes := make([]C.Proxy, 40)
	for i := range nodes {
		nodes[i] = rxLeaf(fmt.Sprintf("n%02d", i), rxRefused, uint16(100+i))
	}
	inner, m1 := rxInner(t, "m1", nodes...)
	m2 := rxLeaf("b", rxRefused, 100)
	e := &rxSlowEnv{rxDegEnv: newRXDeg(t, rxSlowOpt, m1, m2), inner: inner, m1: m1, m2: m2, m1f: m1}
	e.s.uprobe = func(ctx context.Context, p C.Proxy) (uint16, error) { return e.pr.probe(ctx, p, 0) }
	e.s.slowWait = func(time.Duration) bool { return true }
	for i := range nodes {
		e.pr.set(fmt.Sprintf("n%02d", i), 700)
	}
	e.pr.set("n39", 150, "b", 100)
	e.slowTest(800)
	assert.NotEqual(t, rxDegraded, e.member(m1).state)
	assert.Equal(t, "n39", inner.rxFirstLeaf().Name())
	assert.Len(t, e.pr.callList(), 80, "every node, twice (the confirm)")
}
