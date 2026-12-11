package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k lab pmtu-vision r11: a failed test verified 甲骨文 in CDN, its 204 passed (a PMTU
// blackhole lets small packets through) and refuted it; 2 s later the detector's
// aggregate cued it, inside the re-verification quiet the refutation set, and was
// dropped. Stalling now (connections unanswered on two targets or more) counts as a
// failed measurement at the verification, as at the confirm; and a refutation that did
// not see the member stalling holds no quiet against it once it does.

// rxStallQuietLab: m1 (probe passing, as under a PMTU blackhole) has t002.lab unanswered
// when a failed test verifies it - one target, not stalling: refuted. t022.lab, asked
// 2 s after t002.lab, goes unanswered 2 s after the refutation: the aggregate.
func rxStallQuietLab(t *testing.T) (*rxDegEnv, *rxStallLab, C.Proxy, bool) {
	t.Helper()
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	l := newRXStallLab(t, e, "m1")
	e.pr.set("m1", 120, "m2", 80)
	l.open("m1", "t002.lab", "t022.lab", "t050.lab")
	l.open("m2", "t031.lab")
	l.step()
	l.request("t002.lab")
	l.steps(2)
	l.request("t022.lab")
	l.steps(3)
	require.Equal(t, []string{"t002.lab"}, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}))
	e.s.cue(m1, "failed its test", nil)
	e.waitVerify()
	st := e.member(m1)
	require.False(t, st.refutedAt.IsZero(), "one target unanswered: refuted")
	require.False(t, st.verifying)
	refuted := e.clk.Now()
	delivered := l.step()
	delivered = l.step() || delivered
	require.True(t, delivered, "the aggregate")
	require.Equal(t, 2*time.Second, e.clk.Now().Sub(refuted))
	started := false
	select {
	case <-e.done:
		started = true
	case <-time.After(200 * time.Millisecond):
	}
	return e, l, m1, started
}

// The aggregate 2 s after the refutation verifies m1 at once; the probe passes, but m1
// stalls: the verification finds it bad, the confirm (the stall term alone) re-checks it
// 8 s later, still stalling: degraded.
func TestRXStallCueAfterPassingVerification(t *testing.T) {
	logs := rxCaptureFresh(t)
	e, l, m1, started := rxStallQuietLab(t)
	require.True(t, started, "the aggregate inside the quiet started no verification")
	st := e.member(m1)
	require.NotNil(t, st.confirm, "verified bad: the confirm pending")
	logs.wait(t, "fb: m1 failed for 2 targets, verified: 0/1 failed [120 ms, unanswered on t002.lab, t022.lab], control m2 80 ms: degraded if still failing in 10s")
	l.steps(10)
	e.confirm()
	require.NotNil(t, e.member(m1).confirm, "the stall term alone: re-checked first")
	l.steps(8)
	e.confirm()
	assert.Equal(t, rxDegraded, e.member(m1).state)
}

// Negative: inside the quiet, a cue while only one target is unanswered verifies nothing
// (the quiet holds against what the refutation weighed).
func TestRXStallQuietHoldsWithoutStall(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	l := newRXStallLab(t, e, "m1")
	e.pr.set("m1", 120, "m2", 80)
	l.open("m1", "t002.lab", "t022.lab")
	l.step()
	l.request("t002.lab")
	l.steps(5)
	e.cue(m1, nil)
	require.False(t, e.member(m1).refutedAt.IsZero())
	l.steps(2)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 1)
	e.noVerify(m1)
}

// Negative: a refutation that saw the member stalling (here: no later member to compare
// m2 with) holds its quiet while it stalls on.
func TestRXStallQuietHoldsWhenRefutedStalling(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	l := newRXStallLab(t, e)
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 80, "m2", 120)
	l.open("m2", "t031.lab", "t032.lab")
	l.step()
	l.request("t031.lab", "t032.lab")
	l.steps(5)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m2", Group: "fb"}), 2)
	e.cue(m2, nil)
	logs.wait(t, "fb: m2 test cue, verified 0/1 failed but no later member to compare with: no penalty")
	require.False(t, e.member(m2).refutedAt.IsZero())
	l.steps(2)
	e.noVerify(m2)
}

// Negative (the control guard, §2.4): a confirm refuted because its control stalls too
// weighed m1's stalls; m1 stalling on does not end that quiet (else every cue would verify
// it again, and the guard decide the same again).
func TestRXStallQuietHoldsAfterControlStalled(t *testing.T) {
	e, m1, _, l := rxStallLabConfirm(t, func(l *rxStallLab) { l.steps(3) })
	require.NotNil(t, e.member(m1).confirm)
	l.request("t031.lab", "t032.lab")
	l.steps(8)
	e.confirm()
	st := e.member(m1)
	require.NotEqual(t, rxDegraded, st.state)
	require.False(t, st.refutedAt.IsZero(), "refuted: the control stalls")
	l.steps(2)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 2, "m1 stalls on")
	e.noVerify(m1)
}
