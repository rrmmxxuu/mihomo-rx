package outboundgroup

import (
	"testing"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k (closing, §20, design §2.5): when member M of rx fallback F is degraded - at the
// degrade itself, whatever the cause - the live connections through (M, F) unanswered
// right now are closed, so that their applications retry (through the next member).
// Nothing else is closed: not on an avoidance or a verification alone, not on a
// transient or a refuted confirm, never another member's, an idle connection or one
// receiving data.

// closer makes the lab's connections the hub's to close: one is closed if open and its
// download count is still the sweep's (as tunnel/statistic's closer); it returns the
// IDs closed so far.
func (l *rxStallLab) closer(t *testing.T) func() []string {
	t.Cleanup(func() { rxstall.SetCloser(nil) })
	rxstall.SetCloser(func(id string, down int64) bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, c := range l.closed {
			if c == id {
				return false
			}
		}
		if c := l.conns[id]; c == nil || c.Down != down {
			return false
		}
		l.closed = append(l.closed, id)
		return true
	})
	return func() []string {
		l.mu.Lock()
		defer l.mu.Unlock()
		return append([]string(nil), l.closed...)
	}
}

// rxStallLabClose: m1 has connections unanswered on t011.lab and t012.lab (an aggregate,
// a verification with m1 failing and m2 passing), one receiving data (t021.lab), one
// idle (t023.lab); m2, the control, one unanswered (t031.lab: one target, no stalling
// control). With the gate, the confirm is pending when it returns.
func rxStallLabClose(t *testing.T, gate bool) (*rxDegEnv, *rxStallLab, C.Proxy, func() []string) {
	t.Helper()
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	if gate {
		e.gate()
	}
	l := newRXStallLab(t, e, "m1")
	closed := l.closer(t)
	e.pr.set("m1", 0, "m2", 80)
	l.open("m1", "t011.lab", "t012.lab", "t021.lab", "t023.lab")
	l.open("m2", "t031.lab")
	l.flowing = []string{"t021.lab"}
	l.step()
	l.request("t011.lab", "t012.lab", "t021.lab", "t031.lab")
	delivered := false
	for i := 0; i < 10 && !delivered; i++ {
		delivered = l.step()
	}
	require.True(t, delivered)
	e.waitVerify()
	return e, l, m1, closed
}

// The confirm degrades m1: exactly its two unanswered connections are closed, one line.
// Before, the avoidance and the verification (the confirm pending) closed nothing.
func TestRXStallDegradeClosesUnanswered(t *testing.T) {
	e, l, m1, closed := rxStallLabClose(t, true)
	require.NotNil(t, e.member(m1).confirm)
	assert.True(t, rxAvoided(e.s, m1, "t011.lab"))
	assert.Empty(t, closed(), "avoided and verified, not degraded: nothing closed")
	logs := rxCaptureFresh(t)
	l.steps(3)
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	require.NotNil(t, e.member(m1).confirm, "the stall term alone: re-checked first")
	assert.Empty(t, closed(), "not degraded yet: nothing closed")
	l.steps(8)
	e.confirm()
	require.Equal(t, rxDegraded, e.member(m1).state)
	assert.ElementsMatch(t, []string{"t011.lab", "t012.lab"}, closed(),
		"not m2's t031.lab, not t021.lab receiving data, not the idle t023.lab")
	logs.wait(t, "[SmartLite] fb: closed 2 unanswered connection(s) through m1 (t011.lab, t012.lab)")
	l.step()
	assert.Nil(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), "gone at the next sweep")
}

// Degraded at the verification (no gate): closed there.
func TestRXStallDegradeAtVerifyCloses(t *testing.T) {
	e, _, m1, closed := rxStallLabClose(t, false)
	require.Equal(t, rxDegraded, e.member(m1).state)
	assert.ElementsMatch(t, []string{"t011.lab", "t012.lab"}, closed())
}

// Whatever the cause: a degrade after a failed test (a cue, no stall evidence) closes
// m1's connections unanswered right now as well.
func TestRXStallDegradeOtherCauseCloses(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	l := newRXStallLab(t, e) // no aggregate delivered
	closed := l.closer(t)
	l.open("m1", "t011.lab", "t012.lab", "t013.lab")
	l.step()
	l.request("t011.lab", "t012.lab")
	l.steps(6)
	require.NotEqual(t, rxDegraded, e.member(m1).state, "not yet")
	assert.Empty(t, closed())
	e.pr.set("m1", 0, "m2", 80)
	e.s.cue(m1, "failed its test", nil)
	e.waitVerify()
	require.Equal(t, rxDegraded, e.member(m1).state)
	assert.ElementsMatch(t, []string{"t011.lab", "t012.lab"}, closed())
}

// Negative: confirms that do not degrade close nothing, though m1's connections still
// hang. Refuted: the control m2 has its own unanswered on two targets. Transient: one of
// m1's two answered late, one target left - no stalling, the probe passes.
func TestRXStallNoDegradeClosesNothing(t *testing.T) {
	e, l, m1, closed := rxStallLabClose(t, true)
	l.open("m2", "t032.lab")
	l.step()
	l.request("t032.lab")
	l.steps(5)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m2", Group: "fb"}), 2)
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	st := e.member(m1)
	require.NotEqual(t, rxDegraded, st.state)
	require.False(t, st.refutedAt.IsZero(), "refuted: no passing control")
	assert.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 2, "m1's still hang")
	assert.Empty(t, closed())

	e, l, m1, closed = rxStallLabClose(t, true)
	logs := rxCaptureFresh(t)
	l.answer("t012.lab")
	l.step()
	require.Equal(t, []string{"t011.lab"}, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}))
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	require.NotEqual(t, rxDegraded, e.member(m1).state)
	logs.wait(t, "fb: m1 transient, not degraded")
	assert.Empty(t, closed(), "t011.lab still unanswered: not closed")
}

// shadow (and off): the sampler publishes nothing and sets no closer - a degrade closes
// nothing and says nothing of it.
func TestRXStallShadowDegradeClosesNothing(t *testing.T) {
	rxstall.SetCloser(nil)
	rxstall.Publish(nil)
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	e.s.cue(m1, "failed its test", nil)
	e.waitVerify()
	require.Equal(t, rxDegraded, e.member(m1).state)
	logs.wait(t, "fb: m1 degraded")
	assert.False(t, logs.has("unanswered connection(s)"))
}

// The line lists five targets at most.
func TestRXStallClosedTargetsCapped(t *testing.T) {
	assert.Equal(t, "a.lab", rxCapList([]string{"a.lab"}, 5))
	assert.Equal(t, "a, b, c, d, e", rxCapList([]string{"a", "b", "c", "d", "e"}, 5))
	assert.Equal(t, "a, b, c, d, e, …", rxCapList([]string{"a", "b", "c", "d", "e", "f", "g"}, 5))
}
