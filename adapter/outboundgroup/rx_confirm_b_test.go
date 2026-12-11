package outboundgroup

import (
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §16: one probe passing at the confirm is no transient while the member's own evidence
// says otherwise: its url-test's current node fails its regular tests, or connections
// proved it bad for targets while the confirm waited.

// rxInnerConfirm: member m1 (url-test of l1, l2) found bad with m2 as control, then
// confirmed with l1 passing (a transient by the probes alone; a node that failed its
// last test is no candidate, so the paths may be l1 alone).
func rxInnerConfirm(t *testing.T, l1, l2 *rxNode2) (*rxDegEnv, *URLTest, C.Proxy, *rxLogs) {
	t.Helper()
	inner, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 0, "l2", 0, "m2", 80)
	e.s.memberProof(m1, "a.example", "", m2)
	e.cue(m1, nil)
	require.NotNil(t, e.member(m1).confirm)
	e.pr.reset()
	e.pr.set("l1", 120, "l2", 0, "m2", 80)
	e.confirm()
	return e, inner, m1, logs
}

func TestRXConfirmNotTransientNodeFailing(t *testing.T) {
	// both nodes failed their last regular test: the url-test stays on l1
	l1, l2 := rxLeaf("l1", rxRefused, 100, 0), rxLeaf("l2", rxRefused, 200, 0)
	e, inner, m1, logs := rxInnerConfirm(t, l1, l2)
	require.Equal(t, "l1", inner.rxFirstLeaf().Name())
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.NotEqual(t, rxGood, st.state, "not cleared")
	assert.False(t, st.verifying)
	assert.Nil(t, st.confirm)
	assert.False(t, st.badSince.IsZero(), "the episode goes on")
	assert.True(t, st.refutedAt.IsZero(), "no quiet: the next evidence verifies again")
	assert.True(t, rxAvoided(e.s, m1, "a.example"), "the avoidance is kept")
	logs.wait(t, "fb: m1 passing again [120 ms] but its node l1 failed its last test: not degraded, not a transient (test cue)")
	assert.False(t, logs.has("m1 transient"))
}

// Negative: the url-test's current node passes its regular tests (the failing one is
// not its choice): a transient as before.
func TestRXConfirmTransientNodePassing(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200, 0)
	e, inner, m1, logs := rxInnerConfirm(t, l1, l2)
	require.Equal(t, "l1", inner.rxFirstLeaf().Name())
	st := e.member(m1)
	assert.Equal(t, rxGood, st.state)
	assert.True(t, st.badSince.IsZero())
	assert.False(t, rxAvoided(e.s, m1, "a.example"), "the blip's avoidance is taken back")
	logs.wait(t, "fb: m1 transient, not degraded")
}

func TestRXConfirmNotTransientProofsMeanwhile(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	e.s.memberProof(m1, "a.example", "", m2) // the evidence before the verification
	e.cue(m1, nil)
	require.NotNil(t, e.member(m1).confirm)
	e.clk.Add(3 * time.Second)
	e.s.memberProof(m1, "b.example", "", m2) // a connection proves it bad while the confirm waits
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.NotEqual(t, rxGood, st.state)
	assert.False(t, st.verifying)
	assert.True(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m1, "b.example"))
	logs.wait(t, "fb: m1 passing again [120 ms] but 1 target(s) proven bad since the verification: not degraded, not a transient (test cue)")
	assert.False(t, logs.has("m1 transient"))
}

// Negative: proofs only up to the verification (the evidence it judged) leave the
// transient as it was: TestRXConfirmTransient. A proof for another member meanwhile
// does not count either.
func TestRXConfirmTransientOtherProofs(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	e.s.memberProof(m1, "a.example", "", m2)
	e.cue(m1, nil)
	require.NotNil(t, e.member(m1).confirm)
	e.clk.Add(3 * time.Second)
	e.s.memberProof(m2, "b.example", "", m3)
	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	assert.Equal(t, rxGood, e.member(m1).state)
	assert.False(t, rxAvoided(e.s, m1, "a.example"))
	logs.wait(t, "fb: m1 transient, not degraded")
}
