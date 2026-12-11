package outboundgroup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §13 change 1: a verification that finds the member bad does not degrade it; the
// member stays suspect (new connections start at the next member) until the confirm
// rxDegradeConfirm after the first evidence.
func TestRXConfirmTransient(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	e.s.memberProof(m1, "a.example", "", m2) // the evidence: a proof, then the cue
	e.cue(m1, nil)
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state, "not degraded at the verification")
	assert.True(t, st.verifying, "suspect until the confirm")
	require.NotNil(t, st.confirm)
	assert.Equal(t, e.clk.Now().Add(rxDegradeConfirm), st.confirm.at)
	assert.Equal(t, "m2", e.firstMember(), "new connections start at the next member")
	logs.wait(t, "fb: m1 test cue, verified: 1/1 failed [failed], control m2 80 ms: degraded if still failing in 10s")

	e.pr.reset()
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	st = e.member(m1)
	assert.Equal(t, rxGood, st.state)
	assert.False(t, st.verifying)
	assert.Nil(t, st.confirm)
	assert.Zero(t, st.level)
	assert.True(t, st.badSince.IsZero())
	assert.Equal(t, []string{"m1"}, e.pr.callList(), "the same leaf again; no control when it passes")
	assert.Equal(t, "m1", e.firstMember(), "back at once")
	assert.Equal(t, "m1", e.f.Now())
	assert.False(t, rxAvoided(e.s, m1, "a.example"), "the blip's avoidance is taken back")
	logs.wait(t, "fb: m1 transient, not degraded (test cue; passing again 10s after the first evidence [120 ms]; 1 per-target avoidance(s) taken back)")
	assert.False(t, logs.has("fb: m1 degraded ("))
}

func TestRXConfirmStillFailing(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	_, m1 := rxInner(t, "m1", l1, l2)
	m2 := rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 0, "l2", 0, "m2", 80)
	e.cue(m1, nil)
	require.NotEqual(t, rxDegraded, e.member(m1).state)
	e.pr.reset()
	e.confirm()
	st := e.member(m1)
	require.Equal(t, rxDegraded, st.state)
	assert.False(t, st.verifying)
	assert.ElementsMatch(t, []string{"l1", "l2", "m2"}, e.pr.callList(), "the same leaves and the control, again")
	assert.Equal(t, 20*time.Second, e.s.holdLocked(&st), "bad 10 s: the minimum hold")
	assert.Equal(t, "m2", e.firstMember())
	logs.wait(t, "fb: m1 degraded (test cue, verified: 2/2 failed [failed, failed], control m2 80 ms; still failing 10s after the first evidence [failed, failed], control m2 80 ms), back in 20s at the earliest")
}

// The hard bypass: evidence already rxDegradeConfirm old at the verification degrades
// at once (the time observed is not waited for twice).
func TestRXConfirmBypass(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m1", 0, "m2", 80)
	e.s.memberCue(m1, "a.example", m2) // one service: no verification yet
	e.clk.Add(rxDegradeConfirm)
	e.cue(m1, nil)
	st := e.member(m1)
	assert.Equal(t, rxDegraded, st.state, "first evidence 10 s old: no confirm")
	assert.Nil(t, st.confirm)

	// proofs of an earlier, ended episode are no evidence of this one
	m3, m4 := rxLeaf("m3", rxRefused, 100), rxLeaf("m4", rxRefused, 100)
	e2 := newRXDeg(t, rxDegOpt, m3, m4).gate()
	e2.pr.set("m3", 0, "m4", 80)
	e2.s.memberProof(m3, "a.example", "", m4)
	e2.cue(m3, nil)
	e2.pr.set("m3", 100)
	e2.confirm() // transient
	require.Equal(t, rxGood, e2.member(m3).state)
	e2.clk.Add(20 * time.Second)
	e2.pr.set("m3", 0)
	e2.cue(m3, nil)
	st = e2.member(m3)
	assert.NotEqual(t, rxDegraded, st.state, "a new episode waits for its own confirm")
	assert.Equal(t, e2.clk.Now(), st.badSince)
}

// Negative: the confirm finds the member failing but no control passing (the problem
// is wider now): not degraded.
func TestRXConfirmControlFails(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	e.pr.set("m2", 0)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.False(t, st.verifying)
	assert.Nil(t, st.confirm)
	logs.wait(t, "fb: m1 test cue, confirm undecidable or no control passed (failed): not degraded")
}

// Negative: a confirm is not run before it is due, and a retired group runs none.
func TestRXConfirmNotEarly(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	e.pr.reset()
	e.clk.Add(rxDegradeConfirm - time.Second)
	e.s.confirmDue()
	e.s.regressRound()
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, e.pr.callList())
	assert.NotNil(t, e.member(m1).confirm)
	e.f.RXRetire()
	e.clk.Add(time.Hour)
	e.s.confirmDue()
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, e.pr.callList())
}

// §13 change 2: the hold is twice the bad time (20 s to recover-hold), a short outage
// needs 3 rounds at most 10 s apart, a long one recover-checks at recover-interval.
func TestRXHoldProportional(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	e.confirm()
	ms := func() *rxMember {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		return e.s.peekLocked(m1)
	}
	hold := func() time.Duration {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		return e.s.holdLocked(e.s.peekLocked(m1))
	}
	rounds := func() (int, time.Duration) {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		return e.s.roundsLocked(e.s.peekLocked(m1))
	}
	require.Equal(t, rxDegraded, ms().state)
	assert.Equal(t, 20*time.Second, hold())
	c, every := rounds()
	assert.Equal(t, 3, c)
	assert.Equal(t, 10*time.Second, every)

	e.round(10 * time.Second) // 20 s bad
	e.round(10 * time.Second) // 30 s bad
	assert.Equal(t, 60*time.Second, hold())
	e.pr.set("m1", 100)
	e.round(10 * time.Second)
	e.round(10 * time.Second)
	require.Equal(t, rxDegraded, ms().state, "2 rounds")
	e.round(10 * time.Second) // 3 rounds, 50 s after the degrade: the hold (60 s) not over
	require.Equal(t, rxDegraded, ms().state)
	e.round(10 * time.Second)
	assert.Equal(t, rxGood, ms().state)
	assert.Equal(t, 60*time.Second, ms().lastHold)

	// a long outage: recover-checks at recover-interval, the hold capped at recover-hold
	e.clk.Add(time.Hour)
	e.pr.set("m1", 0)
	e.cue(m1, nil)
	e.confirm()
	for i := 0; i < 6; i++ {
		e.round(10 * time.Second)
	}
	assert.Equal(t, 120*time.Second, hold())
	c, every = rounds()
	assert.Equal(t, 5, c)
	assert.Equal(t, 15*time.Second, every)
	// measured at its own interval: a round 5 s after the last does not probe it
	e.round(15 * time.Second)
	e.pr.reset()
	e.round(5 * time.Second)
	assert.Empty(t, e.pr.callList())
	e.round(10 * time.Second)
	assert.Equal(t, []string{"m1"}, e.pr.callList())
}

// The backoff counts a confirmed re-failure within twice the last hold; one later is a
// new outage at level 0, and a transient never counts.
func TestRXBackoffTwiceLastHold(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m2", 80)
	outage := func() {
		e.pr.set("m1", 0)
		e.cue(m1, nil)
		e.confirm()
		require.Equal(t, rxDegraded, e.member(m1).state)
	}
	back := func() {
		e.pr.set("m1", 100)
		for i := 0; i < 50 && e.member(m1).state != rxGood; i++ {
			e.round(5 * time.Second)
		}
		require.Equal(t, rxGood, e.member(m1).state)
	}
	outage()
	back()
	require.Equal(t, 20*time.Second, e.member(m1).lastHold)

	e.clk.Add(41 * time.Second) // more than twice the last hold: level 0
	outage()
	assert.Equal(t, 0, e.member(m1).level)
	back()

	// a blip in between is a transient: no backoff, the next outage is judged alone
	e.clk.Add(5 * time.Second)
	e.pr.set("m1", 0)
	e.cue(m1, nil)
	e.pr.set("m1", 100)
	e.confirm()
	require.Equal(t, rxGood, e.member(m1).state)
	assert.Equal(t, 0, e.member(m1).level)

	e.clk.Add(10 * time.Second) // 25 s after the return (hold 20 s): backs off
	outage()
	assert.Equal(t, 1, e.member(m1).level)
	assert.Equal(t, 300*time.Second, e.s.holdLocked(ptr(e.member(m1))), "level 1: the backoff's hold")
	c, every := e.s.roundsLocked(ptr(e.member(m1)))
	assert.Equal(t, 5, c)
	assert.Equal(t, 15*time.Second, every)
}

// Negative: the member proofs of an episode that ended in a return are no evidence of
// the next one (no bypass of its confirm, no longer bad time).
func TestRXConfirmAfterReturn(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.pr.set("m1", 0, "m2", 80)
	e.s.memberCue(m1, "a.example", m2)
	e.cue(m1, nil)
	e.confirm()
	require.Equal(t, rxDegraded, e.member(m1).state)
	e.pr.set("m1", 100)
	for i := 0; i < 10 && e.member(m1).state != rxGood; i++ {
		e.round(5 * time.Second)
	}
	require.Equal(t, rxGood, e.member(m1).state)
	require.Less(t, e.clk.Now().Sub(e.member(m1).degradedAt), 50*time.Second, "the proof is still in its 60 s window")
	e.clk.Add(time.Second)
	e.pr.set("m1", 0)
	e.cue(m1, nil)
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state, "the new episode waits for its confirm")
	assert.Equal(t, e.clk.Now(), st.badSince)
}

func ptr[T any](v T) *T { return &v }
