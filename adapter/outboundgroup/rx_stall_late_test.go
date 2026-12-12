package outboundgroup

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Codex rx8k review: a stall-only verdict goes through the confirm even when a one-target
// relay cue made the first evidence older than the confirm gate.
func TestRXStallLateVerificationStillNeedsConfirm(t *testing.T) {
	for _, stalledControl := range []bool{false, true} {
		name := "passing control"
		if stalledControl {
			name = "stalled control"
		}
		t.Run(name, func(t *testing.T) {
			m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
			e := newRXDeg(t, rxDegOpt, m1, m2).gate()
			l := newRXStallLab(t, e, "m1")
			e.pr.set("m1", 120, "m2", 80)

			if stalledControl {
				// Both targets still hang, but their events do not share the aggregate window.
				l.open("m2", "other-a.lab", "other-b.lab")
				l.step()
				l.request("other-a.lab")
				l.steps(31)
				l.request("other-b.lab")
			}
			e.s.memberCue(m1, "old.lab", m2)
			l.steps(11)
			l.open("m1", "a.lab", "b.lab")
			l.step()
			l.request("a.lab", "b.lab")
			l.deliverAll(t)
			e.waitVerify()
			if stalledControl {
				require.Len(t, e.s.stalling(m2), 2)
			}

			st := e.member(m1)
			require.NotEqual(t, rxDegraded, st.state, "with a passing member probe, stall evidence must go through confirm")
			if !stalledControl {
				require.NotNil(t, st.confirm, "must confirm stall-only evidence even after the initial gate elapsed")
			}
		})
	}
}
