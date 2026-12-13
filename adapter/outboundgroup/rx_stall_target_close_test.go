package outboundgroup

import (
	"testing"

	"github.com/metacubex/mihomo/component/rxstall"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8l (real 12-12 23:44): a relay's proof against member M for target T (memberProof)
// closes M's connections to T unanswered right now - two YouTube API connections hung
// 2m10s on a member avoided for their target, until the member's degrade. Not M's
// connections to another target, not an idle one, not another member's to T; not in a
// widespread cooldown, when nobody is blamed.
func rxStallLabTarget(t *testing.T) (*rxDegEnv, func() []string) {
	t.Helper()
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	l := newRXStallLab(t, e) // no aggregate delivered
	closed := l.closer(t)
	l.open("m1", "a.t011.lab", "b.t011.lab", "t012.lab")
	l.open("m2", "c.t011.lab")
	l.step()
	l.request("a.t011.lab", "t012.lab", "c.t011.lab")
	l.steps(6)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 2)
	return e, closed
}

func TestRXStallMemberProofClosesTarget(t *testing.T) {
	e, closed := rxStallLabTarget(t)
	m1, m2 := e.f.GetProxies(false)[0], e.f.GetProxies(false)[1]
	logs := rxCaptureFresh(t)
	e.s.memberProof(m1, "t011.lab", "", m2)
	assert.True(t, rxAvoided(e.s, m1, "t011.lab"))
	assert.Equal(t, []string{"a.t011.lab"}, closed(),
		"not t012.lab (another target), not the idle b.t011.lab, not m2's c.t011.lab")
	logs.wait(t, "[SmartLite] fb: closed 1 unanswered connection(s) through m1 to t011.lab")
	e.s.memberProof(m1, "t011.lab", "", m2)
	assert.Len(t, closed(), 1, "closed once")
}

func TestRXStallMemberProofCoolingClosesNothing(t *testing.T) {
	e, closed := rxStallLabTarget(t)
	m1, m2 := e.f.GetProxies(false)[0], e.f.GetProxies(false)[1]
	now := e.s.now()
	e.s.mu.Lock()
	e.s.coolStartLocked(now)
	e.s.coolUntil = now.Add(e.s.cooldown)
	e.s.mu.Unlock()
	e.s.memberProof(m1, "t011.lab", "", m2)
	assert.False(t, rxAvoided(e.s, m1, "t011.lab"))
	assert.Empty(t, closed())
}
