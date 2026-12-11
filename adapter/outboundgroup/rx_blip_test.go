package outboundgroup

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §13: the lab's blip and flap scenarios on the virtual clock. Three members as in the
// lab (A = 甲骨文, B = 低倍率, C = 优化), one client connection a second to a rotating
// site through the real relay, a regression tick every 5 s (the scheduler's), the
// production degrade (confirm gate, proportional hold, default recover options).

type rxScenario struct {
	down func(member string, at time.Duration) bool // at: from the start
	dur  time.Duration
}

type rxScenarioRun struct {
	failed   int
	conns    int
	using    []string // the group's choice each second
	logs     *rxLogs
	degrades map[string]int
	maxLevel map[string]int
	shakes   atomic.Int32 // target handshakes (§17)
}

// offA is how long the group was not on A in [from, to).
func (r *rxScenarioRun) offA(from, to time.Duration) time.Duration {
	n := 0
	for i := int(from / time.Second); i < int(to/time.Second) && i < len(r.using); i++ {
		if r.using[i] != "A" {
			n++
		}
	}
	return time.Duration(n) * time.Second
}

// on is how long the group used m in [from, to).
func (r *rxScenarioRun) on(m string, from, to time.Duration) time.Duration {
	n := 0
	for i := int(from / time.Second); i < int(to/time.Second) && i < len(r.using); i++ {
		if r.using[i] == m {
			n++
		}
	}
	return time.Duration(n) * time.Second
}

// backOnA is when the group is on A again at or after from (-1: never).
func (r *rxScenarioRun) backOnA(from time.Duration) time.Duration {
	for i := int(from / time.Second); i < len(r.using); i++ {
		if r.using[i] == "A" {
			return time.Duration(i) * time.Second
		}
	}
	return -1
}

func rxRunScenario(t *testing.T, sc rxScenario) *rxScenarioRun {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	clk := newRXClock()
	start := clk.Now()
	at := func() time.Duration { return clk.Now().Sub(start) }
	node := func(name string) *rxNode2 {
		return rxLeaf(name, func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
			if sc.down(name, at()) {
				return rxTo(hole)(ctx, m)
			}
			return rxTo(ok)(ctx, m)
		}, 100)
	}
	a, b, c := node("A"), node("B"), node("C")
	e := newRXDeg(t, rxDegOpt, a, b, c).gate()
	e.s.now = clk.Now
	e.s.probe = func(ctx context.Context, p C.Proxy, _ time.Duration) (uint16, error) {
		if sc.down(p.Name(), at()) {
			return 0, fmt.Errorf("%s: timeout", p.Name())
		}
		return 150, nil
	}
	e.s.verifyDone = nil
	run := &rxScenarioRun{logs: rxCaptureFresh(t), degrades: map[string]int{}, maxLevel: map[string]int{}}
	// the target handshake (§17) as the probe: a member is up or blackholed, wholly (the
	// harness's TLS server answers a canned ServerHello no crypto/tls client accepts)
	e.s.handshake = func(_ context.Context, p C.Proxy, _ string, _ time.Duration) error {
		run.shakes.Add(1)
		if sc.down(p.Name(), at()) {
			return fmt.Errorf("%s: timeout", p.Name())
		}
		return nil
	}

	sites := []string{"www.youtube.com", "github.com", "www.google.com", "x.com", "api.openai.com", "www.reddit.com", "claude.ai"}
	for i := 0; at() < sc.dur; i++ {
		if i%5 == 0 && i > 0 {
			e.s.regressRound()
		}
		failed := false
		conn, err := e.f.DialContext(context.Background(), rxMetaHost(t, sites[i%len(sites)]))
		if err != nil {
			failed = true
		} else {
			if _, err := rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, 2*time.Second); err != nil {
				failed = true
			}
			_ = conn.Close()
		}
		require.Eventually(t, func() bool {
			e.s.mu.Lock()
			defer e.s.mu.Unlock()
			for _, m := range e.s.members {
				if m.verifying && (m.confirm == nil || m.confirm.running) {
					return false
				}
			}
			return true
		}, 3*time.Second, time.Millisecond)
		e.s.mu.Lock()
		for name, m := range e.s.members {
			if m.level > run.maxLevel[name] {
				run.maxLevel[name] = m.level
			}
		}
		e.s.mu.Unlock()
		run.conns++
		if failed {
			run.failed++
		}
		run.using = append(run.using, e.f.Now())
		clk.Add(time.Second)
	}
	mark := fmt.Sprintf("[SmartLite] fb: -- end %d --", time.Now().UnixNano())
	log.Debugln("%s", mark)
	run.logs.wait(t, mark)
	for _, m := range []string{"A", "B", "C"} {
		run.degrades[m] = rxLogCount(run.logs, "fb: "+m+" degraded (")
	}
	return run
}

// rxBlips: members down for d, n times, every apart, the first at first.
func rxBlips(members string, first, d, every time.Duration, n int) func(string, time.Duration) bool {
	return func(m string, at time.Duration) bool {
		if !strings.Contains(members, m) {
			return false
		}
		for i := 0; i < n; i++ {
			s := first + time.Duration(i)*every
			if at >= s && at < s+d {
				return true
			}
		}
		return false
	}
}

func (r *rxScenarioRun) summary(t *testing.T, blips []time.Duration, d time.Duration) {
	var parts []string
	for _, s := range blips {
		parts = append(parts, fmt.Sprintf("blip at %v: off A %v (B %v, C %v), back on A %v after its end",
			s, r.offA(s, s+140*time.Second), r.on("B", s, s+140*time.Second), r.on("C", s, s+140*time.Second),
			r.backOnA(s+d)-(s+d)))
	}
	t.Logf("connections %d, failed %d, degrades %v, max backoff %v, target handshakes %d\n  %s",
		r.conns, r.failed, r.degrades, r.maxLevel, r.shakes.Load(), strings.Join(parts, "\n  "))
}

func rxBlipStarts(first, every time.Duration, n int) []time.Duration {
	var out []time.Duration
	for i := 0; i < n; i++ {
		out = append(out, first+time.Duration(i)*every)
	}
	return out
}

// blip-a-8s: A blackholed for 8 s, 4 times, 150 s apart. No degrade (each confirm finds
// A passing again), the group is back on A at the confirm, nothing fails.
func TestRXBlipA8s(t *testing.T) {
	starts := rxBlipStarts(13*time.Second, 150*time.Second, 4)
	r := rxRunScenario(t, rxScenario{down: rxBlips("A", 13*time.Second, 8*time.Second, 150*time.Second, 4), dur: 640 * time.Second})
	r.summary(t, starts, 8*time.Second)
	assert.Equal(t, 0, r.failed)
	assert.Equal(t, 0, r.degrades["A"], "an 8 s blip is not degraded")
	assert.Equal(t, 4, rxLogCount(r.logs, "fb: A transient, not degraded ("))
	for _, s := range starts {
		assert.LessOrEqual(t, r.offA(s, s+140*time.Second), 12*time.Second, "blip at %v", s)
	}
	assert.Equal(t, 0, r.maxLevel["A"])
}

// blip-ab-8s: A and B together. The group goes to C for the confirm and comes back.
func TestRXBlipAB8s(t *testing.T) {
	starts := rxBlipStarts(13*time.Second, 150*time.Second, 4)
	r := rxRunScenario(t, rxScenario{down: rxBlips("AB", 13*time.Second, 8*time.Second, 150*time.Second, 4), dur: 640 * time.Second})
	r.summary(t, starts, 8*time.Second)
	assert.Equal(t, 0, r.failed)
	assert.Equal(t, 0, r.degrades["A"])
	assert.Equal(t, 0, r.degrades["B"])
	for _, s := range starts {
		assert.LessOrEqual(t, r.offA(s, s+140*time.Second), 12*time.Second, "blip at %v", s)
		assert.LessOrEqual(t, r.on("C", s, s+140*time.Second), 12*time.Second, "blip at %v", s)
	}
}

// blip-a-20s: each blip outlasts the confirm and is degraded; A is back at most 50 s
// after the blip ends (hold twice the bad time, 3 rounds at 10 s), no backoff.
func TestRXBlipA20s(t *testing.T) {
	starts := rxBlipStarts(13*time.Second, 150*time.Second, 4)
	r := rxRunScenario(t, rxScenario{down: rxBlips("A", 13*time.Second, 20*time.Second, 150*time.Second, 4), dur: 640 * time.Second})
	r.summary(t, starts, 20*time.Second)
	assert.Equal(t, 0, r.failed)
	assert.Equal(t, 4, r.degrades["A"], "each 20 s blip passes the confirm")
	for _, s := range starts {
		back := r.backOnA(s + 20*time.Second)
		require.GreaterOrEqual(t, back, time.Duration(0), "blip at %v: A never back", s)
		assert.LessOrEqual(t, back-(s+20*time.Second), 50*time.Second, "blip at %v", s)
	}
	assert.Equal(t, 0, r.maxLevel["A"], "blips 150 s apart do not back off")
	assert.False(t, r.logs.has("backoff 1"))
}

// blip-ab-20s: A and B together; the time on C per blip is the same bound.
func TestRXBlipAB20s(t *testing.T) {
	starts := rxBlipStarts(13*time.Second, 150*time.Second, 4)
	r := rxRunScenario(t, rxScenario{down: rxBlips("AB", 13*time.Second, 20*time.Second, 150*time.Second, 4), dur: 640 * time.Second})
	r.summary(t, starts, 20*time.Second)
	assert.Equal(t, 0, r.failed)
	for _, s := range starts {
		back := r.backOnA(s + 20*time.Second)
		require.GreaterOrEqual(t, back, time.Duration(0), "blip at %v: A never back", s)
		assert.LessOrEqual(t, back-(s+20*time.Second), 50*time.Second, "blip at %v", s)
		assert.LessOrEqual(t, r.on("C", s, s+140*time.Second), 20*time.Second+50*time.Second, "blip at %v", s)
	}
	assert.Equal(t, 0, r.maxLevel["A"])
	assert.Equal(t, 0, r.maxLevel["B"])
}

// flap-path-a: A down and up for 30-90 s each (the lab's seed-free version of the
// pattern): it is degraded, returns in an up phase and fails again within twice its
// hold, so the backoff escalates.
func TestRXFlapPathA(t *testing.T) {
	phases := []time.Duration{45, 40, 60, 85, 50, 35, 70, 90, 40, 60, 80, 30} // down, up, ...
	down := func(m string, at time.Duration) bool {
		if m != "A" {
			return false
		}
		t0 := 10 * time.Second
		for i, p := range phases {
			d := p * time.Second
			if at >= t0 && at < t0+d {
				return i%2 == 0
			}
			t0 += d
		}
		return false
	}
	r := rxRunScenario(t, rxScenario{down: down, dur: 900 * time.Second})
	r.summary(t, nil, 0)
	t.Logf("A degrades %d, max backoff %d", r.degrades["A"], r.maxLevel["A"])
	assert.Equal(t, 0, r.failed)
	assert.GreaterOrEqual(t, r.maxLevel["A"], 1, "flapping backs off")
}
