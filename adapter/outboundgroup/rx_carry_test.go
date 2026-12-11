package outboundgroup

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxReload is a sequence of configurations of one fallback group "fb" under one virtual
// clock and one probe script; reload builds the next generation (new node objects of
// the same names, a new group) and installs it through the tunnel, as a reload does.
type rxReload struct {
	t   *testing.T
	clk *rxClock
	pr  *rxProbeScript
	cur *rxDegEnv
}

func newRXReload(t *testing.T) *rxReload {
	saved, savedProviders := tunnel.Proxies(), tunnel.Providers()
	t.Cleanup(func() { tunnel.UpdateProxies(saved, savedProviders) })
	// no "fb" of an earlier test to hand over from
	tunnel.UpdateProxies(map[string]C.Proxy{}, map[string]P.ProxyProvider{})
	return &rxReload{t: t, clk: newRXClock(), pr: newRXProbeScript()}
}

// gen builds a group on members, under the shared clock and probes, without installing it.
func (r *rxReload) gen(opt FallbackOption, members ...C.Proxy) *rxDegEnv {
	e := newRXDeg(r.t, opt, members...)
	e.clk, e.pr = r.clk, r.pr
	e.s.now, e.s.probe = r.clk.Now, r.pr.probe
	return e
}

// install makes e the tunnel's "fb" (the previous one is retired and hands over).
func (r *rxReload) install(e *rxDegEnv) *rxDegEnv {
	tunnel.UpdateProxies(map[string]C.Proxy{"fb": adapter.NewProxy(e.f)}, map[string]P.ProxyProvider{})
	r.cur = e
	return e
}

// rxLabMembers3 are new node objects of the lab's three member names.
func rxLabMembers3() []C.Proxy {
	return []C.Proxy{rxLeaf("甲骨文", rxRefused, 100), rxLeaf("低倍率", rxRefused, 100), rxLeaf("优化", rxRefused, 100)}
}

// The lab case (config-reload-short): 甲骨文 is degraded, three reloads come during the
// outage. The new group must not take 甲骨文 back (no "using 甲骨文" while it is
// degraded), the group switches once down and once back, and 甲骨文 returns when it
// would have without the reloads.
func TestRXCarryReloadDuringOutage(t *testing.T) {
	run := func(t *testing.T, reloads map[time.Duration]bool) (time.Duration, *rxLogs, int) {
		r := newRXReload(t)
		logs := rxCaptureFresh(t)
		e := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
		start := r.clk.Now()
		at := func() time.Duration { return r.clk.Now().Sub(start) }
		assert.Equal(t, "甲骨文", e.f.findAliveProxy(false).Name())
		r.pr.set("甲骨文", 0, "低倍率", 300, "优化", 300)
		e.cue(e.f.GetProxies(false)[0], nil)
		require.Equal(t, rxDegraded, e.member(e.f.GetProxies(false)[0]).state)
		carried := 0
		for step := time.Duration(0); step < 10*time.Minute; step += 5 * time.Second {
			if step > 0 {
				r.clk.Add(5 * time.Second)
			}
			if at() == 180*time.Second { // the outage ends
				r.pr.set("甲骨文", 300)
			}
			if reloads[at()] {
				e = r.install(r.gen(rxDegOpt, rxLabMembers3()...))
				carried++
				assert.Equal(t, "低倍率", e.firstMember(), "at %v: the first connection after the reload", at())
			}
			p := e.f.findAliveProxy(false) // traffic
			m := e.member(e.f.GetProxies(false)[0])
			if m.state == rxDegraded {
				assert.NotEqual(t, "甲骨文", p.Name(), "at %v: 甲骨文 is degraded", at())
			}
			if at()%(15*time.Second) == 0 {
				e.s.regressRound()
			}
			if m := e.member(e.f.GetProxies(false)[0]); m.state == rxGood {
				e.f.findAliveProxy(false)
				return m.recoveredAt.Sub(start), logs, carried
			}
		}
		t.Fatal("甲骨文 never came back")
		return 0, nil, 0
	}
	noReload, _, _ := run(t, nil)
	back, logs, n := run(t, map[time.Duration]bool{35 * time.Second: true, 95 * time.Second: true, 155 * time.Second: true})
	t.Logf("甲骨文 back after %v without reloads, %v with %d reloads", noReload, back, n)
	assert.Equal(t, noReload, back, "the reloads do not delay the return")
	logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (back in 85s at the earliest)")
	logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (back in 25s at the earliest)")
	logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (hold over)")
	logs.wait(t, "fb: 低倍率 -> 甲骨文 (甲骨文 recovered)")
	logs.mu.Lock()
	all := strings.Join(logs.lines, "\n")
	logs.mu.Unlock()
	assert.Equal(t, 1, strings.Count(all, "fb: using 甲骨文"), "only the first configuration starts on 甲骨文")
	assert.Equal(t, 3, strings.Count(all, "fb: using 低倍率"), "every new configuration starts on 低倍率")
	assert.Equal(t, 2, strings.Count(all, " -> "), "one switch down, one back:\n%s", all)
	assert.Equal(t, 1, strings.Count(all, "fb: 甲骨文 degraded ("), "degraded once")
}

// The backoff level of a repeat offender survives a reload: its next degrade holds it
// longer, as without the reload.
func TestRXCarryBackoff(t *testing.T) {
	r := newRXReload(t)
	e := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	m := func() C.Proxy { return r.cur.f.GetProxies(false)[0] }
	r.pr.set("低倍率", 300)
	e.degradeNow(m(), "甲骨文")
	e.recoverNow(m(), 15*time.Second, "甲骨文")
	r.clk.Add(time.Minute)
	e.degradeNow(m(), "甲骨文")
	require.Equal(t, 1, e.member(m()).level)
	hold := e.member(m()).hold

	logs := rxCaptureFresh(t)
	e = r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (back in 300s at the earliest), backoff 1")
	st := e.member(m())
	assert.Equal(t, rxDegraded, st.state)
	assert.Equal(t, 1, st.level)
	assert.Equal(t, hold, st.hold)
	e.recoverNow(m(), 15*time.Second, "甲骨文")
	r.clk.Add(time.Minute)
	e = r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	e.degradeNow(m(), "甲骨文")
	assert.Equal(t, 2, e.member(m()).level, "returned and degraded again within the window: level 2")
}

// A regression streak goes on over a reload when the member's next round measures a
// node of the same name; otherwise it starts over.
func TestRXCarryStreak(t *testing.T) {
	member := func(nodes ...string) C.Proxy {
		var leaves []C.Proxy
		for i, n := range nodes {
			leaves = append(leaves, rxLeaf(n, rxRefused, uint16(100+10*i)))
		}
		_, m := rxInner(t, "甲骨文", leaves...)
		return m
	}
	for _, tc := range []struct {
		name   string
		nodes  []string
		rounds int
	}{
		{"the same node", []string{"甲-1", "甲-2"}, 3},
		{"the node renamed", []string{"甲-9", "甲-2"}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRXReload(t)
			e := r.install(r.gen(rxDegOpt, member("甲-1", "甲-2"), rxLeaf("低倍率", rxRefused, 100)))
			m := func() C.Proxy { return r.cur.f.GetProxies(false)[0] }
			r.pr.set("低倍率", 300)
			e.degradeNow(m(), "甲-1", "甲-2")
			r.clk.Add(3 * time.Minute) // past the hold: the streak alone decides
			r.pr.set("甲-1", 300, "甲-9", 300)
			e.round(15 * time.Second)
			e.round(15 * time.Second)
			require.Equal(t, 2, e.member(m()).regPasses)

			logs := rxCaptureFresh(t)
			e = r.install(r.gen(rxDegOpt, member(tc.nodes...), rxLeaf("低倍率", rxRefused, 100)))
			logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (hold over), regression 2/5 on 甲-1")
			n := 0
			for e.member(m()).state != rxGood {
				require.Less(t, n, 10)
				e.round(15 * time.Second)
				n++
			}
			assert.Equal(t, tc.rounds, n)
		})
	}
}

// Members by name: a renamed or removed member starts fresh (or is gone), the others
// keep their state; a member of a remote provider that is loaded only after the reload
// still adopts its state, unless that comes later than the carry's age limit.
func TestRXCarryMembersByName(t *testing.T) {
	t.Run("renamed and removed", func(t *testing.T) {
		r := newRXReload(t)
		a, b, c := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100), rxLeaf("c", rxRefused, 100)
		e := r.install(r.gen(rxDegOpt, a, b, c))
		r.pr.set("c", 300)
		e.degradeNow(a, "a")
		e.degradeNow(b, "b")
		a2, c2 := rxLeaf("a-renamed", rxRefused, 100), rxLeaf("c", rxRefused, 100)
		e = r.install(r.gen(rxDegOpt, a2, c2)) // a renamed, b removed
		assert.Equal(t, rxUnknown, e.member(a2).state, "renamed: fresh")
		assert.Equal(t, "a-renamed", e.firstMember())
		e.s.mu.Lock()
		_, bKept := e.s.inherited["b"]
		e.s.mu.Unlock()
		assert.True(t, bKept, "removed: never adopted (dropped at the age limit)")
	})
	t.Run("a provider loaded after the reload", func(t *testing.T) {
		r := newRXReload(t)
		a, b := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100)
		e := r.install(r.gen(rxDegOpt, a, b))
		r.pr.set("b", 300)
		e.degradeNow(a, "a")
		e = r.install(r.gen(rxDegOpt)) // no members yet
		e.s.mu.Lock()
		assert.True(t, e.s.anyDegradedLocked(), "the scheduler waits for the carried degrade")
		e.s.mu.Unlock()
		r.clk.Add(time.Minute)
		a2, b2 := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100)
		e.prov.set(a2, b2)
		assert.Equal(t, "b", e.firstMember(), "adopted when it appears")
		assert.Equal(t, rxDegraded, e.member(a2).state)
	})
	stale := func(t *testing.T) *rxDegEnv {
		r := newRXReload(t)
		a, b := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100)
		e := r.install(r.gen(rxDegOpt, a, b))
		r.pr.set("b", 300)
		e.degradeNow(a, "a")
		e = r.install(r.gen(rxDegOpt))
		r.clk.Add(rxCarryMaxAge(rxDefaultRecoverHold) + time.Second)
		return e
	}
	t.Run("loaded later than the age limit: stale, fresh", func(t *testing.T) {
		e := stale(t)
		a2, b2 := rxLeaf("a", rxRefused, 100), rxLeaf("b", rxRefused, 100)
		e.prov.set(a2, b2)
		assert.Equal(t, "a", e.firstMember())
		assert.NotEqual(t, rxDegraded, e.member(a2).state, "fresh")
		assert.Equal(t, 0, e.member(a2).level)
	})
	t.Run("stale: the scheduler no longer waits for it", func(t *testing.T) {
		e := stale(t)
		e.s.mu.Lock()
		assert.False(t, e.s.anyDegradedLocked())
		assert.Empty(t, e.s.inherited, "dropped")
		e.s.mu.Unlock()
	})
}

// Options: failover or degrade switched starts fresh; a changed recover-hold recomputes
// the hold of a carried degrade; a changed good-delay drops the carried streak.
func TestRXCarryOptions(t *testing.T) {
	degraded := func(t *testing.T) *rxReload {
		r := newRXReload(t)
		e := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
		r.pr.set("低倍率", 300)
		e.degradeNow(e.f.GetProxies(false)[0], "甲骨文")
		return r
	}
	t.Run("degrade off", func(t *testing.T) {
		r := degraded(t)
		logs := rxCaptureFresh(t)
		e := r.install(r.gen(FallbackOption{Failover: true}, rxLabMembers3()...))
		assert.Equal(t, "甲骨文", e.firstMember())
		logs.wait(t, "fb: state of the previous config not carried over: failover or degrade changed")
		assert.False(t, logs.has("state carried over from"))
	})
	t.Run("failover off", func(t *testing.T) {
		r := degraded(t)
		e := r.install(r.gen(FallbackOption{Degrade: true}, rxLabMembers3()...))
		assert.Equal(t, rxUnknown, e.member(e.f.GetProxies(false)[0]).state)
	})
	t.Run("rx off: nothing to hand over or to take", func(t *testing.T) {
		r := degraded(t)
		f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL}, FallbackOption{}, rxNode("COMPATIBLE"),
			[]P.ProxyProvider{&rxFakeProvider{proxies: rxLabMembers3(), version: 1}})
		require.NoError(t, err)
		require.Nil(t, f.rx.st)
		tunnel.UpdateProxies(map[string]C.Proxy{"fb": adapter.NewProxy(f)}, map[string]P.ProxyProvider{})
		assert.Equal(t, "甲骨文", f.findAliveProxy(false).Name())
		e := r.install(r.gen(rxDegOpt, rxLabMembers3()...)) // from a group without rx: fresh
		assert.Equal(t, "甲骨文", e.firstMember())
	})
	t.Run("recover-hold changed", func(t *testing.T) {
		r := degraded(t)
		e := r.install(r.gen(FallbackOption{Failover: true, Degrade: true, RecoverHold: 30}, rxLabMembers3()...))
		assert.Equal(t, 30*time.Second, e.member(e.f.GetProxies(false)[0]).hold)
	})
	t.Run("nothing notable to carry: no line", func(t *testing.T) {
		r := newRXReload(t)
		e := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
		e.f.findAliveProxy(false) // its test samples: the members Good
		require.Equal(t, rxGood, e.member(e.f.GetProxies(false)[0]).state)
		logs := rxCaptureFresh(t)
		e = r.install(r.gen(rxDegOpt, rxLabMembers3()...))
		assert.Equal(t, rxGood, e.member(e.f.GetProxies(false)[0]).state, "carried quietly")
		time.Sleep(20 * time.Millisecond)
		assert.False(t, logs.has("state carried over from"))
	})
}

// The widespread cooldown and the per-target avoidance are carried with their times.
func TestRXCarryCooldownAndAvoidance(t *testing.T) {
	r := newRXReload(t)
	e := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	e.cue(e.f.GetProxies(false)[0], nil) // every probe fails: widespread
	e.s.mu.Lock()
	until := e.s.coolUntil
	e.s.mu.Unlock()
	require.False(t, until.IsZero())
	e.s.mu.Lock()
	e.s.markAvoidLocked("x.example", "低倍率", r.clk.Now())
	e.s.markAvoidLocked("old.example", "低倍率", r.clk.Now().Add(-rxTargetTTL-time.Second))
	e.s.mu.Unlock()
	r.clk.Add(30 * time.Second)
	logs := rxCaptureFresh(t)
	e = r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	logs.wait(t, "fb: state carried over from the previous config: widespread cooldown (90s left); 1 per-target avoidance(s)")
	assert.True(t, e.s.cooling())
	e.s.mu.Lock()
	assert.Equal(t, until, e.s.coolUntil)
	e.s.mu.Unlock()
	assert.True(t, rxAvoided(e.s, e.f.GetProxies(false)[1], "x.example"))
	assert.False(t, rxAvoided(e.s, e.f.GetProxies(false)[1], "old.example"))
}

// The reload as /configs does it: the group parsed twice from the same mapping
// (ParseProxyGroup, as config.parseProxies) over new node objects, installed through
// the tunnel. The new group starts on the member the old one had degraded away from.
func TestRXCarryParsedReload(t *testing.T) {
	r := newRXReload(t)
	mapping := func() map[string]any {
		return map[string]any{"name": "fb", "type": "fallback", "proxies": []any{"甲骨文", "低倍率", "优化"},
			"url": rxTestURL, "interval": 60, "lazy": true, "failover": true, "degrade": true, "good-delay": 1000}
	}
	parse := func() *rxDegEnv {
		proxies := map[string]C.Proxy{"COMPATIBLE": rxNode("COMPATIBLE")}
		for _, p := range rxLabMembers3() {
			proxies[p.Name()] = p
		}
		g, err := ParseProxyGroup(mapping(), proxies, map[string]P.ProxyProvider{}, []string{"甲骨文", "低倍率", "优化"}, nil)
		require.NoError(t, err)
		f := g.(*Fallback)
		s := f.rx.st
		require.NotNil(t, s)
		e := &rxDegEnv{t: t, f: f, s: s, pr: r.pr, clk: r.clk, done: make(chan struct{}, 8)}
		s.timing, s.noScheduler, s.now, s.probe = rxFast, true, r.clk.Now, r.pr.probe
		s.verifyDone = func() { e.done <- struct{}{} }
		s.after = func(time.Duration, func()) func() { return func() {} } // the parsed defaults, confirm on the virtual clock
		t.Cleanup(func() { f.RXRetire(); s.wg.Wait() })
		return e
	}
	e := r.install(parse())
	r.pr.set("甲骨文", 0, "低倍率", 300)
	e.cue(e.f.GetProxies(false)[0], nil)
	require.NotEqual(t, rxDegraded, e.member(e.f.GetProxies(false)[0]).state, "the confirm gate")
	e.confirm()
	require.Equal(t, rxDegraded, e.member(e.f.GetProxies(false)[0]).state)
	logs := rxCaptureFresh(t)
	e = r.install(parse())
	// bad for the 10 s from the cue to the confirm: hold max(2 x 10 s, 20 s)
	logs.wait(t, "fb: state carried over from the previous config: 甲骨文 degraded (back in 20s at the earliest)")
	assert.Equal(t, "低倍率", e.f.findAliveProxy(false).Name())
	assert.Equal(t, "低倍率", e.firstMember())
	assert.False(t, logs.has("fb: using 甲骨文"))
}

// rxCaptureFresh is rxCaptureLogs without the lines of earlier tests still on their way
// (the log is delivered asynchronously, in order): it waits for a mark of its own.
func rxCaptureFresh(t *testing.T) *rxLogs {
	l := rxCaptureLogs(t)
	mark := fmt.Sprintf("[SmartLite] fb: -- capture %d --", time.Now().UnixNano())
	log.Debugln("%s", mark)
	l.wait(t, mark)
	l.mu.Lock()
	for i, line := range l.lines {
		if strings.Contains(line, mark) {
			l.lines = append([]string(nil), l.lines[i+1:]...)
			break
		}
	}
	l.mu.Unlock()
	return l
}
