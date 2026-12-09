package outboundgroup

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rxTestURL = "https://www.gstatic.com/generate_204"

// rxFakeProxy implements the parts of C.Proxy the url-test selection reads; the
// embedded nil interface panics on anything else.
type rxFakeProxy struct {
	C.ProxyAdapter
	name string

	mu      sync.Mutex
	history []C.DelayHistory // oldest first, Delay 0 = failed
	alive   bool

	testDelay uint16 // result of URLTest; 0 = fail
	tests     int
	testCtx   context.Context
	block     bool   // URLTest waits for ctx.Done()
	onProbe   func() // runs inside the fake probe, before it answers
}

func (p *rxFakeProxy) Name() string                   { return p.name }
func (p *rxFakeProxy) Adapter() C.ProxyAdapter        { return p }
func (p *rxFakeProxy) Type() C.AdapterType            { return C.Vless }
func (p *rxFakeProxy) DelayHistory() []C.DelayHistory { return p.copyHistory() }

func (p *rxFakeProxy) copyHistory() []C.DelayHistory {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]C.DelayHistory(nil), p.history...)
}

func (p *rxFakeProxy) AliveForTestUrl(url string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.alive
}

func (p *rxFakeProxy) LastDelayForTestUrl(url string) uint16 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.alive || len(p.history) == 0 || p.history[len(p.history)-1].Delay == 0 {
		return 0xffff
	}
	return p.history[len(p.history)-1].Delay
}

func (p *rxFakeProxy) ExtraDelayHistories() map[string]C.ProxyState {
	return map[string]C.ProxyState{rxTestURL: {Alive: p.AliveForTestUrl(rxTestURL), History: p.copyHistory()}}
}

func (p *rxFakeProxy) add(delay uint16) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.history = append(p.history, C.DelayHistory{Time: time.Now(), Delay: delay})
	if len(p.history) > 10 {
		p.history = p.history[1:]
	}
	p.alive = delay != 0
}

func (p *rxFakeProxy) URLTest(ctx context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.mu.Lock()
	p.tests++
	p.testCtx = ctx
	block, delay := p.block, p.testDelay
	p.mu.Unlock()
	if block {
		<-ctx.Done()
		delay = 0
	}
	p.add(delay)
	if delay == 0 {
		return 0, errors.New("test failed")
	}
	return delay, nil
}

func rxNode(name string, delays ...uint16) *rxFakeProxy {
	p := &rxFakeProxy{name: name, alive: true}
	base := time.Now().Add(-time.Duration(len(delays)) * time.Minute)
	for i, d := range delays {
		p.history = append(p.history, C.DelayHistory{Time: base.Add(time.Duration(i) * time.Minute), Delay: d})
	}
	if len(delays) > 0 {
		p.alive = delays[len(delays)-1] != 0
	}
	return p
}

type rxFakeProvider struct {
	P.ProxyProvider
	mu      sync.Mutex
	proxies []C.Proxy
	version uint32
}

func (p *rxFakeProvider) Proxies() []C.Proxy {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]C.Proxy(nil), p.proxies...)
}
func (p *rxFakeProvider) Version() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.version
}
func (p *rxFakeProvider) set(proxies ...C.Proxy) {
	p.mu.Lock()
	p.proxies = proxies
	p.version++
	p.mu.Unlock()
}
func (p *rxFakeProvider) Touch()                     {}
func (p *rxFakeProvider) VehicleType() P.VehicleType { return P.Compatible }
func (p *rxFakeProvider) Name() string               { return "fake" }

func rxGroup(t *testing.T, opt URLTestOption, nodes ...*rxFakeProxy) *URLTest {
	t.Helper()
	proxies := make([]C.Proxy, len(nodes))
	for i, n := range nodes {
		proxies[i] = n
	}
	g, err := NewURLTest(GroupCommonOption{Name: "g", URL: rxTestURL, TestTimeout: 200},
		opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: proxies, version: 1}})
	require.NoError(t, err)
	return g
}

func TestRXDisabledByDefault(t *testing.T) {
	g := rxGroup(t, URLTestOption{Tolerance: 50}, rxNode("a", 100))
	assert.Nil(t, g.rx)
	g = rxGroup(t, URLTestOption{ScoreWindow: -3}, rxNode("a", 100))
	assert.Nil(t, g.rx)
}

// With only recheck on (no score window), selection must match upstream fast().
func TestRXSelectionMatchesUpstreamWithoutScoreWindow(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 2000; iter++ {
		n := 1 + rng.Intn(6)
		mk := func() []*rxFakeProxy {
			r := rand.New(rand.NewSource(int64(iter)))
			nodes := make([]*rxFakeProxy, n)
			for i := range nodes {
				var delays []uint16
				for k := 0; k < 1+r.Intn(10); k++ {
					d := uint16(0)
					if r.Intn(4) != 0 {
						d = uint16(1 + r.Intn(400))
					}
					delays = append(delays, d)
				}
				nodes[i] = rxNode(string(rune('a'+i)), delays...)
			}
			return nodes
		}
		tol := uint16(rng.Intn(80))
		up := rxGroup(t, URLTestOption{Tolerance: tol}, mk()...)
		rx := rxGroup(t, URLTestOption{Tolerance: tol, Recheck: true}, mk()...)
		// two rounds so the tolerance path (existing fastNode) is compared too
		for round := 0; round < 2; round++ {
			a, b := up.fast(false).Name(), rx.fast(false).Name()
			if !assert.Equal(t, a, b, "iter %d round %d", iter, round) {
				return
			}
			// upstream quirk: its fastNotExist scan skips member 0, so a current node in
			// first place never gets tolerance; rx applies tolerance to every member
			if a == "a" {
				break
			}
			up.fastSingle.Reset()
			rx.fastSingle.Reset()
		}
	}
}

func TestRXScorePrefersStableNode(t *testing.T) {
	flaky := rxNode("flaky", 0, 0, 900, 0, 60)                    // lucky last sample
	stable := rxNode("stable", 120, 118, 125, 121, 119, 122, 120) // no failures
	up := rxGroup(t, URLTestOption{Tolerance: 50}, flaky, stable)
	assert.Equal(t, "flaky", up.fast(false).Name())

	g := rxGroup(t, URLTestOption{Tolerance: 50, ScoreWindow: 10}, flaky, stable)
	assert.Equal(t, "stable", g.fast(false).Name())
	// median 480 (60, 900) + 3 failures * 1000
	assert.Equal(t, int64(480+3000), g.rx.score(flaky, rxTestURL))
	assert.Equal(t, int64(120), g.rx.score(stable, rxTestURL))
}

func TestRXScoreWindowLimitsHistory(t *testing.T) {
	r := newRXURLTest(URLTestOption{ScoreWindow: 3, FailPenalty: 500}, 0)
	p := rxNode("p", 0, 0, 0, 100, 200, 300)
	assert.Equal(t, int64(200), r.score(p, rxTestURL))
	p.add(0)
	assert.Equal(t, int64(250+500), r.score(p, rxTestURL))
	assert.Equal(t, rxNoScore, r.score(rxNode("dead", 0, 0), rxTestURL))
}

func TestRXSwitchRules(t *testing.T) {
	a := rxNode("a", 100, 100, 100)
	b := rxNode("b", 80, 80, 80)
	g := rxGroup(t, URLTestOption{Tolerance: 50, ScoreWindow: 10}, a, b)
	assert.Equal(t, "b", g.fast(false).Name())

	// a gets better but within tolerance: stay on b
	for i := 0; i < 5; i++ {
		a.add(40)
	}
	g.fastSingle.Reset()
	assert.Equal(t, "b", g.fast(false).Name())

	// b's last test fails: leave at once
	b.add(0)
	g.fastSingle.Reset()
	assert.Equal(t, "a", g.fast(false).Name())
}

func TestRXAllDeadFallsBackToFirst(t *testing.T) {
	g := rxGroup(t, URLTestOption{ScoreWindow: 10}, rxNode("a", 0), rxNode("b", 0))
	assert.Equal(t, "a", g.fast(false).Name())
}

// rxProbe is the fake C.URLTestProbe: it uses the node's testDelay/block and, like the
// real probe, records nothing in the node's history.
func rxProbe(ctx context.Context, p C.Proxy) (uint16, bool) {
	n := p.(*rxFakeProxy)
	n.mu.Lock()
	n.tests++
	n.testCtx = ctx
	block, delay, hook := n.block, n.testDelay, n.onProbe
	n.mu.Unlock()
	if hook != nil {
		hook()
	}
	if block {
		<-ctx.Done()
		return 0, false
	}
	return delay, delay != 0
}

// rxRecheck runs the hook as Proxy.URLTest would after a test through attempted failed.
func rxRecheck(g *URLTest, ctx context.Context, attempted C.Proxy) (uint16, bool) {
	ctx, trace := C.WithURLTestTrace(ctx)
	if attempted != nil {
		trace.Record(g, attempted)
	}
	return g.RecheckURLTest(ctx, trace, rxProbe)
}

func TestRXFailPenaltyIsBounded(t *testing.T) {
	r := newRXURLTest(URLTestOption{ScoreWindow: 10, FailPenalty: 1 << 62}, 0)
	assert.Equal(t, int64(rxMaxFailPenalty), r.failPenalty)
	assert.Greater(t, r.score(rxNode("p", 0, 10), rxTestURL), r.score(rxNode("q", 10), rxTestURL))
}

// A node that is alive but has no sample for the group URL carries no score: like
// upstream, it does not displace the first member.
func TestRXMissingScoresBehaveLikeUpstream(t *testing.T) {
	for _, opt := range []URLTestOption{{Recheck: true}, {ScoreWindow: 10}} {
		a := rxNode("a", 0)
		b := &rxFakeProxy{name: "b", alive: true} // globally alive, untested at the URL
		up := rxGroup(t, URLTestOption{}, a, b)
		g := rxGroup(t, opt, a, b)
		assert.Equal(t, up.fast(false).Name(), g.fast(false).Name(), "%+v", opt)
	}
}

func TestRXRecheckSucceedsThroughAnotherNode(t *testing.T) {
	a := rxNode("a", 50, 50, 50)
	b := rxNode("b", 90, 90, 90)
	b.testDelay = 95
	g := rxGroup(t, URLTestOption{Tolerance: 50, ScoreWindow: 10, Recheck: true}, a, b)
	require.Equal(t, "a", g.fast(false).Name())

	delay, ok := rxRecheck(g, context.Background(), a)
	assert.True(t, ok)
	assert.Equal(t, uint16(95), delay)
	assert.Equal(t, 1, b.tests)
	assert.Equal(t, 0, a.tests)
	assert.Len(t, b.copyHistory(), 3, "the probe must not write the node's history")
	// real traffic follows: a stays out until it has a new sample of its own
	assert.Equal(t, "b", g.fast(false).Name())
	a.add(45)
	g.fastSingle.Reset()
	// a is back with a fresh sample, but within tolerance of b: b stays
	assert.Equal(t, "b", g.fast(false).Name())
}

// Codex finding: A=10, B=20, C=30; A fails, B passes the recheck. Traffic must stay on the
// verified B, not move to C on C's older sample.
func TestRXRecheckCommitsTheVerifiedNode(t *testing.T) {
	a, b, c := rxNode("a", 10), rxNode("b", 20), rxNode("c", 30)
	b.testDelay = 100
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b, c) // tolerance 0
	require.Equal(t, "a", g.fast(false).Name())
	_, ok := rxRecheck(g, context.Background(), a)
	require.True(t, ok)
	b.add(100) // the provider then measures b slower than c's old sample
	g.fastSingle.Reset()
	assert.Equal(t, "b", g.fast(false).Name())

	// a fresh, better sample of c displaces the committed node
	time.Sleep(2 * time.Millisecond)
	c.add(25)
	g.fastSingle.Reset()
	assert.Equal(t, "c", g.fast(false).Name())
}

// Codex finding: the member that failed is the one the test dialed, not whatever fast()
// returns by the time the hook runs.
func TestRXRecheckMarksTheAttemptedMember(t *testing.T) {
	a, b := rxNode("a", 10), rxNode("b", 20)
	b.testDelay = 20
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	a.add(0) // the provider marks a dead meanwhile; fast() would now return b
	g.fastSingle.Reset()
	require.Equal(t, "b", g.fast(false).Name())

	_, ok := rxRecheck(g, context.Background(), a)
	assert.True(t, ok)
	assert.Equal(t, 1, b.tests)
	assert.Equal(t, "b", g.fast(false).Name())
	g.rx.mu.Lock()
	_, bSuspect := g.rx.suspect[b]
	_, aSuspect := g.rx.suspect[a]
	g.rx.mu.Unlock()
	assert.False(t, bSuspect)
	assert.True(t, aSuspect)
}

func TestRXRecheckSkipsWithoutAnAttempt(t *testing.T) {
	a, b := rxNode("a", 10), rxNode("b", 20)
	b.testDelay = 20
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	_, ok := rxRecheck(g, context.Background(), nil) // e.g. a malformed URL
	assert.False(t, ok)
	assert.Equal(t, 0, b.tests)
	g.rx.mu.Lock()
	assert.Empty(t, g.rx.suspect)
	g.rx.mu.Unlock()
}

func TestRXRecheckFailsWhenEveryNodeFails(t *testing.T) {
	a := rxNode("a", 50)
	b := rxNode("b", 90) // testDelay 0: fails
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	_, ok := rxRecheck(g, context.Background(), a)
	assert.False(t, ok)
	assert.Equal(t, 1, b.tests)

	// no other alive node at all
	c := rxNode("c", 50)
	d := rxNode("d", 0)
	g = rxGroup(t, URLTestOption{Recheck: true}, c, d)
	_, ok = rxRecheck(g, context.Background(), c)
	assert.False(t, ok)
	assert.Equal(t, 0, d.tests)
}

func TestRXRecheckPinRules(t *testing.T) {
	a, b := rxNode("a", 50), rxNode("b", 90)
	b.testDelay = 90

	g := rxGroup(t, URLTestOption{ScoreWindow: 10}, a, b) // recheck off
	_, ok := rxRecheck(g, context.Background(), a)
	assert.False(t, ok)

	// the pinned member failed: keep upstream pin semantics
	g = rxGroup(t, URLTestOption{Recheck: true}, a, b)
	require.NoError(t, g.Set("a"))
	_, ok = rxRecheck(g, context.Background(), a)
	assert.False(t, ok)
	assert.Equal(t, 0, b.tests)

	// a stale pin to a member that is gone does not disable recheck
	g = rxGroup(t, URLTestOption{Recheck: true}, a, b)
	g.selected = "ghost"
	_, ok = rxRecheck(g, context.Background(), a)
	assert.True(t, ok)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	g = rxGroup(t, URLTestOption{Recheck: true}, a, b)
	_, ok = rxRecheck(g, canceled, a)
	assert.False(t, ok)
}

func TestRXRecheckBudget(t *testing.T) {
	a, b := rxNode("a", 50), rxNode("b", 90)
	b.block = true
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b) // TestTimeout 200 ms

	// the budget is the caller's own timeout, measured from the start of its test
	parent, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	ctx, trace := C.WithURLTestTrace(parent)
	trace.Record(g, a)
	<-parent.Done() // the first attempt used the whole deadline
	start := time.Now()
	_, ok := g.RecheckURLTest(ctx, trace, rxProbe)
	assert.False(t, ok)
	took := time.Since(start)
	assert.GreaterOrEqual(t, took, 60*time.Millisecond)
	assert.Less(t, took, 180*time.Millisecond)

	// without a caller deadline the group's own timeout applies
	a2, b2 := rxNode("a", 50), rxNode("b", 90)
	b2.block = true
	g2 := rxGroup(t, URLTestOption{Recheck: true}, a2, b2)
	start = time.Now()
	_, ok = rxRecheck(g2, context.Background(), a2)
	assert.False(t, ok)
	assert.GreaterOrEqual(t, time.Since(start), 150*time.Millisecond)

	// a caller cancellation stops it
	a3, b3 := rxNode("a", 50), rxNode("b", 90)
	b3.block = true
	g3 := rxGroup(t, URLTestOption{Recheck: true}, a3, b3)
	cctx, ccancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); ccancel() }()
	start = time.Now()
	_, ok = rxRecheck(g3, cctx, a3)
	assert.False(t, ok)
	assert.Less(t, time.Since(start), 150*time.Millisecond)
}

// Selection and recheck running at once must not race (run with -race).
func TestRXConcurrentSelectionAndRecheck(t *testing.T) {
	nodes := []*rxFakeProxy{rxNode("a", 10), rxNode("b", 20), rxNode("c", 30)}
	for _, n := range nodes {
		n.testDelay = 40
	}
	g := rxGroup(t, URLTestOption{Recheck: true, ScoreWindow: 10}, nodes...)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for k := 0; k < 200; k++ {
				g.fastSingle.Reset()
				_ = g.fast(true)
			}
		}()
		go func(i int) {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				_, _ = rxRecheck(g, context.Background(), nodes[(i+k)%3])
				nodes[k%3].add(uint16(10 + k%7))
			}
		}(i)
	}
	wg.Wait()
}

func rxProvider(g *URLTest) *rxFakeProvider { return g.providers[0].(*rxFakeProvider) }

func rxIsSuspect(g *URLTest, p C.Proxy) bool {
	g.rx.mu.Lock()
	defer g.rx.mu.Unlock()
	_, ok := g.rx.suspect[p]
	return ok
}

// Round 2: the verified node must still be usable when the success is published.
func TestRXRecheckRejectsANodeThatChangedDuringTheProbe(t *testing.T) {
	cases := map[string]func(g *URLTest, a, b, c *rxFakeProxy){
		"removed":  func(g *URLTest, a, b, c *rxFakeProxy) { rxProvider(g).set(a, c) },
		"replaced": func(g *URLTest, a, b, c *rxFakeProxy) { rxProvider(g).set(a, rxNode("b", 0), c) },
		"dead":     func(g *URLTest, a, b, c *rxFakeProxy) { b.add(0) },
		"pinned":   func(g *URLTest, a, b, c *rxFakeProxy) { g.selected = "c" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			a, b, c := rxNode("a", 10), rxNode("b", 20), rxNode("c", 30)
			b.testDelay = 20
			g := rxGroup(t, URLTestOption{Recheck: true}, a, b, c)
			b.onProbe = func() { change(g, a, b, c) }
			_, ok := rxRecheck(g, context.Background(), a)
			assert.False(t, ok)
			g.rx.mu.Lock()
			assert.Nil(t, g.rx.committed)
			g.rx.mu.Unlock()
		})
	}
}

func TestRXRecheckSkipsWhenTheCallerGaveNoTime(t *testing.T) {
	a, b := rxNode("a", 10), rxNode("b", 20)
	b.testDelay = 20
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancel()
	ctx, trace := C.WithURLTestTrace(parent) // trace starts after the deadline
	trace.Record(g, a)
	_, ok := g.RecheckURLTest(ctx, trace, rxProbe)
	assert.False(t, ok)
	assert.Equal(t, 0, b.tests)
}

// Round 2: a stale better-scoring node must not shield the committed node from a fresh one.
func TestRXCommittedNodeYieldsToFreshEvidenceOnly(t *testing.T) {
	a3, b3, c3, d3 := rxNode("a", 10), rxNode("b", 100), rxNode("c", 30), rxNode("d", 200)
	g3 := rxGroup(t, URLTestOption{Recheck: true}, a3, b3, c3, d3)
	g3.rx.mu.Lock()
	g3.rx.committed, g3.rx.committedAt = b3, time.Now()
	g3.rx.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	assert.Equal(t, "b", g3.fast(false).Name(), "stale c (30) does not displace committed b (100)")
	d3.add(40) // fresh d
	g3.fastSingle.Reset()
	assert.Equal(t, "d", g3.fast(false).Name(), "fresh d (40) displaces b even though stale c scores better")
}

// Round 2: a failed recheck candidate is quarantined like the failed member.
func TestRXFailedRecheckCandidateIsQuarantined(t *testing.T) {
	a, b, c := rxNode("a", 10), rxNode("b", 20), rxNode("c", 30)
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b, c) // b's probe fails
	require.Equal(t, "a", g.fast(false).Name())
	_, ok := rxRecheck(g, context.Background(), a)
	require.False(t, ok)
	assert.True(t, rxIsSuspect(g, a))
	assert.True(t, rxIsSuspect(g, b))
	assert.Equal(t, "c", g.fast(false).Name())
}

func TestRXSuspectsOfRemovedMembersAreDropped(t *testing.T) {
	a, b := rxNode("a", 10), rxNode("b", 20)
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	_, _ = rxRecheck(g, context.Background(), a)
	require.True(t, rxIsSuspect(g, a))
	rxProvider(g).set(rxNode("a", 10), b) // provider refresh replaces a
	g.fastSingle.Reset()
	_ = g.fast(false)
	assert.False(t, rxIsSuspect(g, a))
}

// Round 2: the pin branch runs under the rx lock too (run with -race).
func TestRXConcurrentPinAndRecheck(t *testing.T) {
	a, b, c := rxNode("a", 10), rxNode("b", 0), rxNode("c", 30)
	c.testDelay = 30
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b, c)
	g.selected = "b" // pinned b is dead, so automatic selection runs
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			for k := 0; k < 200; k++ {
				g.fastSingle.Reset()
				_ = g.fast(true)
			}
		}()
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				_, _ = rxRecheck(g, context.Background(), a)
			}
		}()
		go func() {
			defer wg.Done()
			for k := 0; k < 100; k++ {
				b.add(uint16(k % 2 * 25)) // the pinned member flaps
			}
		}()
	}
	wg.Wait()
}

// Before any sample exists upstream takes member 0; a member 0 that was just proven bad
// by real traffic is skipped (seen live: escalation right after start did not move the group).
func TestRXNoSampleSkipsSuspectMemberZero(t *testing.T) {
	a := &rxFakeProxy{name: "a", alive: true}
	b := &rxFakeProxy{name: "b", alive: true}
	g := rxGroup(t, URLTestOption{ScoreWindow: 10}, a, b)
	assert.Equal(t, "a", g.fast(false).Name())
	g.rx.mu.Lock()
	g.rx.suspect[C.Proxy(a)] = time.Now()
	g.rx.mu.Unlock()
	g.fastSingle.Reset()
	assert.Equal(t, "b", g.fast(false).Name())
}
