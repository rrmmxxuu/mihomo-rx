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
	block     bool // URLTest waits for ctx.Done()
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
	proxies []C.Proxy
}

func (p *rxFakeProvider) Proxies() []C.Proxy         { return p.proxies }
func (p *rxFakeProvider) Version() uint32            { return 1 }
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
		opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: proxies}})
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

func TestRXRecheckSucceedsThroughAnotherNode(t *testing.T) {
	a := rxNode("a", 50, 50, 50)
	b := rxNode("b", 90, 90, 90)
	b.testDelay = 95
	g := rxGroup(t, URLTestOption{Tolerance: 50, ScoreWindow: 10, Recheck: true}, a, b)
	require.Equal(t, "a", g.fast(false).Name())

	delay, ok := g.RecheckURLTest(context.Background(), rxTestURL, nil)
	assert.True(t, ok)
	assert.Equal(t, uint16(95), delay)
	assert.Equal(t, 1, b.tests)
	assert.Equal(t, 0, a.tests)
	// real traffic follows: a stays out until it has a new sample of its own
	assert.Equal(t, "b", g.fast(false).Name())
	a.add(45)
	g.fastSingle.Reset()
	// a is back: median 50 vs b's 90, within tolerance 50, so b stays
	assert.Equal(t, "b", g.fast(false).Name())
}

func TestRXRecheckFailsWhenEveryNodeFails(t *testing.T) {
	a := rxNode("a", 50)
	b := rxNode("b", 90) // testDelay 0: fails
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b)
	_, ok := g.RecheckURLTest(context.Background(), rxTestURL, nil)
	assert.False(t, ok)
	assert.Equal(t, 1, b.tests)

	// no other alive node at all
	c := rxNode("c", 50)
	d := rxNode("d", 0)
	g = rxGroup(t, URLTestOption{Recheck: true}, c, d)
	_, ok = g.RecheckURLTest(context.Background(), rxTestURL, nil)
	assert.False(t, ok)
	assert.Equal(t, 0, d.tests)
}

func TestRXRecheckSkipsWhenDisabledPinnedOrNested(t *testing.T) {
	a, b := rxNode("a", 50), rxNode("b", 90)
	b.testDelay = 90

	g := rxGroup(t, URLTestOption{ScoreWindow: 10}, a, b) // recheck off
	_, ok := g.RecheckURLTest(context.Background(), rxTestURL, nil)
	assert.False(t, ok)

	g = rxGroup(t, URLTestOption{Recheck: true}, a, b)
	require.NoError(t, g.Set("a"))
	_, ok = g.RecheckURLTest(context.Background(), rxTestURL, nil)
	assert.False(t, ok)

	g = rxGroup(t, URLTestOption{Recheck: true}, a, b)
	nested := context.WithValue(context.Background(), rxRecheckKey{}, true)
	_, ok = g.RecheckURLTest(nested, rxTestURL, nil)
	assert.False(t, ok)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, ok = g.RecheckURLTest(canceled, rxTestURL, nil)
	assert.False(t, ok)
	assert.Equal(t, 0, b.tests)
}

func TestRXRecheckHasItsOwnBudgetButFollowsCancel(t *testing.T) {
	a, b := rxNode("a", 50), rxNode("b", 90)
	b.block = true
	g := rxGroup(t, URLTestOption{Recheck: true}, a, b) // TestTimeout 200 ms

	// an expired caller deadline does not cut the recheck short
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	start := time.Now()
	_, ok := g.RecheckURLTest(expired, rxTestURL, nil)
	assert.False(t, ok)
	assert.GreaterOrEqual(t, time.Since(start), 150*time.Millisecond)

	// a caller cancellation stops it
	b.block = true
	parent, cancelParent := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancelParent() }()
	start = time.Now()
	a.add(50) // clear a's suspect state so it is the one tested through again
	b.add(90) // revive b so it is the recheck candidate
	g.fastSingle.Reset()
	_, ok = g.RecheckURLTest(parent, rxTestURL, nil)
	assert.False(t, ok)
	assert.Less(t, time.Since(start), 150*time.Millisecond)
}
