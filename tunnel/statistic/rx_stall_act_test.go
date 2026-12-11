package statistic

import (
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStallMode(t *testing.T) {
	for in, want := range map[string]string{
		"": rxStallAct, "act": rxStallAct, "ACT": rxStallAct, "on": rxStallAct, "typo": rxStallAct,
		"shadow": rxStallShadow, " Shadow ": rxStallShadow, "off": rxStallOff, "OFF": rxStallOff,
	} {
		assert.Equal(t, want, rxStallParseMode(in), "%q", in)
	}
	t.Setenv("SMARTLITE_STALL", "shadow")
	assert.Equal(t, rxStallShadow, rxStallEnvMode())
}

// rxStallTwoDomains drives two connections through [node, fb] to two domains, a request
// on each left unanswered, through a sampler in mode; it returns the events delivered.
func rxStallTwoDomains(t *testing.T, mode string) ([]rxstall.Event, *stallLines) {
	var mu sync.Mutex
	var got []rxstall.Event
	rxstall.SetSink(func(e rxstall.Event) { mu.Lock(); got = append(got, e); mu.Unlock() })
	rxstall.Publish(nil)
	t.Cleanup(func() { rxstall.SetSink(nil); rxstall.Publish(nil) })
	m := stallManager()
	var trs []*stallTracker
	for _, h := range []string{"a.example.com", "b.example.net"} {
		tr := newStallTracker(h, C.TCP)
		tr.info.Chain = C.Chain{"node", "fb"}
		m.Join(tr)
		trs = append(trs, tr)
	}
	var lines stallLines
	s := &rxStallSampler{m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: lines.log(), act: mode == rxStallAct}}
	now := time.Now()
	tick := func() { now = now.Add(time.Second); s.sweep(now) }
	for _, tr := range trs {
		tr.info.UploadTotal.Store(100)
		tr.info.DownloadTotal.Store(5000)
	}
	tick()
	for _, tr := range trs {
		tr.info.UploadTotal.Store(400)
	}
	tick()
	for i := 0; i < 6; i++ {
		tick()
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]rxstall.Event(nil), got...), &lines
}

func TestStallActDeliversAggregates(t *testing.T) {
	got, lines := rxStallTwoDomains(t, rxStallAct)
	require.Len(t, got, 1, "the aggregate only, not the unanswered events")
	assert.Equal(t, rxstall.Aggregate, got[0].Kind)
	a := *got[0].Agg
	require.Len(t, a.Events, 2)
	for _, c := range a.Events {
		assert.Equal(t, "node", c.Leaf, "each request with its leaf, the chain's first")
	}
	a.Events = nil
	assert.Equal(t, rxstall.AggInfo{Member: "node", Group: "fb", Conns: 2, Targets: []string{"example.com", "example.net"}}, a)
	assert.Equal(t, []string{"example.com", "example.net"}, rxstall.Pending(rxstall.Pair{Member: "node", Group: "fb"}),
		"what is unanswered is published")
	for _, l := range lines.infos() {
		assert.NotContains(t, l, "aggregate", "the receiver logs what it does; the raw aggregate is Debug in act")
	}
	lines.mu.Lock()
	defer lines.mu.Unlock()
	require.Len(t, lines.debug, 1)
	assert.Equal(t, "[SmartLite] stall: aggregate node in fb: 2 connections to 2 targets unanswered (act)", lines.debug[0])
}

func TestStallShadowDeliversNothing(t *testing.T) {
	got, lines := rxStallTwoDomains(t, rxStallShadow)
	assert.Empty(t, got)
	assert.Empty(t, rxstall.Pending(rxstall.Pair{Member: "node", Group: "fb"}), "nothing published")
	assert.Contains(t, lines.infos(), "[SmartLite] stall: aggregate node in fb: 2 connections to 2 targets unanswered (shadow)")
}

func TestStallModeLogged(t *testing.T) {
	for _, mode := range []string{rxStallAct, rxStallShadow, rxStallOff} {
		var lines stallLines
		stop := rxStallStart(stallManager(), mode, time.Hour, lines.log())
		stop()
		assert.Equal(t, []string{"[SmartLite] stall detector: " + mode}, lines.infos())
	}
}

// rx8k (closing, §20): in act mode the sampler's manager is the hub's closer. A degrade's
// CloseUnanswered closes, through the manager, the trackers of its pair unanswered at the
// last sweep - not another member's, not an idle one, not one that has received data
// since that sweep; twice is harmless (each closed once).
func TestStallActClosesUnanswered(t *testing.T) {
	rxstall.SetCloser(nil)
	rxstall.Publish(nil)
	t.Cleanup(func() { rxstall.SetCloser(nil); rxstall.Publish(nil) })
	m := stallManager()
	trs := map[string]*stallTracker{}
	for name, h := range map[string]string{
		"a": "a.example.com", "b": "b.example.net", // unanswered through node
		"other": "c.example.org", // unanswered through another member
		"idle":  "d.example.com", // through node, no request
		"late":  "e.example.com", // through node, unanswered at the sweep, data since
	} {
		tr := newStallTracker(h, C.TCP)
		tr.info.Chain = C.Chain{"node", "fb"}
		if name == "other" {
			tr.info.Chain = C.Chain{"node2", "fb"}
		}
		tr.m = m
		m.Join(tr)
		trs[name] = tr
	}
	var lines stallLines
	stop := rxStallStart(m, rxStallAct, time.Hour, lines.log())
	defer stop()
	s := &rxStallSampler{m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: lines.log(), act: true}}
	now := time.Now()
	tick := func() { now = now.Add(time.Second); s.sweep(now) }
	for _, tr := range trs {
		tr.info.UploadTotal.Store(100)
		tr.info.DownloadTotal.Store(5000)
	}
	tick()
	for name, tr := range trs {
		if name != "idle" {
			tr.info.UploadTotal.Store(400)
		}
	}
	for i := 0; i < 6; i++ {
		tick()
	}
	require.Equal(t, []string{"example.com", "example.net"}, rxstall.Pending(rxstall.Pair{Member: "node", Group: "fb"}))
	trs["late"].info.DownloadTotal.Add(1000) // the answer, after the sweep
	n, ts := rxstall.CloseUnanswered(rxstall.Pair{Member: "node", Group: "fb"})
	assert.Equal(t, 2, n)
	assert.Equal(t, []string{"example.com", "example.net"}, ts)
	for name, tr := range trs {
		want := int32(0)
		if name == "a" || name == "b" {
			want = 1
		}
		assert.Equal(t, want, tr.closes.Load(), name)
		assert.Equal(t, want == 0, m.Get(tr.ID()) != nil, name)
	}
	n, _ = rxstall.CloseUnanswered(rxstall.Pair{Member: "node", Group: "fb"})
	assert.Zero(t, n, "twice: harmless")
	assert.Equal(t, int32(1), trs["a"].closes.Load())
}

// shadow and off: no closer, nothing closed even with a snapshot in the hub; stopping
// the act sampler takes its closer away.
func TestStallShadowClosesNothing(t *testing.T) {
	t.Cleanup(func() { rxstall.SetCloser(nil); rxstall.Publish(nil) })
	for _, mode := range []string{rxStallShadow, rxStallOff, rxStallAct} {
		rxstall.SetCloser(nil)
		m := stallManager()
		tr := newStallTracker("a.example.com", C.TCP)
		tr.m = m
		m.Join(tr)
		p := rxstall.Pair{Member: "node", Group: "fb"}
		rxstall.Publish(map[rxstall.Pair]*rxstall.Waiting{p: {Targets: []string{"example.com"},
			Conns: []rxstall.Conn{{ID: tr.ID(), Target: "example.com", Down: 0}}}})
		var lines stallLines
		stop := rxStallStart(m, mode, time.Hour, lines.log())
		if mode == rxStallAct {
			stop()
		}
		n, _ := rxstall.CloseUnanswered(p)
		assert.Zero(t, n, mode)
		assert.Zero(t, tr.closes.Load(), mode)
		stop()
	}
}

// Two callers at once (two groups degrading together, nested chains): the tracker is
// taken out of the manager before it is closed, so only one of them closes it - here a
// tracker whose Close does not leave the manager, the moment before Close has run.
func TestStallCloseClaimsOnce(t *testing.T) {
	m := stallManager()
	tr := newStallTracker("a.example.com", C.TCP) // tr.m nil: Close leaves nothing
	m.Join(tr)
	assert.False(t, m.rxStallClose("nope", 0))
	assert.True(t, m.rxStallClose(tr.ID(), 0))
	assert.False(t, m.rxStallClose(tr.ID(), 0))
	assert.Equal(t, int32(1), tr.closes.Load())
}

// rx8k (closing while degraded, §20): only the act sampler publishes, so only it hands
// its sweeps' unanswered connections to the swept function (adapter/outboundgroup closes
// those of degraded members); shadow never does.
func TestStallSweptActOnly(t *testing.T) {
	for _, mode := range []string{rxStallAct, rxStallShadow} {
		var mu sync.Mutex
		var pairs []rxstall.Pair
		rxstall.SetSwept(func(w map[rxstall.Pair]*rxstall.Waiting) {
			mu.Lock()
			defer mu.Unlock()
			for p := range w {
				pairs = append(pairs, p)
			}
		})
		rxStallTwoDomains(t, mode)
		rxstall.SetSwept(nil)
		mu.Lock()
		if mode == rxStallAct {
			assert.Contains(t, pairs, rxstall.Pair{Member: "node", Group: "fb"}, mode)
		} else {
			assert.Empty(t, pairs, mode)
		}
		mu.Unlock()
	}
}
