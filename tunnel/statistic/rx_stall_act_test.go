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
	assert.Equal(t, &rxstall.AggInfo{Member: "node", Group: "fb", Conns: 2, Targets: []string{"example.com", "example.net"}}, got[0].Agg)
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
