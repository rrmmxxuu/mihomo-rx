package statistic

import (
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"

	"github.com/gofrs/uuid/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stallTracker struct {
	C.Conn // nil: only ID and Info are used
	info   *TrackerInfo
	m      *Manager // set: Close leaves it, as a real tracker does
	closes atomic.Int32
}

func (t *stallTracker) ID() string         { return t.info.UUID.String() }
func (t *stallTracker) Info() *TrackerInfo { return t.info }
func (t *stallTracker) Close() error {
	t.closes.Add(1)
	if t.m != nil {
		t.m.Leave(t)
	}
	return nil
}
func (t *stallTracker) Chains() C.Chain           { return t.info.Chain }
func (t *stallTracker) ProviderChains() C.Chain   { return nil }
func (t *stallTracker) RemoteDestination() string { return "" }
func newStallTracker(host string, nw C.NetWork) *stallTracker {
	return &stallTracker{info: &TrackerInfo{
		UUID:     uuid.Must(uuid.NewV4()),
		Metadata: &C.Metadata{Host: host, DstPort: 443, NetWork: nw},
		Chain:    C.Chain{"leaf", "member", "group"},
	}}
}

type stallLines struct {
	mu          sync.Mutex
	info, debug []string
}

func (l *stallLines) log() rxStallLog {
	return rxStallLog{
		Info:  func(s string) { l.mu.Lock(); l.info = append(l.info, s); l.mu.Unlock() },
		Debug: func(s string) { l.mu.Lock(); l.debug = append(l.debug, s); l.mu.Unlock() },
	}
}

func (l *stallLines) infos() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.info...)
}

func stallManager() *Manager {
	return &Manager{uploadTemp: atomic.NewInt64(0), downloadTemp: atomic.NewInt64(0), uploadBlip: atomic.NewInt64(0),
		downloadBlip: atomic.NewInt64(0), uploadTotal: atomic.NewInt64(0), downloadTotal: atomic.NewInt64(0)}
}

func TestStallSweepProducesEvents(t *testing.T) {
	m := stallManager()
	tr := newStallTracker("api.example.com", C.TCP)
	udp := newStallTracker("u.example.com", C.UDP)
	m.Join(tr)
	m.Join(udp)
	var lines stallLines
	s := &rxStallSampler{m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: lines.log()}}
	now := time.Now()
	tick := func() { now = now.Add(time.Second); s.sweep(now) }

	tr.info.UploadTotal.Store(100)
	tr.info.DownloadTotal.Store(5000)
	udp.info.UploadTotal.Store(100)
	udp.info.DownloadTotal.Store(5000)
	tick()
	tr.info.UploadTotal.Store(400) // a request
	udp.info.UploadTotal.Store(400)
	tick()
	for i := 0; i < 6; i++ {
		tick()
	}
	got := lines.infos()
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "[SmartLite] stall: unanswered api.example.com:443 chain=leaf/member/group wait=4s")
	assert.NotContains(t, got[0], "u.example.com")
	m.Leave(tr)
	tick()
	got = lines.infos()
	require.Len(t, got, 2)
	assert.Contains(t, got[1], "closed-unanswered")
}

func TestStallDisabled(t *testing.T) {
	m := stallManager()
	var lines stallLines
	stop := rxStallStart(m, rxStallOff, time.Millisecond, lines.log())
	defer stop()
	tr := newStallTracker("api.example.com", C.TCP)
	m.Join(tr)
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, []string{"[SmartLite] stall detector: off"}, lines.infos(), "the mode only")
	assert.Equal(t, rxStallAct, rxStallEnvMode(), "act by default")
	t.Setenv("SMARTLITE_STALL", "off")
	assert.Equal(t, rxStallOff, rxStallEnvMode())
	t.Setenv("SMARTLITE_STALL", "on")
	assert.Equal(t, rxStallAct, rxStallEnvMode())
}

func TestStallStartStop(t *testing.T) {
	m := stallManager()
	tr := newStallTracker("api.example.com", C.TCP)
	m.Join(tr)
	var lines stallLines
	stop := rxStallStart(m, rxStallShadow, time.Millisecond, lines.log())
	time.Sleep(20 * time.Millisecond)
	stop()
	stop() // idempotent
	assert.Equal(t, []string{"[SmartLite] stall detector: shadow"}, lines.infos(), "the mode only")
}

func TestStallLimiter(t *testing.T) {
	var lines stallLines
	l := rxStallLimiter{out: lines.log()}
	now := time.Now()
	ev := func() rxstall.Event {
		return rxstall.Event{Kind: rxstall.Unanswered, Host: "h", Port: "443", Chains: []string{"l", "m"}, Wait: 5 * time.Second}
	}
	for i := 0; i < 40; i++ {
		l.emit(now, ev())
	}
	assert.Len(t, lines.infos(), 30)
	l.emit(now.Add(61*time.Second), ev())
	got := lines.infos()
	require.Len(t, got, 32)
	assert.Equal(t, "[SmartLite] stall: suppressed 10 events", got[30])
	// known-slow goes to debug, never limited
	e := ev()
	e.KnownSlow = true
	l.emit(now.Add(62*time.Second), e)
	assert.Len(t, lines.debug, 1)
	assert.Contains(t, lines.debug[0], "known-slow")
}

func TestStallSkipsBuiltinPolicies(t *testing.T) {
	m := stallManager()
	var trs []*stallTracker
	for _, leaf := range []string{"DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE", "node"} {
		tr := newStallTracker(leaf+".example.com", C.TCP)
		tr.info.Chain = C.Chain{leaf, "group"}
		m.Join(tr)
		trs = append(trs, tr)
	}
	var lines stallLines
	s := &rxStallSampler{m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: lines.log()}}
	now := time.Now()
	tick := func() { now = now.Add(time.Second); s.sweep(now) }
	for _, tr := range trs {
		tr.info.DownloadTotal.Store(5000)
	}
	tick()
	for _, tr := range trs {
		tr.info.UploadTotal.Store(300)
	}
	tick()
	for i := 0; i < 6; i++ {
		tick()
	}
	got := lines.infos()
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "node.example.com")
	assert.True(t, rxstall.Builtin("PASS"))
	assert.False(t, rxstall.Builtin("pass-through-node"))
}
