package outboundgroup

// mihomo-rx: fallback groups.
//
// Always: log every change of the member a fallback group uses.
//
// rx8 (smartlite), off unless set; upstream cores ignore the keys:
//
//	failover: true        relay one connection across members, see rx_relay.go
//	failover-timeout: ms  caps T0, the wait before the first member's other node is tried
//	                      (only within 1.0-1.5 s, so the plan fits the 5 s dial limit)
//	degrade: true         member states Unknown -> Good <-> Degraded, see rx_degrade.go
//	good-delay: 1000      ms a regression probe must beat (2x: verification threshold)
//	recover-interval: 15  s between regression rounds of a degraded member
//	recover-checks: 5     consecutive passing rounds needed to return
//	recover-hold: 120     s a degraded member stays out at least (300, then 600 s when it
//	                      degrades again within 10 minutes of returning; reset after 30
//	                      minutes without degrading)
//
// Selection without a pin (a pin is upstream behaviour, rx stays out): the first member
// that is usable - Good, or Unknown and alive by its tests (with degrade; else alive),
// not being verified, not avoided for the connection's target - in configured order.
// With none, the member that last carried traffic, else the first member.

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	rxDefaultGoodDelay       = 1000 * time.Millisecond
	rxDefaultRecoverInterval = 15 * time.Second
	rxDefaultRecoverChecks   = 5
	rxDefaultRecoverHold     = 120 * time.Second
	rxT0Min                  = 1000 * time.Millisecond
	rxT0Max                  = 1500 * time.Millisecond
	rxSlotStep               = 1000 * time.Millisecond
	rxPlanMax                = 4 // attempts of one connection
	rxMemberProofWindow      = 60 * time.Second
	rxMemberProofsMax        = 32 // per member, newest kept
	rxReverifyQuiet          = 60 * time.Second
	rxBackoffWindow          = 10 * time.Minute // degrading again this soon after a return backs off
	rxBackoffReset           = 30 * time.Minute // without degrading, the backoff resets
	rxRegressParallel        = 2
	rxVerifyParallel         = 2                // verifications of a group at a time; the rest queue
	rxControlReuse           = 15 * time.Second // a control path's measurement serves the round
	rxObserveEvery           = time.Second
	// a verification that found the member bad and no later member passing (a
	// widespread problem) starts a cooldown of the group: no verification and no blame
	// for this long after the last check that saw it still widespread (rx_degrade.go)
	rxWidespreadCooldown = 120 * time.Second
	rxCooldownCheckEvery = 10 * time.Second // evidence in a cooldown checks the later members at most this often
	// a member found bad is degraded only when it is still bad this long after its
	// first evidence (a confirm re-probes it then); a blip shorter than that is not
	rxDegradeConfirm = 10 * time.Second
	// the hold of a degrade at backoff level 0 is twice the bad time, at least this and
	// at most recover-hold
	rxMinHold = 20 * time.Second
	// an outage shorter than this needs rxShortChecks passing rounds, at most
	// rxShortInterval apart, instead of recover-checks at recover-interval
	rxShortOutage   = 60 * time.Second
	rxShortChecks   = 3
	rxShortInterval = 10 * time.Second
	rxRegressTick   = 5 * time.Second // the regression scheduler's tick (members are measured at their own interval)
)

type rxFallback struct {
	last atomic.Value // string: name of the member last returned
	st   *rxFb        // rx8 state, nil unless failover or degrade is set
}

// rxTiming is the relay schedule; tests shrink it.
type rxTiming struct {
	t0Min, t0Max time.Duration // T0 = clamp(2 x median delay of the first node, t0Min, t0Max)
	step         time.Duration // later members start at T0+step, T0+2 step
	deadline     time.Duration // dial + replay + first reply of the whole plan
}

type rxMemberState uint8

const (
	rxUnknown rxMemberState = iota
	rxGood
	rxDegraded
)

func (s rxMemberState) String() string {
	switch s {
	case rxGood:
		return "good"
	case rxDegraded:
		return "degraded"
	default:
		return "unknown"
	}
}

// rxRegKey is the path of a regression streak: the node object, the selection of the
// member's url-test that leads to it, and the group's generation. Any change restarts
// the streak.
type rxRegKey struct {
	leaf C.Proxy
	sel  uint64
	gen  uint64
}

type rxProof struct {
	target string
	at     time.Time
}

// rxMember is the rx state of one member (by name; reset when the proxy object behind
// the name changes, e.g. after a provider update).
type rxMember struct {
	p     C.Proxy
	state rxMemberState

	verifying bool // suspect: a verification runs, new connections start after it
	verifyID  uint64
	refutedAt time.Time // the last verification did not confirm: no new one for a while
	// that refutation saw the member stalling (rx_stall.go); if not, its quiet ends once
	// the member stalls
	refutedStalls bool

	degradedAt  time.Time
	recoveredAt time.Time
	level       int // backoff level of the hold
	hold        time.Duration

	badSince  time.Time     // first evidence of the current bad episode (cue, member proof)
	lastBad   time.Time     // its last failing observation (verification, confirm, regression round)
	epEnd     time.Time     // the end of its last episode: older member proofs are not evidence
	lastHold  time.Duration // the hold of its last return: a degrade within twice that backs off
	lastRound time.Time     // its last regression round
	confirm   *rxConfirm    // a degrade waiting for its confirm (the member is suspect meanwhile)
	heldCue   string        // a cue that came while the confirm waited: taken up when it ends without a degrade
	heldBy    C.Proxy       // that cue's rescuer

	reg       rxRegKey // the path the passing rounds were measured on
	regLeaf   string   // a streak carried over a reload: the name of its node (rx_carry.go)
	regPasses int
	regDelays []uint16

	slow       bool      // rx8m: degraded as too slow - it returns by the slow-good-delay, on the group tests' scale
	slowAt     time.Time // rx8m: the end of its last too-slow check that did not degrade it
	slowSeen   time.Time // rx8m: the newest sample that started a too-slow check
	slowRun    bool      // rx8m: a too-slow check runs
	lastSample time.Time // newest outer test sample seen
	proofs     []rxProof // member proofs of the last minute
	renewed    string    // the target a failed regression handshake renewed (rx_degrade.go renew)
}

// rxFb is the rx8 state of one fallback group. It belongs to one configuration
// generation: RXRetire (on reload) stops its work.
type rxFb struct {
	f                *Fallback
	failover         bool
	degrade          bool
	timing           rxTiming
	goodDelay        time.Duration
	recoverInterval  time.Duration
	recoverChecks    int
	recoverHold      time.Duration
	expected         utils.IntRanges[uint16] // verification and regression probes: 204 (§12.6)
	probeTimeout     time.Duration
	now              func() time.Time
	probe            func(ctx context.Context, p C.Proxy, timeout time.Duration) (uint16, error)
	handshake        func(ctx context.Context, p C.Proxy, addr string, timeout time.Duration) error // the target handshake (§17)
	newTicker        func(d time.Duration) (<-chan time.Time, func())
	noScheduler      bool                                          // tests drive regression rounds themselves
	verifyDone       func()                                        // tests: called after each verification
	checkDone        func()                                        // tests: called after each cooldown check
	after            func(d time.Duration, f func()) (stop func()) // time.AfterFunc; tests drive confirms themselves
	degradeConfirm   time.Duration                                 // rxDegradeConfirm; 0: no confirm gate (tests)
	coolGen          atomic.Uint64                                 // bumped when a widespread cooldown starts: results begun before are void
	confirmStop      func()                                        // the group's one confirm timer (earliest pending confirm), nil: none
	confirmAt        time.Time
	confirmTok       uint64
	fixedHold        bool // tests: recover-hold and recover-checks for every degrade, backoff window backoffWindow (rx8 before §13)
	regressParallel  int
	reverifyQuiet    time.Duration
	memberProofTTL   time.Duration
	observeInterval  time.Duration
	backoffWindow    time.Duration
	backoffResetTime time.Duration
	cooldown         time.Duration                                        // rxWidespreadCooldown
	checkEvery       time.Duration                                        // rxCooldownCheckEvery
	slowDelay        time.Duration                                        // rx8m (rx_slow.go): a member slower than this on every node is too slow; 0: off
	slowGood         time.Duration                                        // rx8m: the next member, and a too-slow member's return, within this
	uprobe           func(ctx context.Context, p C.Proxy) (uint16, error) // rx8m: one measurement on the scale of the group tests
	slowWait         func(d time.Duration) bool                           // rx8m: waits d, false when the group retires; tests replace it

	ctx    context.Context // cancelled by RXRetire
	cancel context.CancelFunc
	wg     sync.WaitGroup // verifications and the regression scheduler
	sem    chan struct{}  // probes of the group running at once (verification and regression)

	mu          sync.Mutex // guards the state below and, in rx mode, f.selected
	gen         uint64     // bumped by pin changes and retirement
	retired     bool
	members     map[string]*rxMember
	avoid       map[string]map[string]time.Time // target -> member name -> proven bad at
	avoidAddr   map[string]map[string]string    // the same entries of domains: host:port of a connection that proved it (§17; not carried)
	lastCarrier string
	lastObserve time.Time
	scheduling  bool
	listening   map[*URLTest]struct{}
	waiting     map[string]map[*rxAttempt]struct{} // member name -> attempts not answered yet
	vqueue      []rxVerifyJob                      // verifications waiting for a worker
	vrunning    int                                // verification workers (<= rxVerifyParallel)
	controlSeen map[rxRegKey]rxMeasuredAt          // control paths measured this round
	coolUntil   time.Time                          // widespread cooldown: evidence only checks the later members
	checking    bool                               // a cooldown check runs
	lastCheck   time.Time
	inherited   map[string]rxMemberCarry        // member name -> state a reload carried over, not adopted yet
	parked      map[string]map[string]time.Time // member name -> target -> carried per-target avoidance, merged when the member is first seen
	stallAt     map[string]time.Time            // member name -> its last stall aggregate within the detector's window (rx_stall.go)
	closedLogAt time.Time                       // the last Info line of closeDegraded (rx_stall.go)
}

func newRXFb(f *Fallback, opt FallbackOption) *rxFb {
	if !opt.Failover && !opt.Degrade {
		return nil
	}
	ms := func(v int, def time.Duration) time.Duration {
		if v <= 0 {
			return def
		}
		return time.Duration(v) * time.Millisecond
	}
	sec := func(v int, def time.Duration) time.Duration {
		if v <= 0 {
			return def
		}
		return time.Duration(v) * time.Second
	}
	t0Max := rxT0Max
	if opt.FailoverTimeout > 0 { // may only shorten T0: the plan must fit the dial limit
		t0Max = ms(opt.FailoverTimeout, rxT0Max)
		if t0Max < rxT0Min {
			t0Max = rxT0Min
		}
		if t0Max > rxT0Max {
			t0Max = rxT0Max
		}
	}
	checks := opt.RecoverChecks
	if checks <= 0 {
		checks = rxDefaultRecoverChecks
	}
	if checks > 100 {
		checks = 100
	}
	s := &rxFb{
		f:                f,
		failover:         opt.Failover,
		degrade:          opt.Degrade,
		timing:           rxTiming{t0Min: rxT0Min, t0Max: t0Max, step: rxSlotStep, deadline: C.DefaultTCPTimeout},
		goodDelay:        ms(opt.GoodDelay, rxDefaultGoodDelay),
		recoverInterval:  sec(opt.RecoverInterval, rxDefaultRecoverInterval),
		recoverChecks:    checks,
		recoverHold:      sec(opt.RecoverHold, rxDefaultRecoverHold),
		now:              time.Now,
		regressParallel:  rxRegressParallel,
		reverifyQuiet:    rxReverifyQuiet,
		memberProofTTL:   rxMemberProofWindow,
		observeInterval:  rxObserveEvery,
		backoffWindow:    rxBackoffWindow,
		backoffResetTime: rxBackoffReset,
		cooldown:         rxWidespreadCooldown,
		checkEvery:       rxCooldownCheckEvery,
		degradeConfirm:   rxDegradeConfirm,
		after: func(d time.Duration, f func()) func() {
			t := time.AfterFunc(d, f)
			return func() { t.Stop() }
		},
		members:     map[string]*rxMember{},
		avoid:       map[string]map[string]time.Time{},
		avoidAddr:   map[string]map[string]string{},
		listening:   map[*URLTest]struct{}{},
		waiting:     map[string]map[*rxAttempt]struct{}{},
		controlSeen: map[rxRegKey]rxMeasuredAt{},
		stallAt:     map[string]time.Time{},
	}
	// §12.6: exactly 204, whatever the group's expected-status (which keeps applying to
	// its regular tests)
	s.expected, _ = utils.NewUnsignedRanges[uint16]("204")
	// a probe slower than the verification threshold is bad anyway
	s.probeTimeout = 2 * s.goodDelay
	if tt := time.Duration(f.testTimeout) * time.Millisecond; tt > 0 && tt < s.probeTimeout {
		s.probeTimeout = tt
	}
	s.probe = func(ctx context.Context, p C.Proxy, timeout time.Duration) (uint16, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return adapter.RXColdProbe(ctx, p, f.testUrl, s.expected)
	}
	s.handshake = rxTargetHandshake
	if opt.SlowDelay > 0 && opt.Degrade {
		s.slowDelay = time.Duration(opt.SlowDelay) * time.Millisecond
		s.slowGood = s.slowDelay * 3 / 5
		if opt.SlowGoodDelay > 0 && opt.SlowGoodDelay < opt.SlowDelay {
			s.slowGood = time.Duration(opt.SlowGoodDelay) * time.Millisecond
		}
	}
	s.uprobe = func(ctx context.Context, p C.Proxy) (uint16, error) {
		return rxSlowShared(ctx, p, f.testUrl, s.expected)
	}
	s.slowWait = func(d time.Duration) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-s.ctx.Done():
			return false
		}
	}
	s.newTicker = func(d time.Duration) (<-chan time.Time, func()) {
		t := time.NewTicker(d)
		return t.C, t.Stop
	}
	s.sem = make(chan struct{}, rxRegressParallel)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s
}

// RXRetire implements C.RXRetirer: a reload replaced the group. Its scheduler and
// probes stop, their results are dropped; established connections are kept.
func (f *Fallback) RXRetire() {
	s := f.rx.st
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	s.retired = true
	s.gen++
	if s.confirmStop != nil { // the timer's closure would hold the retired group
		s.confirmStop()
		s.confirmStop, s.confirmAt = nil, time.Time{}
	}
	inner := make([]*URLTest, 0, len(s.listening))
	for u := range s.listening {
		inner = append(inner, u)
	}
	s.listening = map[*URLTest]struct{}{}
	s.mu.Unlock()
	s.cancel()
	for _, u := range inner {
		u.rxUnlisten(s)
	}
}

// --- pin --------------------------------------------------------------------------

func (f *Fallback) setSelected(name string) {
	s := f.rx.st
	if s == nil {
		f.selected = name
		return
	}
	s.mu.Lock()
	if f.selected != name {
		s.gen++ // in-flight automatic choices and their blame are void
	}
	f.selected = name
	s.mu.Unlock()
}

func (f *Fallback) selectedName() string {
	s := f.rx.st
	if s == nil {
		return f.selected
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return f.selected
}

// rxView is what selection needs of a member, read outside the lock.
type rxView struct {
	p     C.Proxy
	alive bool
}

func (s *rxFb) views(proxies []C.Proxy) []rxView {
	v := make([]rxView, len(proxies))
	for i, p := range proxies {
		v[i] = rxView{p: p, alive: p.AliveForTestUrl(s.f.testUrl)}
	}
	return v
}

// pinnedLocked applies upstream pin semantics: an alive pinned member is used; a pinned
// member found dead loses its pin.
func (s *rxFb) pinnedLocked(views []rxView) C.Proxy {
	sel := s.f.selected
	if sel == "" {
		return nil
	}
	for _, v := range views {
		if v.p.Name() == sel {
			if v.alive {
				return v.p
			}
			s.f.selected = "" // as upstream; a pin change
			s.gen++
			return nil
		}
	}
	return nil
}

// memberLocked returns the state of p, new (Unknown) for a new member or a new object
// behind a known name.
func (s *rxFb) memberLocked(p C.Proxy) *rxMember {
	m := s.members[p.Name()]
	if m == nil {
		if m = s.adoptLocked(p); m != nil {
			return m
		}
	}
	if m == nil || m.p != p {
		m = &rxMember{p: p}
		s.members[p.Name()] = m
	}
	return m
}

func (s *rxFb) peekLocked(p C.Proxy) *rxMember {
	m := s.members[p.Name()]
	if m == nil {
		return s.adoptLocked(p) // a member seen for the first time: its carried state
	}
	if m.p == p {
		return m
	}
	return nil
}

func (s *rxFb) eligibleLocked(v rxView, target string, now time.Time) bool {
	m := s.peekLocked(v.p)
	if s.degrade {
		state := rxUnknown
		if m != nil {
			state = m.state
		}
		switch state {
		case rxDegraded:
			return false
		case rxUnknown:
			if !v.alive {
				return false
			}
		}
		if m != nil && m.verifying {
			return false
		}
	} else if !v.alive {
		return false
	}
	return target == "" || !s.avoidedLocked(target, v.p.Name(), now)
}

func (s *rxFb) avoidedLocked(target, name string, now time.Time) bool {
	if at, ok := s.parked[name][target]; ok && now.Sub(at) <= rxTargetTTL { // carried, the member not seen yet
		return true
	}
	at, ok := s.avoid[target][name]
	return ok && now.Sub(at) <= rxTargetTTL
}

// orderLocked returns the members in the order a connection to target tries them: the
// usable ones in configured order, then the rest (the last carrier first when none is
// usable). usable is how many lead the list.
func (s *rxFb) orderLocked(views []rxView, target string, now time.Time) (order []C.Proxy, usable int) {
	order = make([]C.Proxy, 0, len(views))
	var tail []C.Proxy
	for _, v := range views {
		if s.eligibleLocked(v, target, now) {
			order = append(order, v.p)
		} else {
			tail = append(tail, v.p)
		}
	}
	usable = len(order)
	if usable == 0 && s.lastCarrier != "" {
		for i, p := range tail {
			if p.Name() == s.lastCarrier {
				copy(tail[1:i+1], tail[:i])
				tail[0] = p
				break
			}
		}
	}
	return append(order, tail...), usable
}

// findAliveProxy is the member of the group as a whole (no particular destination). It
// logs every change.
func (f *Fallback) findAliveProxy(touch bool) C.Proxy {
	var p C.Proxy
	if s := f.rx.st; s != nil {
		p = s.choose(touch)
	} else {
		p = f.findAliveProxyUpstream(touch)
	}
	name := p.Name()
	if old, _ := f.rx.last.Swap(name).(string); old != name {
		if old == "" {
			log.Infoln("[SmartLite] %s: using %s", f.Name(), name)
		} else {
			log.Infoln("[SmartLite] %s: %s -> %s (%s)", f.Name(), old, name, rxFallbackReason(f, old, name))
		}
	}
	return p
}

func (s *rxFb) choose(touch bool) C.Proxy {
	proxies := s.f.GetProxies(touch)
	s.observe(proxies)
	views := s.views(proxies)
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.pinnedLocked(views); p != nil {
		return p
	}
	order, _ := s.orderLocked(views, "", now)
	return order[0]
}

// rxFallbackReason says why the member before the new one was skipped.
func rxFallbackReason(f *Fallback, old, name string) string {
	s := f.rx.st
	pinned := f.selectedName()
	for _, p := range f.GetProxies(false) {
		switch p.Name() {
		case name:
			if pinned == name {
				return "pinned"
			}
			if s != nil && s.degrade {
				s.mu.Lock()
				m := s.peekLocked(p)
				recovered := m != nil && m.state == rxGood && !m.recoveredAt.IsZero() && s.now().Sub(m.recoveredAt) < time.Minute
				s.mu.Unlock()
				if recovered {
					return name + " recovered"
				}
			}
			return name + " is back or earlier in order"
		case old:
			if s != nil {
				s.mu.Lock()
				m := s.peekLocked(p)
				var state rxMemberState
				verifying := false
				if m != nil {
					state, verifying = m.state, m.verifying
				}
				s.mu.Unlock()
				switch {
				case s.degrade && state == rxDegraded:
					return old + " degraded"
				case verifying:
					return old + " is being verified"
				case s.degrade && state == rxGood:
					return old + " is good but not chosen"
				}
			}
			if !p.AliveForTestUrl(f.testUrl) {
				return old + " failed its test"
			}
			if pinned != "" && pinned != old {
				return "pin changed"
			}
			return old + " is alive but not chosen"
		}
	}
	return old + " is gone"
}

// rxCarried records the member that carried a connection: the selection's last resort,
// and Unknown -> Good.
func (f *Fallback) rxCarried(p C.Proxy) {
	if s := f.rx.st; s != nil {
		s.carried(p)
	}
}

func (s *rxFb) carried(p C.Proxy) {
	s.mu.Lock()
	s.lastCarrier = p.Name()
	if s.degrade {
		if m := s.memberLocked(p); m.state == rxUnknown && !m.verifying {
			m.state = rxGood
		}
	}
	s.mu.Unlock()
}

// supportUDP: the group carries UDP when any member of the relay plan can.
func (s *rxFb) supportUDP() bool {
	for _, p := range s.f.GetProxies(false) {
		if p.SupportUDP() {
			return true
		}
	}
	return false
}

// --- plan -------------------------------------------------------------------------

// rxCand is one attempt of a relay plan: the node to dial and where it belongs.
type rxCand struct {
	member C.Proxy  // the fallback's member
	leaf   C.Proxy  // what is dialed: a node of an expanded url-test member, else member
	inner  *URLTest // the expanded url-test member, nil when member is dialed as a whole
	url    string   // test URL of leaf's samples
}

func (c rxCand) String() string {
	if c.inner != nil {
		return c.member.Name() + "/" + c.leaf.Name()
	}
	return c.member.Name()
}

// relays reports whether rx may relay this connection: failover on, not a probe, not
// one attempt of an outer plan (that dials its own choice once). A pin is checked by
// plan.
func (s *rxFb) relays(ctx context.Context) bool {
	return s != nil && s.failover && !C.RXProbeFrom(ctx) && !C.RXCoordinatedFrom(ctx)
}

// plan builds the attempts of one connection to target (rxTargetKey of metadata). ok is
// false under a pin and when the first member is a policy (rxIsPolicy).
func (s *rxFb) plan(metadata *C.Metadata, target string, udp bool) (cands []rxCand, gen uint64, ok bool) {
	proxies := s.f.GetProxies(true)
	s.observe(proxies)
	views := s.views(proxies)
	now := s.now()
	s.mu.Lock()
	if s.pinnedLocked(views) != nil {
		s.mu.Unlock()
		return nil, 0, false
	}
	order, usable := s.orderLocked(views, target, now)
	if usable > 0 { // §4.1: eligible members only; §3's fallback when there is none
		order = order[:usable]
	}
	gen = s.gen
	s.mu.Unlock()

	if udp {
		kept := order[:0:0]
		for _, p := range order {
			if p.SupportUDP() {
				kept = append(kept, p)
			}
		}
		order = kept
	}
	// a policy (REJECT, PASS...) is where the group's answer ends: no route after it,
	// and none at all when it comes first (then the connection goes as upstream's)
	if len(order) > rxPlanMax {
		order = order[:rxPlanMax]
	}
	for i, p := range order {
		if rxIsPolicy(p) {
			order = order[:i]
			break
		}
	}
	if len(order) == 0 {
		return nil, gen, false
	}
	per := make([][]rxCand, 0, len(order))
	for i, m := range order {
		n := 1
		if i == 0 || len(order) < rxPlanMax {
			n = 2
		}
		cands, policy := s.expand(m, metadata, n, udp)
		if policy { // the member's answer for this target is a policy: it ends there
			break
		}
		per = append(per, cands)
	}
	if len(per) == 0 {
		return nil, gen, false
	}
	cands = make([]rxCand, 0, rxPlanMax)
	add := func(c rxCand) {
		if len(cands) >= rxPlanMax {
			return
		}
		for _, d := range cands {
			if d.leaf == c.leaf || d.leaf.Name() == c.leaf.Name() {
				return // one node is one path, whatever group it is in
			}
		}
		cands = append(cands, c)
	}
	if len(per) > 0 {
		for _, c := range per[0] {
			add(c)
		}
	}
	for i := 1; i < len(per); i++ {
		if len(per[i]) > 0 {
			add(per[i][0])
		}
	}
	for i := 1; i < len(per); i++ {
		if len(per[i]) > 1 {
			add(per[i][1])
		}
	}
	return cands, gen, true
}

// expand returns up to n attempts for member m. policy is true when m's answer for the
// connection (its url-test's choice after the target's avoidance) is a policy.
func (s *rxFb) expand(m C.Proxy, metadata *C.Metadata, n int, udp bool) (cands []rxCand, policy bool) {
	if u, ok := m.Adapter().(*URLTest); ok && u.rx != nil {
		s.listenTo(u)
		if u.rxExpandable() {
			leaves := u.rxCandidates(metadata, n, udp)
			if len(leaves) > 0 && rxIsPolicy(leaves[0]) {
				return nil, true
			}
			out := make([]rxCand, 0, len(leaves))
			for _, leaf := range leaves {
				if rxIsPolicy(leaf) {
					break // the url-test's answer ends there
				}
				out = append(out, rxCand{member: m, leaf: leaf, inner: u, url: u.testUrl})
			}
			if len(out) > 0 {
				return out, false
			}
		}
	}
	return []rxCand{{member: m, leaf: m, url: s.f.testUrl}}, false
}

// listenTo subscribes to group-wide notices of an inner rx url-test. A retired group
// does not (the url-test would keep it alive); a retirement, or the url-test leaving
// the group, between the entry and the subscription undoes it.
func (s *rxFb) listenTo(u *URLTest) {
	s.mu.Lock()
	_, done := s.listening[u]
	if done || s.retired {
		s.mu.Unlock()
		return
	}
	s.listening[u] = struct{}{}
	s.mu.Unlock()
	u.rxListen(s)
	s.mu.Lock()
	_, still := s.listening[u]
	undo := s.retired || !still
	s.mu.Unlock()
	if undo {
		u.rxUnlisten(s)
	}
}

// budget is an attempt's own reply budget: 2 x the median delay of its node, within
// [t0Min, t0Max]; t0Max without samples.
func (s *rxFb) budget(c rxCand) time.Duration {
	hist := rxHistoryFor(c.leaf, c.url)
	if len(hist) > rxMaxScoreWindow {
		hist = hist[len(hist)-rxMaxScoreWindow:]
	}
	delays := make([]int64, 0, len(hist))
	for _, h := range hist {
		if h.Delay != 0 {
			delays = append(delays, int64(h.Delay))
		}
	}
	if len(delays) == 0 {
		return s.timing.t0Max
	}
	t := 2 * time.Duration(rxMedian(delays)) * time.Millisecond
	if t < s.timing.t0Min {
		t = s.timing.t0Min
	}
	if t > s.timing.t0Max {
		t = s.timing.t0Max
	}
	return t
}

// rxHistoryFor reads one URL's samples without copying every URL's history.
func rxHistoryFor(p C.Proxy, url string) []C.DelayHistory {
	if h, ok := p.(interface {
		DelayHistoryForTestUrl(url string) []C.DelayHistory
	}); ok {
		return h.DelayHistoryForTestUrl(url)
	}
	return rxHistory(p, url)
}

// rxIsPolicy reports whether p, or the node its current choice leads to, is a policy
// rather than a path: reaching it is the answer (REJECT, REJECT-DROP, PASS, COMPATIBLE,
// the DNS outbound), so the relay never dials it as a route nor passes it by.
func rxIsPolicy(p C.Proxy) bool {
	for _, q := range []C.Proxy{p, rxUnwrapLeaf(p)} {
		switch q.Type() {
		case C.Reject, C.RejectDrop, C.Pass, C.Compatible, C.Dns:
			return true
		}
	}
	return false
}

// rxConnIsPolicy reports whether a connection an attempt dialed through member came
// from a policy (an opaque member can reach REJECT at dial time, per target): its first
// chain entry, the node, is a built-in policy or a policy among member's nodes.
func rxConnIsPolicy(member C.Proxy, conn C.Conn) bool {
	chains := conn.Chains()
	if len(chains) == 0 {
		return false
	}
	switch name := chains[0]; name {
	case "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return true
	default:
		p := rxFindNode(member, name, 4)
		return p != nil && rxIsPolicy(p)
	}
}

// rxFindNode finds the proxy called name in p's groups, at most depth levels down.
func rxFindNode(p C.Proxy, name string, depth int) C.Proxy {
	if p.Name() == name {
		return p
	}
	g, ok := p.Adapter().(ProxyGroup)
	if !ok || depth == 0 {
		return nil
	}
	for _, q := range g.Proxies() {
		if r := rxFindNode(q, name, depth-1); r != nil {
			return r
		}
	}
	return nil
}

// --- dial entry points --------------------------------------------------------------

// rxDial runs the relay for a TCP connection; ok is false when rx stays out (no
// failover, a probe, an outer attempt, a pin, no member).
func (f *Fallback) rxDial(ctx context.Context, metadata *C.Metadata) (C.Conn, error, bool) {
	s := f.rx.st
	if !s.relays(ctx) {
		return nil, nil, false
	}
	target := rxTargetKey(metadata) // as rx7's wrapper: per-target blame and avoidance
	cands, gen, ok := s.plan(metadata, target, false)
	if !ok || len(cands) == 0 {
		return nil, nil, false
	}
	c, err := s.dialRelay(ctx, metadata, cands, target, gen)
	return c, err, true
}

// rxListen relays a UDP listen sequentially: the next attempt only after a failure.
// Every attempt starts from the caller's metadata as it came, and the winner's changes
// (a resolved address) stay in it for the NAT mapping. A working listen proves nothing
// about the others: no blame.
func (f *Fallback) rxListen(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error, bool) {
	s := f.rx.st
	if !s.relays(ctx) {
		return nil, nil, false
	}
	cands, _, ok := s.plan(metadata, rxTargetKey(metadata), true)
	if !ok || len(cands) == 0 {
		return nil, nil, false
	}
	orig := *metadata
	actx := C.WithRXCoordinated(ctx)
	var firstErr error
	var reported []*URLTest
	for i, c := range cands {
		if ctx.Err() != nil {
			break
		}
		*metadata = orig
		pc, err := c.leaf.ListenPacketContext(actx, metadata)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			s.dialFailed(c, i, err, c.inner != nil && !rxReported(&reported, c.inner))
			continue
		}
		if c.inner != nil {
			pc.AppendToChains(c.inner)
		}
		pc.AppendToChains(f)
		if i > 0 {
			log.Infoln("[SmartLite] %s: %s udp dial failed (%v) (%s), retried via %s: ok",
				f.Name(), cands[0], firstErr, metadata.RemoteAddress(), c)
		}
		s.carried(c.member)
		return pc, nil, true
	}
	*metadata = orig
	if err := ctx.Err(); err != nil {
		return nil, err, true
	}
	log.Infoln("[SmartLite] %s: udp %s: all %d attempts failed (%v): destination problem, no penalty",
		f.Name(), metadata.RemoteAddress(), len(cands), firstErr)
	return nil, fmt.Errorf("%w: %w", C.ErrRXPlanExhausted, firstErr), true
}

// dialFailed keeps upstream's dial-failure health checks (a trigger only): of the group
// for its first member, of an expanded url-test for its node. Only for real failures,
// never for attempts the relay cancelled, and once per group and connection, as
// upstream's own dial reports them (inner is false for a url-test already told about
// this connection: one connection counts once toward a url-test's failure streak).
func (s *rxFb) dialFailed(c rxCand, idx int, err error, inner bool) {
	if c.inner != nil && inner {
		c.inner.onDialFailed(c.leaf.Type(), err, c.inner.healthCheck)
	}
	if idx == 0 {
		s.f.onDialFailed(c.member.Type(), err, s.f.healthCheck)
	}
}

// rxReported reports whether u is in *seen, adding it.
func rxReported(seen *[]*URLTest, u *URLTest) bool {
	for _, v := range *seen {
		if v == u {
			return true
		}
	}
	*seen = append(*seen, u)
	return false
}
