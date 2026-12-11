package outboundgroup

// mihomo-rx: robust url-test selection.
//
// score-window: score a node by the median of its successful delays in the last N
//               samples plus fail-penalty per failed sample, instead of its last delay.
//               Failures older than a run of rxForgiveRun successes are forgiven.
// recheck:      when the group itself fails a URL test (e.g. a fallback above it tests
//               it), probe once through the best other node before the failure is
//               recorded. On success that node becomes the group's node (fresh samples
//               only can displace it); the failed node stays out until it has a new
//               sample of its own.
// failover:     per-connection failover inside the group, see rx_failover.go.
//
// All of it is off unless one of the options is set; upstream cores ignore the options.

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	rxMaxScoreWindow     = 10 // upstream keeps 10 delay samples per test URL
	rxDefaultFailPenalty = 1000
	rxMaxFailPenalty     = 60000
	rxStateMaxAge        = 5 * time.Minute // suspect / committed state without new samples
	rxNoScore            = int64(1) << 40  // no successful sample in the window
	rxForgiveRun         = 3               // successes in a row that forgive the failures before them
)

type rxURLTest struct {
	scoreWindow     int
	failPenalty     int64
	recheck         bool
	timeout         time.Duration // recheck budget when the caller has no deadline
	failover        bool
	failoverTimeout time.Duration // cap of the per-connection reply timeout

	// mu serialises selectFast (and so the rx writes of URLTest.fastNode, which a
	// fastSingle.Reset during a running selection could otherwise make concurrent) and
	// guards the state below.
	mu          sync.Mutex
	suspect     map[C.Proxy]time.Time // member -> when a group test through it failed
	committed   C.Proxy               // member a successful recheck went through
	committedAt time.Time
	pinned      C.Proxy                          // member the last selection returned because of a pin
	realFails   map[C.Proxy][]time.Time          // member -> charged real-traffic failures, oldest first
	charged     map[C.Proxy]time.Time            // member -> its last blame for the group, for the cascade guard
	targetFails map[string]map[C.Proxy]time.Time // target -> member -> its last failure there
	guardUntil  time.Time                        // no blame before this: widespread problem

	// wmu guards waiting: connections whose first member has not answered yet (their
	// own wrapper, or an attempt of an outer fallback's relay plan). Lock order:
	// rxFailoverConn.mu, then wmu; mu and wmu are never held together.
	wmu     sync.Mutex
	waiting map[C.Proxy]map[rxWaiter]struct{}

	// cues (rx8): outer fallbacks to tell about group-wide trouble. cmu guards cues and
	// lastCue and is never held together with mu or wmu.
	cmu     sync.Mutex
	cues    map[rxCueListener]struct{}
	lastCue map[string]time.Time

	// selGen (rx8) counts changes of the group's selection (its node, its pin): an outer
	// fallback binds a regression streak and a verification to one selection.
	selGen atomic.Uint64
}

// rxWaiter is a connection waiting for a member's first answer; provenBad tells it the
// member was proven bad on another connection (for its target, or for the group).
type rxWaiter interface {
	rxWaitTarget() string
	provenBad()
}

func newRXURLTest(opt URLTestOption, testTimeoutMs int) *rxURLTest {
	window := opt.ScoreWindow
	if window < 0 {
		window = 0
	}
	if window > rxMaxScoreWindow {
		window = rxMaxScoreWindow
	}
	if window == 0 && !opt.Recheck && !opt.Failover {
		return nil
	}
	penalty := opt.FailPenalty
	if penalty <= 0 {
		penalty = rxDefaultFailPenalty
	}
	if penalty > rxMaxFailPenalty {
		penalty = rxMaxFailPenalty
	}
	if testTimeoutMs <= 0 {
		testTimeoutMs = 5000
	}
	return &rxURLTest{
		scoreWindow:     window,
		failPenalty:     int64(penalty),
		recheck:         opt.Recheck,
		timeout:         time.Duration(testTimeoutMs) * time.Millisecond,
		failover:        opt.Failover,
		failoverTimeout: rxFailoverTimeoutOption(opt.FailoverTimeout),
		suspect:         map[C.Proxy]time.Time{},
		realFails:       map[C.Proxy][]time.Time{},
		charged:         map[C.Proxy]time.Time{},
		targetFails:     map[string]map[C.Proxy]time.Time{},
		waiting:         map[C.Proxy]map[rxWaiter]struct{}{},
		cues:            map[rxCueListener]struct{}{},
		lastCue:         map[string]time.Time{},
	}
}

func rxRecordAttempt(ctx context.Context, u *URLTest, member C.Proxy) {
	if u.rx == nil || !u.rx.recheck {
		return
	}
	if t := C.URLTestTraceFrom(ctx); t != nil {
		t.Record(u, member)
	}
}

// rxHistory returns the node's samples for testUrl, oldest first.
func rxHistory(p C.Proxy, testUrl string) []C.DelayHistory {
	if state, ok := p.ExtraDelayHistories()[testUrl]; ok {
		return state.History
	}
	return nil
}

func rxLastSample(p C.Proxy, testUrl string) time.Time {
	if hist := rxHistory(p, testUrl); len(hist) > 0 {
		return hist[len(hist)-1].Time
	}
	return time.Time{}
}

// score is lower-is-better: baseScore plus fail-penalty per real-traffic failure charged
// to the node in the last 10 minutes (failover only). Callers hold r.mu.
func (r *rxURLTest) score(p C.Proxy, testUrl string) int64 {
	s, since := r.baseScoreSince(p, testUrl)
	if len(r.realFails) == 0 || r.missing(s) {
		return s
	}
	if n := r.realFailsLocked(p, time.Now(), since); n > 0 {
		s += n * r.failPenalty // n <= rxMaxRealFails
		if r.scoreWindow <= 0 && s >= 0xffff {
			s = 0xfffe // still a measured node, worse than any clean one
		}
	}
	return s
}

// rxMedian returns the median of delays, which it sorts.
func rxMedian(delays []int64) int64 {
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	n := len(delays)
	if n%2 == 0 {
		return (delays[n/2-1] + delays[n/2]) / 2
	}
	return delays[n/2]
}

// baseScore is the score from health checks alone. Without a score window it is the
// upstream last delay.
func (r *rxURLTest) baseScore(p C.Proxy, testUrl string) int64 {
	s, _ := r.baseScoreSince(p, testUrl)
	return s
}

// baseScoreSince is baseScore plus the time of the oldest sample of the run of
// rxForgiveRun successes that forgave older failures (zero: no such run). Walking from the
// newest sample, failures count until that run is complete; the older ones do not: a
// node that passes again is judged by what it does now, not by a burst long ago.
func (r *rxURLTest) baseScoreSince(p C.Proxy, testUrl string) (int64, time.Time) {
	if r.scoreWindow <= 0 {
		return int64(p.LastDelayForTestUrl(testUrl)), time.Time{}
	}
	hist := rxHistory(p, testUrl)
	if len(hist) > r.scoreWindow {
		hist = hist[len(hist)-r.scoreWindow:]
	}
	delays := make([]int64, 0, len(hist))
	var fails int64
	var since time.Time
	run, forgiving := 0, true
	for i := len(hist) - 1; i >= 0; i-- {
		h := hist[i]
		if h.Delay != 0 {
			delays = append(delays, int64(h.Delay))
		}
		if !forgiving {
			continue
		}
		if h.Delay == 0 {
			fails++
			run = 0
		} else if run++; run >= rxForgiveRun {
			since, forgiving = h.Time, false
		}
	}
	if len(delays) == 0 {
		return rxNoScore, time.Time{}
	}
	return rxMedian(delays) + fails*r.failPenalty, since // <= 65535 + 10*60000
}

// missing reports a score that carries no delay information.
func (r *rxURLTest) missing(score int64) bool {
	if r.scoreWindow <= 0 {
		return score >= 0xffff
	}
	return score >= rxNoScore
}

// isSuspectLocked reports whether a group test failed through the node and the node has
// had no own sample for testUrl since then.
func (r *rxURLTest) isSuspectLocked(p C.Proxy, testUrl string, now time.Time) bool {
	marked, ok := r.suspect[p]
	if !ok {
		return false
	}
	if now.Sub(marked) > rxStateMaxAge || rxLastSample(p, testUrl).After(marked) {
		delete(r.suspect, p)
		return false
	}
	return true
}

// bestLocked returns the alive node with the lowest score, first in member order on a
// tie, among the nodes skip does not reject.
func (r *rxURLTest) bestLocked(testUrl string, proxies []C.Proxy, skip func(C.Proxy) bool) (C.Proxy, int64) {
	var best C.Proxy
	var bestScore int64
	for _, p := range proxies {
		if !p.AliveForTestUrl(testUrl) || (skip != nil && skip(p)) {
			continue
		}
		if s := r.score(p, testUrl); best == nil || s < bestScore {
			best, bestScore = p, s
		}
	}
	return best, bestScore
}

func rxIsMember(p C.Proxy, proxies []C.Proxy) bool {
	for _, q := range proxies {
		if q == p {
			return true
		}
	}
	return false
}

// sweepLocked drops state about members that are gone or too old, so replaced proxy
// objects are not kept alive.
func (r *rxURLTest) sweepLocked(proxies []C.Proxy, now time.Time) {
	for p, marked := range r.suspect {
		if now.Sub(marked) > rxStateMaxAge || !rxIsMember(p, proxies) {
			delete(r.suspect, p)
		}
	}
	if r.committed != nil && (now.Sub(r.committedAt) > rxStateMaxAge || !rxIsMember(r.committed, proxies)) {
		r.committed = nil
	}
	r.pruneRealFailsLocked(proxies, now)
	r.pruneTargetsLocked(proxies, now)
	for p, t := range r.charged {
		if now.Sub(t) > rxCascadeWindow || !rxIsMember(p, proxies) {
			delete(r.charged, p)
		}
	}
}

// setPin is URLTest.ForceSet in rx mode: the pin is written under r.mu, which every
// rx read of it holds (selectFast, rxPinActive's callers, selectedName), and a change
// is a new selection.
func (r *rxURLTest) setPin(u *URLTest, name string) {
	r.mu.Lock()
	if u.selected != name {
		u.selected = name
		r.selGen.Add(1)
	}
	r.mu.Unlock()
}

// selectedName is the pin, read under the rx lock in rx mode.
func (u *URLTest) selectedName() string {
	if u.rx == nil {
		return u.selected
	}
	u.rx.mu.Lock()
	defer u.rx.mu.Unlock()
	return u.selected
}

// rxSelGen is the generation of the group's selection (0 without rx).
func (u *URLTest) rxSelGen() uint64 {
	if u.rx == nil {
		return 0
	}
	return u.rx.selGen.Load()
}

// rxPinActive reports whether upstream pin semantics route traffic to a pinned member.
// Callers hold r.mu.
func rxPinActive(u *URLTest, proxies []C.Proxy) bool {
	if sel := u.selected; sel != "" {
		for _, p := range proxies {
			if p.Name() == sel && p.AliveForTestUrl(u.testUrl) {
				return true
			}
		}
	}
	return false
}

// selectFast replaces the upstream url-test choice (pin included) and stores it in
// u.fastNode:
//   - an alive pinned member wins, as upstream;
//   - the current node is left at once when it is gone, dead or suspect;
//   - otherwise it is kept unless the best node scores better by more than tolerance;
//   - a node committed by a successful recheck is displaced only by a node with a
//     sample newer than the recheck;
//   - with no usable score anywhere it behaves like upstream (keep an alive current
//     node, else the first member).
func (r *rxURLTest) selectFast(u *URLTest, proxies []C.Proxy) C.Proxy {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	testUrl := u.testUrl
	r.sweepLocked(proxies, now)

	prev := u.fastNode
	defer func() { // under r.mu still
		if u.fastNode != prev {
			r.selGen.Add(1)
		}
	}()
	r.pinned = nil
	if sel := u.selected; sel != "" {
		for _, p := range proxies {
			if p.Name() == sel && p.AliveForTestUrl(testUrl) {
				r.logSwitch(u, prev, p, "pinned")
				u.fastNode = p
				r.pinned = p
				return p
			}
		}
	}

	var current C.Proxy
	committed := r.committed != nil
	if committed {
		current = r.committed
	} else if u.fastNode != nil {
		for _, q := range proxies { // upstream matches the current node by name
			if q == u.fastNode {
				current = q
				break
			}
			if current == nil && q.Name() == u.fastNode.Name() {
				current = q
			}
		}
	}
	suspect := func(p C.Proxy) bool { return r.isSuspectLocked(p, testUrl, now) }
	currentOK := current != nil && current.AliveForTestUrl(testUrl) && !r.isSuspectLocked(current, testUrl, now)

	best, bestScore := r.bestLocked(testUrl, proxies, suspect)
	if best == nil { // only suspects are alive: a suspect beats a dead node
		best, bestScore = r.bestLocked(testUrl, proxies, nil)
	}

	var res C.Proxy
	reason := ""
	switch {
	case best == nil: // all dead: upstream falls back to the first member
		res, reason = proxies[0], "all members dead"
	case r.missing(bestScore):
		if currentOK {
			res = current
		} else {
			res, reason = proxies[0], "no member has a sample yet"
			if suspect(res) && best != nil { // upstream takes member 0; not when it was just proven bad
				res = best
			}
		}
	case currentOK && committed:
		// only fresh evidence displaces a verified node
		fresh, freshScore := r.bestLocked(testUrl, proxies, func(p C.Proxy) bool {
			return p == current || suspect(p) || !rxLastSample(p, testUrl).After(r.committedAt)
		})
		if fresh != nil && !r.missing(freshScore) && r.score(current, testUrl) > freshScore+int64(u.tolerance) {
			res, reason = fresh, "fresh sample beats the rechecked node"
		} else {
			res = current
		}
	case currentOK && r.score(current, testUrl) <= bestScore+int64(u.tolerance):
		res = current
	default:
		res = best
		switch {
		case current == nil:
			reason = "current member gone"
		case !current.AliveForTestUrl(testUrl):
			reason = "current failed its test"
		case r.isSuspectLocked(current, testUrl, now):
			reason = "current failed a group test or real traffic"
		default:
			reason = "better score beyond tolerance"
		}
	}
	if committed && res == current && prev != current {
		reason = "rechecked node"
	}
	r.logSwitch(u, prev, res, reason)

	if r.committed != nil && res != r.committed {
		r.committed = nil
	}
	u.fastNode = res
	return res
}

// logSwitch logs a change of the group's node with the reason and both scores.
func (r *rxURLTest) logSwitch(u *URLTest, prev, next C.Proxy, reason string) {
	if prev == next || (prev != nil && next != nil && prev.Name() == next.Name()) {
		return
	}
	if prev == nil {
		log.Infoln("[SmartLite] %s: using %s (score %s)", u.Name(), next.Name(), r.scoreText(next, u.testUrl))
		return
	}
	log.Infoln("[SmartLite] %s: %s -> %s (%s) score %s -> %s", u.Name(), prev.Name(), next.Name(), reason,
		r.scoreText(prev, u.testUrl), r.scoreText(next, u.testUrl))
}

func (r *rxURLTest) scoreText(p C.Proxy, testUrl string) string {
	s := r.score(p, testUrl)
	if r.missing(s) {
		return "-"
	}
	return strconv.FormatInt(s, 10)
}

// recheckContext gives the retest its own time budget, since the failed first test may
// have used up the caller's deadline; a caller cancellation still stops it. Once the
// caller's deadline has passed its later cancellation cannot be observed (go1.20), so a
// retest outlives a shutdown by at most one budget.
func recheckContext(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(C.WithRXProbe(context.Background()), budget) // still a probe (rx8)
	go func() {
		select {
		case <-parent.Done():
			if errors.Is(parent.Err(), context.Canceled) {
				cancel()
			}
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// RecheckURLTest implements C.URLTestRechecker.
func (u *URLTest) RecheckURLTest(ctx context.Context, trace *C.URLTestTrace, probe C.URLTestProbe) (uint16, bool) {
	r := u.rx
	if r == nil || !r.recheck || errors.Is(ctx.Err(), context.Canceled) {
		return 0, false
	}
	failed := trace.Attempt(u)
	if failed == nil {
		return 0, false // the test failed before this group picked a member
	}
	if failed.Name() == u.selectedName() {
		return 0, false // the failed member was the pinned one: upstream pin semantics
	}
	budget := r.timeout
	if deadline, ok := ctx.Deadline(); ok {
		if !deadline.After(trace.Start) {
			return 0, false // the caller gave this test no time at all
		}
		budget = deadline.Sub(trace.Start) // the caller's own test timeout
	}

	now := time.Now()
	r.mu.Lock()
	r.suspect[failed] = now
	if r.committed == failed {
		r.committed = nil
	}
	next, _ := r.bestLocked(u.testUrl, u.GetProxies(false), func(p C.Proxy) bool {
		return p == failed || r.isSuspectLocked(p, u.testUrl, now)
	})
	r.mu.Unlock()
	u.fastSingle.Reset() // real traffic leaves the failed member now, not after the probe
	defer u.fastSingle.Reset()

	if next == nil {
		log.Infoln("[SmartLite] %s: test through %s failed, no other node to recheck", u.Name(), failed.Name())
		return 0, false
	}

	rctx, cancel := recheckContext(ctx, budget)
	defer cancel()
	delay, ok := probe(rctx, next)
	if !ok {
		if !errors.Is(rctx.Err(), context.Canceled) { // a shutdown is no evidence against next
			r.mu.Lock()
			r.suspect[next] = time.Now()
			r.mu.Unlock()
		}
		log.Infoln("[SmartLite] %s: test through %s failed, recheck through %s failed too", u.Name(), failed.Name(), next.Name())
		if !errors.Is(rctx.Err(), context.Canceled) {
			u.rxCue("recheck failed twice") // rx8: once per round, see rxCue
		}
		return 0, false
	}

	// publish success only for a route the group will really use
	proxies := u.GetProxies(false)
	r.mu.Lock()
	usable := rxIsMember(next, proxies) && next.AliveForTestUrl(u.testUrl) &&
		!r.isSuspectLocked(next, u.testUrl, time.Now()) && !rxPinActive(u, proxies)
	if usable {
		r.committed, r.committedAt = next, time.Now()
	}
	r.mu.Unlock()
	if !usable {
		log.Infoln("[SmartLite] %s: recheck through %s passed but it is no longer usable", u.Name(), next.Name())
		return 0, false
	}
	log.Infoln("[SmartLite] %s: test through %s failed, recheck through %s ok (%d ms)", u.Name(), failed.Name(), next.Name(), delay)
	return delay, true
}
