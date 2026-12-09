package outboundgroup

// mihomo-rx: robust url-test selection.
//
// score-window: score a node by the median of its successful delays in the last N
//               samples plus fail-penalty per failed sample, instead of its last delay.
// recheck:      when the group itself fails a URL test (e.g. a fallback above it tests
//               it), retest once through another node before the failure is recorded,
//               and keep the failed node out of the selection until it has a new sample.
//
// All of it is off unless one of the options is set; upstream cores ignore the options.

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	rxMaxScoreWindow     = 10 // upstream keeps 10 delay samples per test URL
	rxDefaultFailPenalty = 1000
	rxSuspectMaxAge      = 5 * time.Minute
	rxNoScore            = int64(math.MaxInt64 / 4) // no successful sample; stays far from overflow when tolerance is added
)

type rxRecheckKey struct{}

type rxURLTest struct {
	scoreWindow    int
	failPenalty    int64
	recheck        bool
	recheckTimeout time.Duration

	mu      sync.Mutex
	suspect map[string]time.Time // node name -> when a group test through it failed
}

func newRXURLTest(opt URLTestOption, testTimeoutMs int) *rxURLTest {
	window := opt.ScoreWindow
	if window < 0 {
		window = 0
	}
	if window > rxMaxScoreWindow {
		window = rxMaxScoreWindow
	}
	if window == 0 && !opt.Recheck {
		return nil
	}
	penalty := opt.FailPenalty
	if penalty <= 0 {
		penalty = rxDefaultFailPenalty
	}
	if testTimeoutMs <= 0 {
		testTimeoutMs = 5000
	}
	return &rxURLTest{
		scoreWindow:    window,
		failPenalty:    int64(penalty),
		recheck:        opt.Recheck,
		recheckTimeout: time.Duration(testTimeoutMs) * time.Millisecond,
		suspect:        map[string]time.Time{},
	}
}

// history returns the node's samples for testUrl, oldest first.
func rxHistory(p C.Proxy, testUrl string) []C.DelayHistory {
	if state, ok := p.ExtraDelayHistories()[testUrl]; ok {
		return state.History
	}
	return nil
}

// score is lower-is-better. Without a score window it is the upstream last delay.
func (r *rxURLTest) score(p C.Proxy, testUrl string) int64 {
	if r.scoreWindow <= 0 {
		return int64(p.LastDelayForTestUrl(testUrl))
	}
	hist := rxHistory(p, testUrl)
	if len(hist) > r.scoreWindow {
		hist = hist[len(hist)-r.scoreWindow:]
	}
	delays := make([]int64, 0, len(hist))
	var fails int64
	for _, h := range hist {
		if h.Delay == 0 {
			fails++
		} else {
			delays = append(delays, int64(h.Delay))
		}
	}
	if len(delays) == 0 {
		return rxNoScore
	}
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	n := len(delays)
	median := delays[n/2]
	if n%2 == 0 {
		median = (delays[n/2-1] + delays[n/2]) / 2
	}
	return median + fails*r.failPenalty
}

func (r *rxURLTest) markSuspect(name string) {
	r.mu.Lock()
	r.suspect[name] = time.Now()
	r.mu.Unlock()
}

// isSuspect reports whether a group test failed through the node and the node has had
// no own sample for testUrl since then.
func (r *rxURLTest) isSuspect(p C.Proxy, testUrl string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	marked, ok := r.suspect[p.Name()]
	if !ok {
		return false
	}
	if now.Sub(marked) > rxSuspectMaxAge {
		delete(r.suspect, p.Name())
		return false
	}
	if hist := rxHistory(p, testUrl); len(hist) > 0 && hist[len(hist)-1].Time.After(marked) {
		delete(r.suspect, p.Name())
		return false
	}
	return true
}

// best returns the alive node with the lowest score, first in member order on a tie,
// skipping the excluded name and, when skipSuspect, the suspects.
func (r *rxURLTest) best(testUrl string, proxies []C.Proxy, exclude string, skipSuspect bool, now time.Time) (C.Proxy, int64) {
	var best C.Proxy
	bestScore := int64(math.MaxInt64)
	for _, p := range proxies {
		if p.Name() == exclude || !p.AliveForTestUrl(testUrl) {
			continue
		}
		if skipSuspect && r.isSuspect(p, testUrl, now) {
			continue
		}
		if s := r.score(p, testUrl); best == nil || s < bestScore {
			best, bestScore = p, s
		}
	}
	return best, bestScore
}

// selectFast replaces the upstream url-test choice:
//   - the current node is left at once when it is gone, dead or suspect;
//   - otherwise it is kept unless the best node scores better by more than tolerance.
func (r *rxURLTest) selectFast(testUrl string, tolerance uint16, proxies []C.Proxy, current C.Proxy) C.Proxy {
	now := time.Now()
	best, bestScore := r.best(testUrl, proxies, "", true, now)
	if best == nil { // only suspects are alive: a suspect beats a dead node
		best, bestScore = r.best(testUrl, proxies, "", false, now)
	}
	if best == nil { // all dead: upstream falls back to the first member
		return proxies[0]
	}

	if current != nil {
		for _, p := range proxies {
			if p.Name() != current.Name() {
				continue
			}
			if p.AliveForTestUrl(testUrl) && !r.isSuspect(p, testUrl, now) &&
				r.score(p, testUrl) <= bestScore+int64(tolerance) {
				return p
			}
			break
		}
	}
	return best
}

// recheckContext gives the retest its own time budget: the failed first test may have
// used up the caller's deadline. A caller cancellation still stops it. (go1.20: no
// context.WithoutCancel / AfterFunc.)
func recheckContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), rxRecheckKey{}, true), timeout)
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

// RecheckURLTest implements C.URLTestRechecker: called by Proxy.URLTest after a failed
// test through this group.
func (u *URLTest) RecheckURLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (uint16, bool) {
	r := u.rx
	if r == nil || !r.recheck || u.selected != "" {
		return 0, false
	}
	if ctx.Value(rxRecheckKey{}) != nil || errors.Is(ctx.Err(), context.Canceled) {
		return 0, false // no nested recheck; the caller is shutting down
	}

	failed := u.fast(false)
	r.markSuspect(failed.Name())
	defer u.fastSingle.Reset() // real traffic leaves the suspect at once

	next, _ := r.best(u.testUrl, u.GetProxies(false), failed.Name(), true, time.Now())
	if next == nil {
		log.Debugln("[rx] %s: test through %s failed, no other node to recheck", u.Name(), failed.Name())
		return 0, false
	}

	rctx, cancel := recheckContext(ctx, r.recheckTimeout)
	defer cancel()
	delay, err := next.URLTest(rctx, url, expectedStatus)
	if err != nil || !next.AliveForTestUrl(url) {
		log.Debugln("[rx] %s: test through %s failed, recheck through %s failed too", u.Name(), failed.Name(), next.Name())
		return 0, false
	}
	log.Infoln("[rx] %s: test through %s failed, recheck through %s ok (%d ms)", u.Name(), failed.Name(), next.Name(), delay)
	return delay, true
}
