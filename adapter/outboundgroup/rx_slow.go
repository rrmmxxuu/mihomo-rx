package outboundgroup

// mihomo-rx (rx8m): too slow. Elsewhere a fallback member is bad only when it fails (no
// reply, a failed test, over 2 x good-delay cold); a member that answers, slowly, keeps
// the traffic. With slow-delay set (and degrade), the member carrying the group's traffic
// - the first eligible one - is also degraded when it is too slow:
//
//   - a cue: its newest regular test (on the scale of the group tests: UnifiedDelay
//     when set, as the panel) took more than slow-delay;
//   - a check measures every node of the member (all of a url-test's, the member's one
//     path else), on the same scale. One within slow-delay clears it: a url-test member
//     whose current node is over slow-delay takes that node (rxCommitLeaf) when a second
//     measurement rxSlowConfirm later finds its node still over slow-delay and one within
//     it (at peak a probe now and then takes several times the node's usual delay, the
//     next one fine); the member keeps the traffic. Nothing is degraded while one of its
//     nodes is usable;
//   - else the member the traffic would go to next (the next eligible one) is measured
//     on its next connection's node: over slow-good-delay (default 3/5 of slow-delay),
//     nothing happens (a slowdown everywhere: moving gains nothing, 30 s quiet);
//   - rxSlowConfirm later every node is measured again, and the next member: still every
//     node over slow-delay and the next within slow-good-delay, the member is degraded
//     ("too slow"), with the hold and backoff of any degrade (a hold of recover-hold at
//     level 0, recover-checks rounds: a slowdown is no blip).
//
// It returns as any degraded member, except that a round passes only within
// slow-good-delay, measured on the same scale (the gap between the two limits keeps it
// from flapping). After a check that did not degrade it, a member is not checked again
// for rxSlowQuiet. A pin, a widespread cooldown or a verification running stops all of it.
//
// A node's measurement serves every group for rxSlowShare (the members of several
// fallbacks are the same url-tests), so a check costs each node one probe whichever
// groups ask.

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	rxSlowConfirm      = 10 * time.Second // the second measurement of a too-slow check
	rxSlowQuiet        = 30 * time.Second // after a check that did not degrade
	rxSlowShare        = 5 * time.Second  // a node's measurement serves every group this long
	rxSlowProbeTimeout = 3 * time.Second  // as the group tests (timeout 3000): slower is over slow-delay anyway
	rxSlowMaxNodes     = 64               // of one member (the router's 甲骨文 has 44): every one is measured
	rxSlowParallel     = 8                // probes of one member's scan at a time
)

// rxSlowCue looks at the member carrying the traffic (s.observe, degrade on): its newest
// regular test over slow-delay, and not checked lately, starts a check.
func (s *rxFb) rxSlowCue(proxies []C.Proxy, now time.Time) {
	if s.slowDelay <= 0 {
		return
	}
	views := s.views(proxies)
	s.mu.Lock()
	if s.retired || s.f.selected != "" || s.coolingLocked(now) {
		s.mu.Unlock()
		return
	}
	var m C.Proxy
	var next bool
	for _, v := range views {
		if !s.eligibleLocked(v, "", now) {
			continue
		}
		if m == nil {
			m = v.p
			continue
		}
		next = true
		break
	}
	s.mu.Unlock()
	if m == nil || !next {
		return
	}
	hist := rxHistoryFor(m, s.f.testUrl)
	if len(hist) == 0 {
		return
	}
	last := hist[len(hist)-1]
	if last.Delay == 0 || time.Duration(last.Delay)*time.Millisecond <= s.slowDelay {
		return
	}
	s.mu.Lock()
	ms := s.memberLocked(m)
	start := !s.retired && !ms.slowRun && !ms.verifying && ms.state != rxDegraded &&
		last.Time.After(ms.slowSeen) && now.Sub(ms.slowAt) >= rxSlowQuiet
	if start {
		ms.slowRun, ms.slowSeen = true, last.Time
		s.wg.Add(1)
	}
	gen := s.gen
	s.mu.Unlock()
	if start {
		log.Debugln("[SmartLite] %s: %s's test took %d ms (slow-delay %d): checking its nodes",
			s.f.Name(), m.Name(), last.Delay, s.slowDelay.Milliseconds())
		go s.slowCheck(m, gen)
	}
}

// rxSlowNode is one node of a member, measured.
type rxSlowNode struct {
	leaf  C.Proxy
	delay uint16
	err   error
}

func (n rxSlowNode) within(limit time.Duration) bool {
	return n.err == nil && n.delay != 0 && time.Duration(n.delay)*time.Millisecond <= limit
}

func (n rxSlowNode) String() string {
	if n.err != nil || n.delay == 0 {
		return n.leaf.Name() + " failed"
	}
	return fmt.Sprintf("%s %d ms", n.leaf.Name(), n.delay)
}

// slowNodes measures every node of member m (a url-test's members, else its one path),
// fastest first.
func (s *rxFb) slowNodes(m C.Proxy) []rxSlowNode {
	var leaves []C.Proxy
	if u, ok := m.Adapter().(*URLTest); ok {
		leaves = u.GetProxies(false)
		if len(leaves) > rxSlowMaxNodes {
			leaves = leaves[:rxSlowMaxNodes]
		}
	} else {
		leaves = []C.Proxy{rxUnwrapLeaf(m)}
	}
	out := make([]rxSlowNode, len(leaves))
	var wg sync.WaitGroup
	sem := make(chan struct{}, rxSlowParallel)
	for i, l := range leaves {
		i, l := i, l
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			d, err := s.uprobe(s.ctx, l)
			out[i] = rxSlowNode{leaf: l, delay: d, err: err}
		}()
	}
	wg.Wait()
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i].within(rxSlowProbeTimeout), out[j].within(rxSlowProbeTimeout)
		if a != b {
			return a
		}
		return a && out[i].delay < out[j].delay
	})
	return out
}

// slowNext is the member the traffic would go to after m (the next eligible one), and
// its next connection's node measured; nil when there is none.
func (s *rxFb) slowNext(m C.Proxy) (C.Proxy, rxSlowNode) {
	proxies := s.f.GetProxies(false)
	views := s.views(proxies)
	now := s.now()
	var next C.Proxy
	s.mu.Lock()
	after := false
	for _, v := range views {
		if v.p == m {
			after = true
			continue
		}
		if after && s.eligibleLocked(v, "", now) {
			next = v.p
			break
		}
	}
	s.mu.Unlock()
	if next == nil {
		return nil, rxSlowNode{}
	}
	leaf := s.firstPath(next).leaf
	d, err := s.uprobe(s.ctx, leaf)
	return next, rxSlowNode{leaf: leaf, delay: d, err: err}
}

// slowUsable looks at a measurement of m's nodes: usable, one is within slow-delay; and
// when m is a url-test on a node over slow-delay (cur), it would take the fastest one.
func (s *rxFb) slowUsable(m C.Proxy, nodes []rxSlowNode) (usable bool, cur C.Proxy) {
	if len(nodes) == 0 || !nodes[0].within(s.slowDelay) {
		return false, nil
	}
	u, ok := m.Adapter().(*URLTest)
	if !ok {
		return true, nil
	}
	cur = u.rxFirstLeaf()
	if cur == nil || cur == nodes[0].leaf {
		return true, nil
	}
	for _, n := range nodes {
		if n.leaf == cur && n.within(s.slowDelay) {
			return true, nil // its own node is fine now
		}
	}
	return true, cur
}

// slowMove: url-test member m, measured on cur over slow-delay before (prev) and again
// now (nodes), with a node within slow-delay now, takes the fastest one. One measurement
// is not enough: at peak a node's probe now and then takes several times its usual
// delay, and the next one is usually fine again.
// It moves only from was, the node it was on at the first measurement, measured over
// slow-delay both times, and only while the check's group generation holds (a pin or a
// reload during the wait stops it).
func (s *rxFb) slowMove(m C.Proxy, gen uint64, was C.Proxy, prev, nodes []rxSlowNode) {
	usable, cur := s.slowUsable(m, nodes)
	if !usable || cur == nil || cur != was {
		return
	}
	p, n := rxSlowFind(prev, cur), rxSlowFind(nodes, cur)
	if p == nil || p.within(s.slowDelay) || n == nil {
		return // not measured slow twice
	}
	s.mu.Lock()
	stale := s.retired || s.gen != gen || s.f.selected != ""
	s.mu.Unlock()
	if stale {
		return
	}
	u := m.Adapter().(*URLTest)
	best := nodes[0]
	if u.rxCommitLeaf(best.leaf) && u.rxFirstLeaf() == best.leaf {
		log.Infoln("[SmartLite] %s: %s too slow on %s (%s, then %s), its node %s: switched to it",
			s.f.Name(), m.Name(), cur.Name(), rxSlowOf(prev, cur), rxSlowOf(nodes, cur), best)
	}
}

func rxSlowFind(nodes []rxSlowNode, leaf C.Proxy) *rxSlowNode {
	for i := range nodes {
		if nodes[i].leaf == leaf {
			return &nodes[i]
		}
	}
	return nil
}

// slowBest is a regression round's look at a url-test member degraded as too slow: its
// fastest node within slow-good-delay, its current one not, becomes its choice. It
// reports whether the choice changed.
func (s *rxFb) slowBest(m C.Proxy) bool {
	u, ok := m.Adapter().(*URLTest)
	if !ok {
		return false
	}
	nodes := s.slowNodes(m)
	cur := u.rxFirstLeaf()
	if len(nodes) == 0 || !nodes[0].within(s.slowGood) || nodes[0].leaf == cur {
		return false
	}
	for _, n := range nodes {
		if n.leaf == cur && n.within(s.slowGood) {
			return false
		}
	}
	return u.rxCommitLeaf(nodes[0].leaf) && u.rxFirstLeaf() == nodes[0].leaf
}

func rxSlowOf(nodes []rxSlowNode, leaf C.Proxy) string {
	n := rxSlowFind(nodes, leaf)
	switch {
	case n == nil:
		return "not measured"
	case n.err != nil || n.delay == 0:
		return "failed"
	}
	return fmt.Sprintf("%d ms", n.delay)
}

func rxSlowList(nodes []rxSlowNode) string {
	parts := make([]string, len(nodes))
	for i, n := range nodes {
		parts[i] = n.String()
	}
	return strings.Join(parts, ", ")
}

// slowCheck is one too-slow check of member m (see the top of the file).
func (s *rxFb) slowCheck(m C.Proxy, gen uint64) {
	defer s.wg.Done()
	degraded := false
	defer func() {
		s.mu.Lock()
		if ms := s.peekLocked(m); ms != nil {
			ms.slowRun = false
			if !degraded {
				ms.slowAt = s.now()
			}
		}
		s.mu.Unlock()
	}()
	first := s.slowNodes(m)
	if s.ctx.Err() != nil {
		return
	}
	usable, was := s.slowUsable(m, first)
	if usable {
		// its url-test on a node over slow-delay: moved only when a second measurement,
		// rxSlowConfirm later, finds that node still over it
		if was != nil && s.slowWait(rxSlowConfirm) {
			again := s.slowNodes(m)
			if s.ctx.Err() == nil {
				s.slowMove(m, gen, was, first, again)
			}
		}
		return
	}
	if u, ok := m.Adapter().(*URLTest); ok {
		was = u.rxFirstLeaf() // every node over slow-delay, this one too
	}
	next, nr := s.slowNext(m)
	if next == nil || !nr.within(s.slowGood) {
		ctl := "none"
		if next != nil {
			ctl = next.Name() + " " + rxSlowOf([]rxSlowNode{nr}, nr.leaf)
		}
		log.Debugln("[SmartLite] %s: %s too slow [%s], but the next member is not faster (%s): stays",
			s.f.Name(), m.Name(), rxSlowList(first), ctl)
		return
	}
	if !s.slowWait(rxSlowConfirm) {
		return
	}
	again := s.slowNodes(m)
	if s.ctx.Err() != nil {
		return
	}
	if usable, _ := s.slowUsable(m, again); usable {
		s.slowMove(m, gen, was, first, again)
		return
	}
	next2, nr2 := s.slowNext(m)
	if next2 == nil || !nr2.within(s.slowGood) {
		return
	}
	detail := fmt.Sprintf("every node over %d ms twice [%s], then [%s]; next %s %d ms",
		s.slowDelay.Milliseconds(), rxSlowList(first), rxSlowList(again), next2.Name(), nr2.delay)

	now := s.now()
	s.mu.Lock()
	ms := s.peekLocked(m)
	if ms == nil || s.retired || s.gen != gen || s.f.selected != "" || s.coolingLocked(now) ||
		ms.state == rxDegraded || ms.verifying || !rxIsMember(m, s.f.GetProxies(false)) {
		s.mu.Unlock()
		return
	}
	// a slowdown is no blip: the hold of recover-hold and the full recover-checks rounds
	// at level 0 (rxEffectiveHold, roundsLocked)
	span := s.recoverHold / 2
	if span < rxShortOutage {
		span = rxShortOutage
	}
	ms.badSince, ms.lastBad = now.Add(-span), now
	ms.slow = true
	degraded = true
	s.degradeNowLocked(m, ms, "too slow", detail, now)
}

// --- shared measurements --------------------------------------------------------------

type rxSlowKey struct {
	p   C.Proxy
	url string
}

type rxSlowEntry struct {
	done  chan struct{}
	at    time.Time
	delay uint16
	err   error
}

var rxSlowCache = struct {
	mu sync.Mutex
	m  map[rxSlowKey]*rxSlowEntry
}{m: map[rxSlowKey]*rxSlowEntry{}}

// rxSlowShared is adapter.RXProbe of node p, one at a time per node: a measurement
// started or finished within rxSlowShare serves every caller.
func rxSlowShared(ctx context.Context, p C.Proxy, url string, expected utils.IntRanges[uint16]) (uint16, error) {
	k := rxSlowKey{p, url}
	now := time.Now()
	rxSlowCache.mu.Lock()
	e := rxSlowCache.m[k]
	if e == nil || now.Sub(e.at) > rxSlowShare {
		for key, old := range rxSlowCache.m {
			if now.Sub(old.at) > rxSlowShare {
				select {
				case <-old.done:
					delete(rxSlowCache.m, key)
				default:
				}
			}
		}
		e = &rxSlowEntry{done: make(chan struct{}), at: now}
		rxSlowCache.m[k] = e
		rxSlowCache.mu.Unlock()
		pctx, cancel := context.WithTimeout(context.Background(), rxSlowProbeTimeout)
		e.delay, e.err = adapter.RXProbe(pctx, p, url, expected)
		cancel()
		close(e.done)
	} else {
		rxSlowCache.mu.Unlock()
	}
	select {
	case <-e.done:
		return e.delay, e.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}
