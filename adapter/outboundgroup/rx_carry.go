package outboundgroup

// mihomo-rx (rx8): a configuration reload replaces every group by a new object. Without
// a hand-over the new fallback starts from nothing: a member degraded a moment ago is
// Unknown again, alive by its (new, empty) test history, and takes the traffic back
// until it is verified and degraded once more; its recover-hold restarts from that
// second degrade, and the backoff of a repeat offender is forgotten (lab,
// config-reload-short: 8 switches of CDN for one outage, 甲骨文 back 166 s after it
// ended).
//
// The tunnel retires each replaced group and hands its state to the group of the same
// name in the new configuration (C.RXHandOver). What is carried is plain values, copied
// under the old group's lock: member names, times and counters - no proxy, url-test or
// group object, so the old group is released as before.
//
// Carried, per member by name:
//   - the state (Good or Degraded) with the absolute times: degraded at, the hold (the
//     earliest return), recovered at, and the backoff level;
//   - a regression streak with the name of the node it was measured on: it goes on only
//     if the member's next regression round measures a node of that name (its url-test
//     chose it again), otherwise it starts over - a streak is of one path;
// and for the group: an active widespread cooldown (its absolute end), and the
// per-target avoidance (with failover on).
//
// Not carried: verifications, checks and relay plans in flight (they end with the old
// group; a verification's or check's result arriving later is dropped), proofs and cue
// counters (evidence of the last minute: new evidence is gathered again), refutations,
// a pin (upstream keeps it separately).
//
// The new group adopts a member's state the first time it sees the member (selection,
// plan, regression), by name: a member that is new, or renamed, starts fresh. A remote
// provider's members appear only once it is loaded, after the hand-over, so adoption is
// lazy; until then a carried degrade keeps the regression scheduler alive.
//
// Stale state (§12): the hand-over is discarded when the options it depends on changed
// (failover or degrade switched), and a member's carried state is discarded when it is
// adopted more than rxCarryMaxAge after it was taken: 5 x recover-hold (the longest
// hold, backoff level 2) plus rxBackoffReset (after which a backoff is forgotten anyway).
// A changed recover-hold recomputes the hold of a carried degrade from its level; a
// changed good-delay drops the carried streaks (they were measured against the old one).

import (
	"fmt"
	"sort"
	"strings"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// rxCarry is what a replaced group hands over: plain values only.
type rxCarry struct {
	failover, degrade bool
	goodDelay         time.Duration
	slowGood          time.Duration // rx8m
	recoverHold       time.Duration
	members           map[string]rxMemberCarry
	coolUntil         time.Time
	avoid             map[string]map[string]time.Time // target -> member name -> proven bad at
}

// rxMemberCarry is the carried state of one member.
type rxMemberCarry struct {
	taken       time.Time // when the old group's state was copied
	state       rxMemberState
	degradedAt  time.Time
	recoveredAt time.Time
	level       int
	hold        time.Duration
	badSince    time.Time
	lastBad     time.Time
	lastHold    time.Duration
	regLeaf     string // the node of the streak
	regPasses   int
	regDelays   []uint16
	slow        bool // rx8m: degraded as too slow
}

// rxCarryMaxAge is how long after it was taken a carried member state may be adopted.
func rxCarryMaxAge(recoverHold time.Duration) time.Duration {
	return 5*recoverHold + rxBackoffReset
}

// RXHandOver implements C.RXHandOver: next replaced f in a reload (same name). f is
// retired already; its state goes to next as plain values.
func (f *Fallback) RXHandOver(next C.ProxyAdapter) {
	n, ok := next.(*Fallback)
	if !ok || n == f || f.rx.st == nil || n.rx.st == nil {
		return
	}
	n.rx.st.adopt(f.rx.st.snapshot())
}

// snapshot copies the state a reload may carry.
func (s *rxFb) snapshot() *rxCarry {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &rxCarry{
		failover:    s.failover,
		degrade:     s.degrade,
		goodDelay:   s.goodDelay,
		slowGood:    s.slowGood,
		recoverHold: s.recoverHold,
		members:     make(map[string]rxMemberCarry, len(s.members)+len(s.inherited)),
		coolUntil:   s.coolUntil,
	}
	for name, mc := range s.inherited { // not adopted yet (a provider not loaded): passed on
		c.members[name] = mc
	}
	for name, m := range s.members {
		if m.state == rxUnknown && m.recoveredAt.IsZero() {
			continue
		}
		mc := rxMemberCarry{
			taken:       now,
			state:       m.state,
			degradedAt:  m.degradedAt,
			recoveredAt: m.recoveredAt,
			level:       m.level,
			hold:        m.hold,
			badSince:    m.badSince,
			lastBad:     m.lastBad,
			lastHold:    m.lastHold,
			slow:        m.slow && m.state == rxDegraded,
		}
		if m.state != rxDegraded || s.fixedHold { // a confirm in flight is not carried: nor is its episode
			mc.badSince, mc.lastBad = time.Time{}, time.Time{}
		}
		if m.state == rxDegraded && m.regPasses > 0 {
			switch {
			case m.reg.leaf != nil:
				mc.regLeaf = m.reg.leaf.Name()
			default:
				mc.regLeaf = m.regLeaf // carried before and not measured since
			}
			if mc.regLeaf != "" {
				mc.regPasses = m.regPasses
				mc.regDelays = append([]uint16(nil), m.regDelays...)
			}
		}
		c.members[name] = mc
	}
	if s.failover && len(s.avoid)+len(s.parked) > 0 {
		c.avoid = make(map[string]map[string]time.Time, len(s.avoid))
		put := func(target, name string, at time.Time) {
			if now.Sub(at) > rxTargetTTL {
				return
			}
			if c.avoid[target] == nil {
				c.avoid[target] = map[string]time.Time{}
			}
			if cur, ok := c.avoid[target][name]; !ok || cur.Before(at) {
				c.avoid[target][name] = at
			}
		}
		for target, ms := range s.avoid {
			for name, at := range ms {
				put(target, name, at)
			}
		}
		for name, ts := range s.parked { // a member still not seen: passed on
			for target, at := range ts {
				put(target, name, at)
			}
		}
	}
	return c
}

// adopt takes over a replaced group's state (see the file comment).
func (s *rxFb) adopt(c *rxCarry) {
	if c == nil {
		return
	}
	if c.failover != s.failover || c.degrade != s.degrade {
		log.Debugln("[SmartLite] %s: state of the previous config not carried over: failover or degrade changed", s.f.Name())
		return
	}
	now := s.now()
	maxAge := rxCarryMaxAge(s.recoverHold)
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	var notes []string
	degraded := false
	names := make([]string, 0, len(c.members))
	for name := range c.members {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		mc := c.members[name]
		if !s.degrade || now.Sub(mc.taken) > maxAge {
			continue
		}
		if mc.state == rxDegraded {
			if c.recoverHold != s.recoverHold { // the configured hold applies
				mc.hold = s.recoverHold * []time.Duration{2, 5, 10}[mc.level] / 2
			}
			degraded = true
		}
		if mc.slow && s.slowDelay == 0 { // rx8m switched off: it returns as any degraded member
			mc.slow = false
			mc.regLeaf, mc.regPasses, mc.regDelays = "", 0, nil
		}
		if c.goodDelay != s.goodDelay || (mc.slow && c.slowGood != s.slowGood) { // a streak measured against another limit
			mc.regLeaf, mc.regPasses, mc.regDelays = "", 0, nil
		}
		if s.inherited == nil {
			s.inherited = map[string]rxMemberCarry{}
		}
		s.inherited[name] = mc
		probe := rxMember{level: mc.level, hold: mc.hold, badSince: mc.badSince, lastBad: mc.lastBad}
		checks, _ := s.roundsLocked(&probe)
		if note := mc.note(now, s.holdLocked(&probe), checks); note != "" {
			notes = append(notes, name+" "+note)
		}
	}
	if s.degrade && c.coolUntil.After(now) {
		s.coolUntil = c.coolUntil
		notes = append(notes, fmt.Sprintf("widespread cooldown (%ds left)", rxCeilSeconds(c.coolUntil.Sub(now))))
	}
	avoided := 0
	if s.failover {
		// parked by member name (its provider may not be loaded yet, and observe drops
		// the active entries of names it does not see), merged when the member is seen
		for target, ms := range c.avoid {
			for name, at := range ms {
				if now.Sub(at) > rxTargetTTL {
					continue
				}
				if s.parked == nil {
					s.parked = map[string]map[string]time.Time{}
				}
				if s.parked[name] == nil {
					s.parked[name] = map[string]time.Time{}
				}
				s.parked[name][target] = at
				avoided++
			}
		}
	}
	if avoided > 0 {
		notes = append(notes, fmt.Sprintf("%d per-target avoidance(s)", avoided))
	}
	start := degraded && s.needSchedulerLocked()
	s.mu.Unlock()
	if len(notes) > 0 {
		log.Infoln("[SmartLite] %s: state carried over from the previous config: %s", s.f.Name(), strings.Join(notes, "; "))
	}
	if start {
		go s.schedule()
	}
}

// note describes a carried member state worth a log line ("" for a plain Good).
func (mc rxMemberCarry) note(now time.Time, hold time.Duration, checks int) string {
	var parts []string
	if mc.state == rxDegraded {
		if left := mc.degradedAt.Add(hold).Sub(now); left > 0 {
			parts = append(parts, fmt.Sprintf("degraded (back in %ds at the earliest)", rxCeilSeconds(left)))
		} else {
			parts = append(parts, "degraded (hold over)")
		}
		if mc.regPasses > 0 {
			parts = append(parts, fmt.Sprintf("regression %d/%d on %s", mc.regPasses, checks, mc.regLeaf))
		}
	}
	if mc.level > 0 {
		parts = append(parts, fmt.Sprintf("backoff %d", mc.level))
	}
	return strings.Join(parts, ", ")
}

func rxCeilSeconds(d time.Duration) int {
	return int((d + time.Second - 1) / time.Second)
}

// adoptLocked gives p the state carried for its name, if any (once; a stale one is
// dropped).
func (s *rxFb) adoptLocked(p C.Proxy) *rxMember {
	s.mergeParkedLocked(p.Name(), s.now())
	mc, ok := s.inherited[p.Name()]
	if !ok {
		return nil
	}
	delete(s.inherited, p.Name())
	if s.now().Sub(mc.taken) > rxCarryMaxAge(s.recoverHold) {
		return nil
	}
	m := &rxMember{
		p:           p,
		state:       mc.state,
		degradedAt:  mc.degradedAt,
		recoveredAt: mc.recoveredAt,
		level:       mc.level,
		hold:        mc.hold,
		badSince:    mc.badSince,
		lastBad:     mc.lastBad,
		lastHold:    mc.lastHold,
		regLeaf:     mc.regLeaf,
		regPasses:   mc.regPasses,
		regDelays:   mc.regDelays,
		slow:        mc.slow,
	}
	s.members[p.Name()] = m
	return m
}

// mergeParkedLocked makes the carried per-target avoidance of member name active, with
// its original time (TTL) and within the store's capacity.
func (s *rxFb) mergeParkedLocked(name string, now time.Time) {
	ts, ok := s.parked[name]
	if !ok {
		return
	}
	delete(s.parked, name)
	for target, at := range ts {
		if now.Sub(at) > rxTargetTTL {
			continue
		}
		if cur, ok := s.avoid[target][name]; ok && !cur.Before(at) {
			continue
		}
		s.markAvoidLocked(target, name, at)
	}
}

// sweepCarriedLocked drops carried state past its age: members not adopted within
// rxCarryMaxAge, parked avoidance past rxTargetTTL (from observe and the scheduler).
func (s *rxFb) sweepCarriedLocked(now time.Time) {
	if len(s.inherited) > 0 {
		maxAge := rxCarryMaxAge(s.recoverHold)
		for name, mc := range s.inherited {
			if now.Sub(mc.taken) > maxAge {
				delete(s.inherited, name)
			}
		}
	}
	for name, ts := range s.parked {
		for target, at := range ts {
			if now.Sub(at) > rxTargetTTL {
				delete(ts, target)
			}
		}
		if len(ts) == 0 {
			delete(s.parked, name)
		}
	}
}

// carriedDegradedLocked reports whether a carried, not yet adopted, member is degraded
// (and not stale): the regression scheduler waits for it.
func (s *rxFb) carriedDegradedLocked() bool {
	maxAge := rxCarryMaxAge(s.recoverHold)
	now := s.now()
	for name, mc := range s.inherited {
		if now.Sub(mc.taken) > maxAge {
			delete(s.inherited, name)
			continue
		}
		if mc.state == rxDegraded {
			return true
		}
	}
	return false
}
