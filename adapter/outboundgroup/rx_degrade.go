package outboundgroup

// mihomo-rx (rx8): member states of a fallback group with degrade: true.
//
// Nothing degrades a member by itself: every cue only starts a verification.
//
// Cues: member cues of the relay (rx_relay.go) for 2 services (registrable domains) or 3
// targets counting IP prefixes within a minute; group-wide notices of an inner rx
// url-test (cascade guard, a completed test round with every member failing, a recheck
// failing twice); the group's own regular test of the member failing, or taking more
// than 2 x good-delay twice in a row (one slow test is a spike) - which also covers
// upstream's dial-failure health checks.
//
// Verification: one at a time per member; while it runs the member is "suspect" and
// new connections start at the next member. Its nodes are fixed for the round (the
// url-test member's choice and other node, else the member's one path) and measured
// once each, cold; bad = failed, timed out, wrong status or over 2 x good-delay. All
// bad (2/2, or 1/1 for one path) and a later member passing as control (the member
// that just rescued a connection first, then the later ones one by one) degrades the
// member. Anything else - a node passing, no control passing, the round outdated -
// changes nothing, and the same member is not verified again for a minute.
//
// Widespread cooldown: a verification that found the member bad and none of the later
// members it could be compared with passing (a widespread problem: everything is slow,
// say) starts a cooldown of the group (rxWidespreadCooldown). Meanwhile cues start no
// verification - so new connections stay on the normal pick - and the relay's proofs
// blame nobody (no per-target avoidance, no charge of a url-test's node); the member's
// avoidances of the last minute are taken back. A cue only checks, at most every
// rxCooldownCheckEvery, whether a later member passes now: one measured within
// good-delay (a healthy path, which a widespread slowdown does not have) ends the
// cooldown and the member is verified at once, so a real outage that starts during a
// slowdown is still caught; none passing extends the cooldown. Per-connection relay goes
// on as always.
//
// Regression: every recover-interval each degraded member (front members first, at most
// two probes of the group at a time) is measured on the node its next connection would
// use; a change of that node restarts the count. It returns (Good) once recover-hold
// has passed and recover-checks rounds in a row passed (success, the right status,
// within good-delay); a failed round or a new cue resets the count, not the hold. On
// return the url-test member makes that node its next choice. The ticker exists only
// while a member is degraded and stops with the configuration (RXRetire).
//
// Target handshake (§17): a 204 passing says nothing of full-size segments (a PMTU
// blackhole passes it). A member still avoided for two or more domains also completes
// one TLS handshake with the newest of those targets, through the path that passed, at
// the confirm and in every passing regression round; failing, it is still bad.

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// --- waiting registry -------------------------------------------------------------

// addWaiting registers attempt a on member p. It reports false when p is degraded
// already: a degrade advances the attempts registered when it happens, so one that
// registers after it (its plan taken before) must advance by itself.
func (s *rxFb) addWaiting(p C.Proxy, a *rxAttempt) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.waiting[p.Name()]
	if set == nil {
		set = map[*rxAttempt]struct{}{}
		s.waiting[p.Name()] = set
	}
	set[a] = struct{}{}
	m := s.peekLocked(p)
	return !(s.degrade && m != nil && m.state == rxDegraded)
}

func (s *rxFb) removeWaiting(name string, a *rxAttempt) {
	s.mu.Lock()
	if set := s.waiting[name]; set != nil {
		delete(set, a)
		if len(set) == 0 {
			delete(s.waiting, name)
		}
	}
	s.mu.Unlock()
}

func (s *rxFb) genIs(gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen == gen && !s.retired
}

// --- bounded maps -----------------------------------------------------------------

// markAvoidLocked records that member name failed for target; the store holds at most
// rxMaxTargets targets, the stalest evicted.
func (s *rxFb) markAvoidLocked(target, name string, now time.Time) {
	members := s.avoid[target]
	if members == nil {
		if len(s.avoid) >= rxMaxTargets {
			s.pruneAvoidLocked(now, nil)
		}
		if len(s.avoid) >= rxMaxTargets {
			var oldest string
			var oldestAt time.Time
			for t, m := range s.avoid {
				newest := time.Time{}
				for _, at := range m {
					if at.After(newest) {
						newest = at
					}
				}
				if oldest == "" || newest.Before(oldestAt) {
					oldest, oldestAt = t, newest
				}
			}
			delete(s.avoid, oldest)
			delete(s.avoidAddr, oldest)
		}
		members = map[string]time.Time{}
		s.avoid[target] = members
	}
	members[name] = now
}

// pruneAvoidLocked drops expired entries and, when names is set, entries of members
// that are gone.
func (s *rxFb) pruneAvoidLocked(now time.Time, names map[string]struct{}) {
	for t, m := range s.avoid {
		for name, at := range m {
			_, member := names[name]
			if now.Sub(at) > rxTargetTTL || (names != nil && !member) {
				delete(m, name)
				s.unAddrLocked(t, name)
			}
		}
		if len(m) == 0 {
			delete(s.avoid, t)
		}
	}
}

// unAddrLocked drops the handshake sample of an avoidance entry that goes.
func (s *rxFb) unAddrLocked(target, name string) {
	if a := s.avoidAddr[target]; a != nil {
		delete(a, name)
		if len(a) == 0 {
			delete(s.avoidAddr, target)
		}
	}
}

// --- cues ---------------------------------------------------------------------------

// observe looks at the newest regular test sample of every member, at most once per
// observeInterval: a failure or a slow test is a cue; a passing one makes an Unknown
// member Good. It also prunes state of members that are gone.
func (s *rxFb) observe(proxies []C.Proxy) {
	now := s.now()
	s.mu.Lock()
	if now.Sub(s.lastObserve) < s.observeInterval || s.retired {
		s.mu.Unlock()
		return
	}
	s.lastObserve = now
	coolOver := s.expireCoolLocked(now)
	names := make(map[string]struct{}, len(proxies))
	inner := make(map[*URLTest]struct{})
	for _, p := range proxies {
		names[p.Name()] = struct{}{}
		if u, ok := p.Adapter().(*URLTest); ok {
			inner[u] = struct{}{}
		}
	}
	var gone []*URLTest // url-tests that left the group: no more notices from them
	for u := range s.listening {
		if _, ok := inner[u]; !ok {
			delete(s.listening, u)
			gone = append(gone, u)
		}
	}
	for name, m := range s.members {
		if _, ok := names[name]; !ok {
			delete(s.members, name)
			continue
		}
		m.proofs = rxPruneProofs(m.proofs, now, s.memberProofTTL)
	}
	s.pruneAvoidLocked(now, names)
	s.sweepCarriedLocked(now)
	degrade := s.degrade
	s.mu.Unlock()
	if coolOver {
		s.logCoolOver()
	}
	if degrade {
		s.confirmDue()
	}
	for _, u := range gone {
		u.rxUnlisten(s)
	}
	if !degrade {
		return
	}

	type cue struct {
		p   C.Proxy
		why string
	}
	var cues []cue
	threshold := uint16(min64(int64(2*s.goodDelay/time.Millisecond), 0xffff))
	for _, p := range proxies {
		hist := rxHistoryFor(p, s.f.testUrl)
		if len(hist) == 0 {
			continue
		}
		last := hist[len(hist)-1]
		var prev *C.DelayHistory
		if len(hist) > 1 {
			prev = &hist[len(hist)-2]
		}
		s.mu.Lock()
		m := s.memberLocked(p)
		fresh := last.Time.After(m.lastSample)
		if fresh {
			m.lastSample = last.Time
			if last.Delay != 0 && last.Delay <= threshold && !m.verifying && m.state != rxDegraded &&
				last.Time.After(m.epEnd) && !last.Time.After(now) {
				m.epEnd = last.Time // a passing test: earlier evidence belongs to an ended episode
			}
			switch {
			case last.Delay == 0:
				cues = append(cues, cue{p, "its test failed"})
			case last.Delay > threshold && prev != nil && (prev.Delay == 0 || prev.Delay > threshold):
				cues = append(cues, cue{p, fmt.Sprintf("its test took %d ms, the one before %s", last.Delay, rxSampleText(*prev))})
			case last.Delay > threshold: // one slow test is a spike: the next one tells
			case m.state == rxUnknown && !m.verifying:
				m.state = rxGood
			}
		}
		s.mu.Unlock()
	}
	for _, c := range cues {
		s.cue(c.p, c.why, nil)
	}
	s.rxSlowCue(proxies, now) // rx8m (rx_slow.go)
}

func rxSampleText(h C.DelayHistory) string {
	if h.Delay == 0 {
		return "failed"
	}
	return fmt.Sprintf("%d ms", h.Delay)
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func rxPruneProofs(proofs []rxProof, now time.Time, ttl time.Duration) []rxProof {
	i := 0
	for i < len(proofs) && now.Sub(proofs[i].at) > ttl {
		i++
	}
	if i == 0 {
		return proofs
	}
	if i == len(proofs) {
		return nil
	}
	return append([]rxProof(nil), proofs[i:]...)
}

// memberProof: the relay proved member m bad for one connection to target (a later
// member answered, m's attempts gave no reply up to the plan's deadline or failed
// outright). m is avoided for that target for 10 minutes - not in a widespread cooldown,
// when nobody is blamed - and its connections to that target unanswered right now are
// closed (rx8l, rx_stall.go). (The connection gave its member cue already: a proof is a cue.)
// addr is the connection's host:port when the target is a domain that answered TLS
// (rxShakeAddr), kept with the avoidance for the target handshake (§17); "" for none.
func (s *rxFb) memberProof(m C.Proxy, target, addr string, rescuer C.Proxy) {
	now := s.now()
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	cool := s.coolingLocked(now)
	if !cool {
		s.proveLocked(target, m.Name(), addr, now)
	}
	s.mu.Unlock()
	if cool {
		log.Debugln("[SmartLite] %s: %s failed for %s, not avoided: widespread problem", s.f.Name(), m.Name(), target)
		return
	}
	log.Infoln("[SmartLite] %s: %s failed for %s, avoiding it for that target", s.f.Name(), m.Name(), target)
	s.closeUnansweredTo(m, target)
}

// proveLocked is a member proof's avoidance of target for member name, with addr as its
// handshake sample (§17; "" for none).
func (s *rxFb) proveLocked(target, name, addr string, now time.Time) {
	s.markAvoidLocked(target, name, now)
	if addr != "" && !rxIsPrefixKey(target) {
		if s.avoidAddr[target] == nil {
			s.avoidAddr[target] = map[string]string{}
		}
		s.avoidAddr[target][name] = addr
	} else if a := s.avoidAddr[target]; a != nil {
		// the avoidance is renewed by a proof without a TLS sample: the old sample
		// would pass for one as new as the avoidance
		delete(a, name)
		if len(a) == 0 {
			delete(s.avoidAddr, target)
		}
	}
}

// memberCue: the relay found member m's attempts for one connection to target without a
// reply within their budgets (or failed) while a later member answered. Cues for several
// services within a minute start a verification (in a widespread cooldown: a check).
// rescuer is nil for the stall detector's cues (rx_stall.go).
func (s *rxFb) memberCue(m C.Proxy, target string, rescuer C.Proxy) {
	now := s.now()
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	ms := s.memberLocked(m)
	ms.proofs = rxPruneProofs(ms.proofs, now, s.memberProofTTL)
	ms.proofs = append(ms.proofs, rxProof{target: target, at: now})
	if len(ms.proofs) > rxMemberProofsMax {
		ms.proofs = append([]rxProof(nil), ms.proofs[len(ms.proofs)-rxMemberProofsMax:]...)
	}
	domains, ips := 0, 0
	seen := map[string]struct{}{}
	for _, p := range ms.proofs {
		if _, ok := seen[p.target]; ok {
			continue
		}
		seen[p.target] = struct{}{}
		if rxIsPrefixKey(p.target) {
			ips++
		} else {
			domains++
		}
	}
	degrade := s.degrade
	s.mu.Unlock()
	if rescuer != nil {
		log.Debugln("[SmartLite] %s: %s gave no reply for %s in time, %s did", s.f.Name(), m.Name(), target, rescuer.Name())
	} else {
		log.Debugln("[SmartLite] %s: %s stalled for %s", s.f.Name(), m.Name(), target)
	}
	if degrade && (domains >= rxEscalateTargets || domains+ips >= rxEscalateIPTargets) {
		s.cue(m, fmt.Sprintf("failed for %d targets", domains+ips), rescuer)
	}
}

// rxInnerCue implements rxCueListener: group-wide trouble of an inner url-test member.
func (s *rxFb) rxInnerCue(u *URLTest, cue string) {
	for _, p := range s.f.GetProxies(false) {
		if p.Adapter() == u {
			s.cue(p, cue, nil)
			return
		}
	}
}

// cue starts a verification of m unless one runs, one did not confirm a minute ago, m
// is degraded (then the cue resets its regression count) or a pin is set. In a
// widespread cooldown it starts a check instead (at most one per rxCooldownCheckEvery).
func (s *rxFb) cue(m C.Proxy, why string, rescuer C.Proxy) {
	if !s.degrade {
		return
	}
	stalls := s.stalling(m) != nil // before the lock: it reads m's current node
	now := s.now()
	s.mu.Lock()
	if s.retired || s.f.selected != "" {
		s.mu.Unlock()
		return
	}
	ms := s.memberLocked(m)
	if ms.state == rxDegraded {
		if ms.regPasses > 0 {
			log.Debugln("[SmartLite] %s: %s %s: regression count reset", s.f.Name(), m.Name(), why)
		}
		ms.regPasses, ms.regDelays = 0, nil
		ms.lastBad = now
		s.mu.Unlock()
		return
	}
	if ms.verifying {
		if ms.confirm != nil { // taken up when the confirm ends without a degrade
			ms.heldCue, ms.heldBy = why, rescuer
		}
		s.mu.Unlock()
		return
	}
	coolOver := s.expireCoolLocked(now)
	if s.coolingLocked(now) {
		check := !s.checking && now.Sub(s.lastCheck) >= s.checkEvery
		if check {
			s.checking, s.lastCheck = true, now
			s.wg.Add(1)
		}
		s.mu.Unlock()
		if check {
			log.Debugln("[SmartLite] %s: %s %s: widespread cooldown, checking the later members", s.f.Name(), m.Name(), why)
			go s.check(m, why, rescuer)
		}
		return
	}
	// the quiet holds against what the refutation weighed: a member stalling now that
	// was not then is verified at once (stalling fails a verification, rx_stall.go)
	if !ms.refutedAt.IsZero() && now.Sub(ms.refutedAt) < s.reverifyQuiet &&
		(ms.refutedStalls || !stalls) {
		s.mu.Unlock()
		if coolOver {
			s.logCoolOver()
		}
		return
	}
	start := s.enqueueLocked(ms, m, why, rescuer)
	s.mu.Unlock()
	if coolOver {
		s.logCoolOver()
	}
	log.Debugln("[SmartLite] %s: %s %s: verifying", s.f.Name(), m.Name(), why)
	if start {
		go s.verifyWorker()
	}
}

// enqueueLocked queues a verification of m; it reports whether the caller must start a
// worker for it.
func (s *rxFb) enqueueLocked(ms *rxMember, m C.Proxy, why string, rescuer C.Proxy) bool {
	ms.verifying = true // suspect from now on, also while it waits in the queue
	ms.verifyID++
	// the episode's first evidence: this cue, or a member proof of it before (one after
	// the end of the last episode)
	ms.badSince = s.now()
	for _, p := range ms.proofs {
		if p.at.After(ms.epEnd) && p.at.Before(ms.badSince) {
			ms.badSince = p.at
			break
		}
	}
	s.vqueue = append(s.vqueue, rxVerifyJob{m: m, id: ms.verifyID, gen: s.gen, coolGen: s.coolGen.Load(), why: why, rescuer: rescuer})
	start := s.vrunning < rxVerifyParallel
	if start {
		s.vrunning++
		s.wg.Add(1)
	}
	return start
}

// --- widespread cooldown ------------------------------------------------------------

func (s *rxFb) coolingLocked(now time.Time) bool {
	return !s.coolUntil.IsZero() && now.Before(s.coolUntil)
}

// cooling reports whether the group is in a widespread cooldown: nobody is blamed.
// coolingGen is cooling, with the cooldown generation it was read in.
func (s *rxFb) coolingGen() (bool, uint64) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.coolingLocked(now), s.coolGen.Load()
}

// coolStartLocked starts a widespread cooldown's generation: verifications and confirms
// begun before are void, their members no longer suspect. It returns how many members
// it cleared.
func (s *rxFb) coolStartLocked(now time.Time) int {
	s.coolGen.Add(1)
	n := 0
	for _, ms := range s.members {
		if !ms.verifying && ms.confirm == nil {
			continue
		}
		ms.verifying, ms.confirm = false, nil // its queued or running verification: dropped by the generation
		ms.heldCue, ms.heldBy = "", nil
		if ms.state != rxDegraded {
			ms.epEnd, ms.badSince, ms.lastBad = now, time.Time{}, time.Time{}
		}
		n++
	}
	s.armConfirmLocked(now)
	return n
}

// armConfirmLocked keeps the group's one confirm timer on the earliest pending confirm
// (none pending or retired: stopped).
func (s *rxFb) armConfirmLocked(now time.Time) {
	var next time.Time
	if !s.retired {
		for _, ms := range s.members {
			if c := ms.confirm; c != nil && !c.running && (next.IsZero() || c.at.Before(next)) {
				next = c.at
			}
		}
	}
	if s.confirmStop != nil && next.Equal(s.confirmAt) {
		return
	}
	if s.confirmStop != nil {
		s.confirmStop()
		s.confirmStop = nil
	}
	s.confirmAt = next
	if next.IsZero() {
		return
	}
	d := next.Sub(now)
	if d < 0 {
		d = 0
	}
	s.confirmTok++
	tok := s.confirmTok
	s.confirmStop = s.after(d, func() {
		s.mu.Lock()
		if s.confirmTok == tok {
			s.confirmStop, s.confirmAt = nil, time.Time{}
		}
		s.mu.Unlock()
		s.confirmDue()
	})
}

func (s *rxFb) cooling() bool {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.coolingLocked(now)
}

// expireCoolLocked ends a cooldown whose time is up; it reports whether it did (the
// caller logs it, outside the lock).
func (s *rxFb) expireCoolLocked(now time.Time) bool {
	if s.coolUntil.IsZero() || now.Before(s.coolUntil) {
		return false
	}
	s.coolUntil = time.Time{}
	return true
}

func (s *rxFb) logCoolOver() {
	log.Infoln("[SmartLite] %s: widespread cooldown over: no check found the problem widespread for %ds",
		s.f.Name(), int(s.cooldown.Seconds()))
}

// check is what a cue does in a widespread cooldown: instead of a verification (which
// moves new connections off m while it runs) only the later members m would be compared
// with are measured, cold, one at a time, until one passes within good-delay. One
// passing - a healthy path, which a widespread slowdown does not have - ends the
// cooldown, and m is verified at once (with the member that passed as first control).
// None passing confirms the widespread problem: the cooldown is extended.
func (s *rxFb) check(m C.Proxy, why string, rescuer C.Proxy) {
	defer s.wg.Done()
	if s.checkDone != nil {
		defer s.checkDone()
	}
	// the later members, and those suspect only by a failed regular test that may be
	// stale (a cold probe each, the check itself at most every checkEvery)
	controls, _, stale := s.controls(m, rescuer, s.paths(m, 2))
	controls = append(controls, stale...)
	var passed *rxControl
	var res rxMeasured
	tried := 0
	for i := range controls {
		if s.ctx.Err() != nil {
			break
		}
		c := &controls[i]
		d, err := s.measureWithin(c.path.leaf, s.goodDelay)
		tried++
		r := rxMeasured{path: c.path, delay: d, err: err}
		if r.within(s.goodDelay) && s.stillOn(c.p, c.path, true) {
			passed, res = c, r
			break
		}
	}
	// the members as they are now: one the provider replaced meanwhile decides nothing
	cur := s.f.GetProxies(false)
	if passed != nil && (!rxIsMember(m, cur) || !rxIsMember(passed.p, cur)) {
		passed = nil
	}
	now := s.now()
	s.mu.Lock()
	s.checking = false
	if s.retired || s.ctx.Err() != nil || s.f.selected != "" {
		s.mu.Unlock()
		return
	}
	if passed == nil {
		extended := tried > 0 && s.coolingLocked(now)
		if extended {
			s.coolUntil = now.Add(s.cooldown)
		}
		if tried == 0 { // nobody to measure yet: the next cue may check at once
			s.lastCheck = time.Time{}
		}
		s.mu.Unlock()
		if extended {
			log.Debugln("[SmartLite] %s: %s %s, no later member passed a check (%d tried): still widespread, cooldown extended",
				s.f.Name(), m.Name(), why, tried)
		}
		return
	}
	s.coolUntil = time.Time{}
	if pm := s.memberLocked(passed.p); pm != nil && pm.state == rxUnknown && !pm.verifying && pm.confirm == nil {
		pm.state = rxGood // a passing probe: eligible, the control of the verification that follows
	}
	ms := s.memberLocked(m)
	start := false
	verify := ms.state != rxDegraded && !ms.verifying
	if verify {
		start = s.enqueueLocked(ms, m, why, passed.p)
	}
	s.mu.Unlock()
	tail := ""
	if verify {
		tail = ", verifying " + m.Name()
	}
	log.Infoln("[SmartLite] %s: %s passed a check (%s on %s) while %s %s: not widespread, cooldown over%s",
		s.f.Name(), passed.p.Name(), res, passed.path.leaf.Name(), m.Name(), why, tail)
	if start {
		go s.verifyWorker()
	}
}

// unavoidLocked takes back member name's per-target avoidance given since; it returns
// how many.
func (s *rxFb) unavoidLocked(name string, since time.Time) int {
	n := 0
	for t, at := range s.parked[name] {
		if !at.Before(since) {
			delete(s.parked[name], t)
			n++
		}
	}
	for t, members := range s.avoid {
		if at, ok := members[name]; ok && !at.Before(since) {
			delete(members, name)
			s.unAddrLocked(t, name)
			n++
		}
		if len(members) == 0 {
			delete(s.avoid, t)
		}
	}
	return n
}

// shakeAddrLocked is the target of member name's target handshake (§17): the host:port
// kept with its newest live per-target avoidance of a domain, once it is avoided for
// rxEscalateTargets domains (evidence of the member, not of one site that blocks it);
// "" for none (bare-IP targets only, or no sample: carried over a reload, say).
func (s *rxFb) shakeAddrLocked(name string, now time.Time) string {
	domains := 0
	addr, newest := "", time.Time{}
	for t, members := range s.avoid {
		at, ok := members[name]
		if !ok || now.Sub(at) > rxTargetTTL || rxIsPrefixKey(t) {
			continue
		}
		domains++
		if a := s.avoidAddr[t][name]; a != "" && (addr == "" || at.After(newest)) {
			addr, newest = a, at
		}
	}
	if domains < rxEscalateTargets {
		return ""
	}
	return addr
}

// renew settles a regression round's failed target handshake with addr through member p
// (layer 2 design §3) on its avoidance with that sample (one target: a host has one
// registrable domain). The control's handshake passing, the avoidance restarts, its
// sample kept, as p's renewed target (renewedAddrLocked); not in a widespread cooldown,
// when nobody is blamed. Failing too, the target is down for everyone (or rejects these
// handshakes): its sample goes, it says nothing of p.
func (s *rxFb) renew(p C.Proxy, addr string, ctlOK bool) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.peekLocked(p)
	for t, a := range s.avoidAddr {
		if _, ok := s.avoid[t][p.Name()]; !ok || a[p.Name()] != addr {
			continue
		}
		if !ctlOK {
			s.unAddrLocked(t, p.Name())
		} else if ms != nil && !s.coolingLocked(now) {
			s.avoid[t][p.Name()] = now
			ms.renewed = t
		}
	}
}

// renewedAddrLocked is the sample of member ms's renewed target while that avoidance
// lives: the regression's handshake goes on with it after fewer than rxEscalateTargets
// domains are left (the gate is for starting the check, shakeAddrLocked); "" for none.
func (s *rxFb) renewedAddrLocked(ms *rxMember, now time.Time) string {
	at, ok := s.avoid[ms.renewed][ms.p.Name()]
	if ms.renewed == "" || !ok || now.Sub(at) > rxTargetTTL {
		return ""
	}
	return s.avoidAddr[ms.renewed][ms.p.Name()]
}

// shakeControl is the target handshake through the first later member that may serve as
// a control (controls); an error when there is none.
func (s *rxFb) shakeControl(m C.Proxy, mine rxPath, addr string) (string, error) {
	ctls, _, _ := s.controls(m, nil, []rxPath{mine})
	if len(ctls) == 0 {
		return "no control", errors.New("no later member to compare with")
	}
	return "through " + ctls[0].p.Name(), s.handshake(s.ctx, ctls[0].path.leaf, addr, s.probeTimeout)
}

// avoidedSinceLocked counts the targets member name was proven bad for after since.
func (s *rxFb) avoidedSinceLocked(name string, since time.Time) int {
	n := 0
	for _, members := range s.avoid {
		if at, ok := members[name]; ok && at.After(since) {
			n++
		}
	}
	return n
}

// rxVerifyJob is a verification waiting in the group's queue.
type rxVerifyJob struct {
	m       C.Proxy
	id, gen uint64
	coolGen uint64
	why     string
	rescuer C.Proxy
}

// verifyWorker runs queued verifications one after another; at most rxVerifyParallel
// workers per group, so a big group in a total outage queues its members instead of
// probing them all at once. A retired group drops its queue.
func (s *rxFb) verifyWorker() {
	defer s.wg.Done()
	for {
		now := s.now()
		s.mu.Lock()
		if len(s.vqueue) == 0 || s.retired {
			for _, j := range s.vqueue {
				if ms := s.peekLocked(j.m); ms != nil && ms.verifyID == j.id {
					ms.verifying = false
				}
			}
			s.vqueue = nil
			s.vrunning--
			s.mu.Unlock()
			return
		}
		j := s.vqueue[0]
		s.vqueue[0] = rxVerifyJob{}
		s.vqueue = s.vqueue[1:]
		if s.coolingLocked(now) || j.coolGen != s.coolGen.Load() { // queued before a widespread verdict: not verified now
			if ms := s.peekLocked(j.m); ms != nil && ms.verifyID == j.id {
				ms.verifying = false
			}
			s.mu.Unlock()
			log.Debugln("[SmartLite] %s: %s %s: verification dropped, widespread cooldown", s.f.Name(), j.m.Name(), j.why)
			if s.verifyDone != nil {
				s.verifyDone()
			}
			continue
		}
		s.mu.Unlock()
		s.verify(j.m, j.id, j.gen, j.coolGen, j.why, j.rescuer)
	}
}

// --- probes -------------------------------------------------------------------------

// rxPath is a node to measure for a member, as the member's selection stood.
type rxPath struct {
	leaf  C.Proxy
	inner *URLTest // the url-test member it belongs to, nil when member == leaf or unwrapped
	sel   uint64   // inner's selection generation when the path was taken
}

// paths returns up to n paths of member m: an rx url-test's choice and other node, else
// the node m's own choice leads to.
func (s *rxFb) paths(m C.Proxy, n int) []rxPath {
	if u, ok := m.Adapter().(*URLTest); ok && u.rxExpandable() {
		leaves := u.rxCandidates(nil, n, false)
		sel := u.rxSelGen()
		out := make([]rxPath, 0, len(leaves))
		for _, l := range leaves {
			out = append(out, rxPath{leaf: l, inner: u, sel: sel})
		}
		return out
	}
	return []rxPath{{leaf: rxUnwrapLeaf(m)}}
}

// firstPath is the node member m's next connection would use.
func (s *rxFb) firstPath(m C.Proxy) rxPath {
	if u, ok := m.Adapter().(*URLTest); ok && u.rxExpandable() {
		leaf := u.rxFirstLeaf()
		return rxPath{leaf: leaf, inner: u, sel: u.rxSelGen()}
	}
	return rxPath{leaf: rxUnwrapLeaf(m)}
}

// stillOn reports whether a path is still the one m uses (the same node object, and
// for a url-test the same selection): a probe result for a path that changed meanwhile
// is undecidable.
func (s *rxFb) stillOn(m C.Proxy, p rxPath, first bool) bool {
	if p.inner != nil {
		if first {
			if p.inner.rxFirstLeaf() != p.leaf {
				return false
			}
		} else if !rxIsMember(p.leaf, p.inner.GetProxies(false)) {
			return false
		}
		return p.inner.rxSelGen() == p.sel
	}
	return rxUnwrapLeaf(m) == p.leaf
}

// rxUnwrapLeaf follows a group's choice down to a node (Select, url-test, fallback...).
func rxUnwrapLeaf(p C.Proxy) C.Proxy {
	for i := 0; i < 8; i++ {
		if _, isGroup := p.Adapter().(ProxyGroup); !isGroup {
			return p
		}
		next := p.Unwrap(nil, false)
		if next == nil || next == p {
			return p
		}
		p = next
	}
	return p
}

// measure is one cold probe of a node, limited by the group's probe concurrency.
func (s *rxFb) measure(leaf C.Proxy) (uint16, error) {
	return s.measureWithin(leaf, s.probeTimeout)
}

func (s *rxFb) measureWithin(leaf C.Proxy, timeout time.Duration) (uint16, error) {
	select {
	case s.sem <- struct{}{}:
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	}
	defer func() { <-s.sem }()
	return s.probe(s.ctx, leaf, timeout)
}

// shake is one target handshake (§17) through leaf, in a probe slot of the group.
func (s *rxFb) shake(leaf C.Proxy, addr string) error {
	select {
	case s.sem <- struct{}{}:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	defer func() { <-s.sem }()
	return s.handshake(s.ctx, leaf, addr, s.probeTimeout)
}

// rxTargetHandshake is one TLS handshake with addr (host:port, the host as SNI) through
// node leaf, within timeout. The server's certificate flight is several KB in full-size
// segments, which a small probe (the 204) never needs: a PMTU blackhole on the path
// passes the probe and fails this. Only the path is tested: the certificate is not
// verified, no application data is sent.
func rxTargetHandshake(ctx context.Context, leaf C.Proxy, addr string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(C.WithRXProbe(ctx), timeout)
	defer cancel()
	md := &C.Metadata{NetWork: C.TCP}
	if err := md.SetRemoteAddress(addr); err != nil {
		return err
	}
	conn, err := leaf.DialContext(ctx, md)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return tls.Client(conn, &tls.Config{ServerName: md.Host, InsecureSkipVerify: true, NextProtos: []string{"h2", "http/1.1"}}).HandshakeContext(ctx)
}

func rxShakeText(addr string, err error) string {
	if err != nil {
		return fmt.Sprintf("handshake %s failed: %v", addr, err)
	}
	return fmt.Sprintf("handshake %s ok", addr)
}

// rxShakeAddr is the host:port of a connection for the target handshake: its domain and
// port, "" for an IP destination.
func rxShakeAddr(m *C.Metadata) string {
	host := strings.TrimSuffix(m.Host, ".")
	if host == "" || m.DstPort == 0 {
		return ""
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(int(m.DstPort)))
}

type rxMeasured struct {
	path  rxPath
	delay uint16
	err   error
}

func (r rxMeasured) within(limit time.Duration) bool {
	return r.err == nil && r.delay != 0 && time.Duration(r.delay)*time.Millisecond <= limit
}

func (r rxMeasured) String() string {
	if r.err != nil {
		return "failed"
	}
	return fmt.Sprintf("%d ms", r.delay)
}

// --- verification -------------------------------------------------------------------

func (s *rxFb) verify(m C.Proxy, id, gen, cg uint64, why string, rescuer C.Proxy) {
	if s.verifyDone != nil {
		defer s.verifyDone()
	}
	limit := 2 * s.goodDelay
	// both sides are fixed before any probe: m's paths, and the controls it may be
	// compared with (later, eligible members on other nodes)
	paths := s.paths(m, 2)
	controls, peers, _ := s.controls(m, rescuer, paths)
	results := make([]rxMeasured, len(paths))
	var wg sync.WaitGroup
	for i, p := range paths {
		i, p := i, p
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, err := s.measure(p.leaf)
			results[i] = rxMeasured{path: p, delay: d, err: err}
		}()
	}
	wg.Wait()
	sampleAt := s.now() // m's own samples: the controls after them may take a while
	bad := 0
	for _, r := range results {
		if !r.within(limit) {
			bad++
		}
	}
	// a passing 204 does not clear a member whose traffic stalls right now (connections
	// unanswered on two targets or more, rx_stall.go), as at the confirm
	stalls := s.stalling(m)
	confirmed := len(paths) > 0 && (bad == len(paths) || stalls != nil) && s.ctx.Err() == nil

	var control *rxControl
	var controlRes rxMeasured
	if confirmed {
		control, controlRes = s.findControl(controls, limit)
	}
	// the verdict holds only for the paths measured: m still the member, on the same
	// nodes and selection, the control on its path
	decidable := len(paths) > 0 && rxIsMember(m, s.f.GetProxies(false))
	for _, p := range paths {
		decidable = decidable && s.stillOn(m, p, false)
	}
	if control != nil && !s.stillOn(control.p, control.path, true) {
		control = nil
		decidable = false
	}

	now := s.now()
	s.mu.Lock()
	ms := s.peekLocked(m)
	if ms == nil || ms.verifyID != id || s.coolGen.Load() != cg {
		if ms != nil && ms.verifyID == id {
			ms.verifying = false
		}
		void := s.coolGen.Load() != cg
		s.mu.Unlock()
		if void {
			log.Debugln("[SmartLite] %s: %s %s: verification void, a widespread cooldown started meanwhile", s.f.Name(), m.Name(), why)
		}
		return
	}
	ms.verifying = false
	if s.gen != gen || s.retired || s.ctx.Err() != nil || !decidable || !confirmed || control == nil {
		ms.refutedAt, ms.epEnd, ms.refutedStalls = now, now, stalls != nil
		ms.badSince, ms.lastBad = time.Time{}, time.Time{}
		if decidable && bad < len(paths) && s.gen == gen && ms.state == rxUnknown {
			ms.state = rxGood
		}
		// m bad and every later member it could be compared with too, or suspect itself:
		// a widespread problem, the group cools down (a member with nothing later to
		// compare with says nothing about the others)
		widespread := decidable && confirmed && control == nil && len(controls)+peers > 0 &&
			s.gen == gen && !s.retired && s.ctx.Err() == nil
		coolStarts, taken, cleared := false, 0, 0
		if widespread {
			coolStarts = !s.coolingLocked(now)
			if coolStarts {
				cleared = s.coolStartLocked(now)
			}
			s.coolUntil = now.Add(s.cooldown)
			s.lastCheck = now // the verification checked the later members just now
			taken = s.unavoidLocked(m.Name(), now.Add(-s.memberProofTTL))
		}
		s.mu.Unlock()
		switch {
		case !decidable:
			log.Debugln("[SmartLite] %s: %s %s, verification undecidable", s.f.Name(), m.Name(), why)
		case confirmed && control == nil && len(controls)+peers == 0:
			log.Infoln("[SmartLite] %s: %s %s, verified %d/%d failed but no later member to compare with: no penalty",
				s.f.Name(), m.Name(), why, bad, len(paths))
		case confirmed && control == nil && len(controls) == 0:
			log.Infoln("[SmartLite] %s: %s %s, verified %d/%d failed and the later members are suspect too (%d being verified or failed their test): widespread problem, no penalty",
				s.f.Name(), m.Name(), why, bad, len(paths), peers)
		case confirmed && control == nil:
			log.Infoln("[SmartLite] %s: %s %s, verified %d/%d failed but no later member passed: widespread problem, no penalty",
				s.f.Name(), m.Name(), why, bad, len(paths))
		default:
			log.Debugln("[SmartLite] %s: %s %s, not confirmed (%d/%d failed)", s.f.Name(), m.Name(), why, bad, len(paths))
		}
		switch {
		case coolStarts:
			log.Infoln("[SmartLite] %s: widespread cooldown for %ds: no verification and no blame unless a later member passes a check (%d avoidance(s) of %s taken back, %d pending verification(s) or confirm(s) dropped)",
				s.f.Name(), int(s.cooldown.Seconds()), taken, m.Name(), cleared)
		case widespread:
			log.Debugln("[SmartLite] %s: widespread cooldown extended (%d avoidance(s) of %s taken back)", s.f.Name(), taken, m.Name())
		}
		return
	}
	parts := make([]string, len(results))
	for i, r := range results {
		parts[i] = r.String()
	}
	if stalls != nil {
		parts = append(parts, "unanswered on "+strings.Join(stalls, ", "))
	}
	detail := fmt.Sprintf("verified: %d/%d failed [%s], control %s %s", bad, len(paths), strings.Join(parts, ", "), control.p.Name(), controlRes)
	if ms.badSince.IsZero() || sampleAt.Before(ms.badSince) {
		ms.badSince = sampleAt
	}
	ms.lastBad = sampleAt
	if due := ms.badSince.Add(s.degradeConfirm); s.degradeConfirm > 0 && (sampleAt.Before(due) || bad < len(paths)) {
		// the gate: degraded only if still bad at due, by a sample of its own taken
		// then (a failing sample from before due, the controls having taken until
		// after it, is measured again at once); suspect until then, so new connections
		// start after it (the relay protects every connection anyway). Bad by the stall
		// term alone (a path passing), always: the confirm's stall re-check and its
		// control guard apply however old the first evidence is (Codex rx8k review)
		at := due
		if at.Before(now) {
			at = now
		}
		ms.verifying = true
		ms.confirm = &rxConfirm{id: id, gen: gen, coolGen: cg, why: why, paths: paths, control: *control,
			controls: controls, at: at, armedAt: sampleAt, detail: detail}
		s.armConfirmLocked(now)
		s.mu.Unlock()
		log.Infoln("[SmartLite] %s: %s %s, %s: degraded if still failing in %ds",
			s.f.Name(), m.Name(), why, detail, rxCeilSeconds(at.Sub(now)))
		return
	}
	s.degradeNowLocked(m, ms, why, detail, now)
}

// degradeNowLocked degrades ms (s.mu held; it unlocks), tells its waiting connections and
// closes its connections unanswered right now (rx_stall.go).
func (s *rxFb) degradeNowLocked(m C.Proxy, ms *rxMember, why, detail string, now time.Time) {
	s.degradeLocked(ms, now)
	waiting := make([]*rxAttempt, 0, len(s.waiting[m.Name()]))
	for a := range s.waiting[m.Name()] {
		waiting = append(waiting, a)
	}
	startSched := s.needSchedulerLocked()
	hold := s.holdLocked(ms)
	level := ms.level
	s.mu.Unlock()

	for _, a := range waiting {
		a.provenBad()
	}
	backoff := ""
	if level > 0 {
		backoff = fmt.Sprintf(", backoff %d", level)
	} else if !s.fixedHold {
		backoff = fmt.Sprintf(" (hold twice its bad time, %d-%ds)", int(rxMinHold.Seconds()), int(s.recoverHold.Seconds()))
	}
	log.Infoln("[SmartLite] %s: %s degraded (%s, %s), back in %ds at the earliest%s",
		s.f.Name(), m.Name(), why, detail, int(hold.Seconds()), backoff)
	s.closeUnanswered(m)
	if startSched {
		go s.schedule()
	}
}

// rxConfirm is a degrade waiting for its confirm: the paths and the control of the
// verification that found the member bad, measured again at.
type rxConfirm struct {
	id, gen  uint64
	coolGen  uint64
	why      string
	paths    []rxPath
	control  rxControl
	controls []rxControl // the verification's later controls: the others are tried when control fails
	at       time.Time
	armedAt  time.Time // the verification's sample: member proofs after it came while the confirm waited
	detail   string
	running  bool
	re       *rxStallRe // the stall re-check pending (rx_stall.go)
}

// rxStallRe is what a confirm found, kept for its stall re-check: only the stall term is
// evaluated again, the rest stands.
type rxStallRe struct {
	paths []rxPath
	bad   int
	parts []string // the paths' and the handshake's results
	ctl   rxMeasured
	used  *rxControl
}

// confirmDue starts the confirms that are due (from a timer, and from the group's own
// clock: every observe and regression round).
func (s *rxFb) confirmDue() {
	now := s.now()
	type job struct {
		p  C.Proxy
		ms *rxMember
		c  *rxConfirm
	}
	var jobs []job
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	for _, ms := range s.members {
		if c := ms.confirm; c != nil && !c.running && !now.Before(c.at) {
			c.running = true
			s.wg.Add(1)
			jobs = append(jobs, job{ms.p, ms, c})
		}
	}
	s.armConfirmLocked(now)
	s.mu.Unlock()
	for _, j := range jobs {
		go s.runConfirm(j.p, j.ms, j.c)
	}
}

// runConfirm measures a member found bad again, on the same paths, and the control:
// still bad with the control passing degrades it; a path passing again was a transient.
func (s *rxFb) runConfirm(m C.Proxy, ms *rxMember, c *rxConfirm) {
	defer s.wg.Done()
	if s.verifyDone != nil {
		defer s.verifyDone()
	}
	limit := 2 * s.goodDelay
	cur := s.firstPath(m)
	re := c.re
	var paths []rxPath
	var parts []string
	var sampleAt time.Time
	bad, shakeFailed := 0, false
	if re != nil { // the stall re-check (rx_stall.go): the confirm's probes and handshake stand
		paths, bad, parts, sampleAt = re.paths, re.bad, append([]string(nil), re.parts...), s.now()
	} else {
		// the member's choice now (§16): a url-test that chose again since the verification
		// is measured on its current node, the frozen paths say nothing of it
		paths = c.paths
		if cur.inner != nil && len(paths) > 0 && paths[0].inner == cur.inner && cur.sel != paths[0].sel {
			paths = []rxPath{cur}
		}
		results := make([]rxMeasured, len(paths))
		var wg sync.WaitGroup
		for i, p := range paths {
			i, p := i, p
			wg.Add(1)
			go func() {
				defer wg.Done()
				d, err := s.measure(p.leaf)
				results[i] = rxMeasured{path: p, delay: d, err: err}
			}()
		}
		wg.Wait()
		sampleAt = s.now()
		parts = make([]string, len(results))
		for i, r := range results {
			if !r.within(limit) {
				bad++
			}
			parts[i] = r.String()
		}
		// a passing 204 says nothing of full-size segments (a PMTU blackhole): with live
		// per-target evidence of domains, the first passing path must also complete a
		// handshake with the newest of those targets (§17), else the member is still bad
		if bad < len(paths) && s.ctx.Err() == nil {
			s.mu.Lock()
			addr := s.shakeAddrLocked(m.Name(), s.now())
			s.mu.Unlock()
			for _, r := range results {
				if addr != "" && r.within(limit) {
					err := s.shake(r.path.leaf, addr)
					shakeFailed = err != nil
					parts = append(parts, rxShakeText(addr, err))
					break
				}
			}
		}
	}
	probed := append([]string(nil), parts...)
	// nor of traffic that still stalls (rx_stall.go): connections unanswered right now on
	// two targets or more
	stalls := s.stalling(m)
	if stalls != nil {
		parts = append(parts, "still unanswered on "+strings.Join(stalls, ", "))
	}
	stillBad := bad == len(paths) || shakeFailed || stalls != nil
	// the control again; failing, the verification's other later controls in turn
	var ctl rxMeasured
	var used *rxControl
	if re != nil {
		ctl, used = re.ctl, re.used
	} else if stillBad && s.ctx.Err() == nil {
		d, err := s.measure(c.control.path.leaf)
		ctl = rxMeasured{path: c.control.path, delay: d, err: err}
		if ctl.within(limit) && s.stillOn(c.control.p, c.control.path, true) {
			used = &c.control
		} else {
			others := make([]rxControl, 0, len(c.controls))
			for _, o := range c.controls {
				if o.p != c.control.p {
					others = append(others, o)
				}
			}
			if alt, r := s.findControl(others, limit); alt != nil {
				used, ctl = alt, r
			}
		}
	}
	proxies := s.f.GetProxies(false)
	decidable := rxIsMember(m, proxies)
	for _, p := range paths {
		decidable = decidable && s.stillOn(m, p, false)
	}
	if used != nil && !rxIsMember(used.p, proxies) {
		used = nil
	}
	ctlStalls := used != nil && s.stalling(used.p) != nil
	// a passing probe is no transient while the member's url-test has its current node
	// failing its regular tests (§16)
	nodeFailing := ""
	if cur.inner != nil {
		if h := rxHistoryFor(cur.leaf, cur.inner.testUrl); len(h) > 0 && h[len(h)-1].Delay == 0 {
			nodeFailing = cur.leaf.Name()
		}
	}

	now := s.now()
	s.mu.Lock()
	if s.peekLocked(m) != ms || ms.confirm != c {
		s.mu.Unlock()
		return
	}
	ms.confirm = nil
	ms.verifying = false
	held, heldBy := ms.heldCue, ms.heldBy
	ms.heldCue, ms.heldBy = "", nil
	if used != nil { // the control still a usable member now: not degraded, not suspect itself, not stalling
		if cm := s.peekLocked(used.p); (cm != nil && (cm.state == rxDegraded || cm.verifying)) || ctlStalls {
			used = nil
		}
	}
	ctlOK := used != nil
	if s.gen != c.gen || s.retired || s.ctx.Err() != nil || s.coolGen.Load() != c.coolGen {
		ms.epEnd, ms.badSince, ms.lastBad = now, time.Time{}, time.Time{}
		s.mu.Unlock()
		return
	}
	if re == nil && decidable && ctlOK && stalls != nil && bad < len(paths) && !shakeFailed {
		// bad by the stall term alone: decided again later, by it alone (rx_stall.go);
		// the confirm stays pending, the member suspect, a held cue held
		c.re = &rxStallRe{paths: paths, bad: bad, parts: probed, ctl: ctl, used: used}
		c.at, c.running = now.Add(rxStallRecheck), false
		ms.confirm, ms.verifying = c, true
		ms.heldCue, ms.heldBy = held, heldBy
		s.armConfirmLocked(now)
		s.mu.Unlock()
		log.Infoln("[SmartLite] %s: %s passing again [%s] but still unanswered on %s: decided again in %ds",
			s.f.Name(), m.Name(), strings.Join(probed, ", "), strings.Join(stalls, ", "), int(rxStallRecheck.Seconds()))
		return
	}
	first := ms.badSince
	var msg func()
	switch {
	case decidable && stillBad && ctlOK:
		ms.lastBad = sampleAt
		detail := fmt.Sprintf("%s; still failing %ds after the first evidence [%s], control %s %s",
			c.detail, int(sampleAt.Sub(first).Seconds()), strings.Join(parts, ", "), used.p.Name(), ctl)
		s.degradeNowLocked(m, ms, c.why, detail, now)
		return
	case decidable && !stillBad && (nodeFailing != "" || s.avoidedSinceLocked(m.Name(), c.armedAt) > 0):
		// a path passes, but the member's own evidence says otherwise (§16): not
		// degraded, and not cleared either - its proofs, avoidances and episode stay, and
		// no quiet period, so its next evidence verifies it again
		var against []string
		if nodeFailing != "" {
			against = append(against, fmt.Sprintf("its node %s failed its last test", nodeFailing))
		}
		if n := s.avoidedSinceLocked(m.Name(), c.armedAt); n > 0 {
			against = append(against, fmt.Sprintf("%d target(s) proven bad since the verification", n))
		}
		msg = func() {
			log.Infoln("[SmartLite] %s: %s passing again [%s] but %s: not degraded, not a transient (%s)",
				s.f.Name(), m.Name(), strings.Join(parts, ", "), strings.Join(against, ", "), c.why)
		}
	case decidable && !stillBad:
		// bad, but not for long: no re-verification quiet (a flapping member is cued
		// again by its next evidence); its proofs and per-target avoidances belonged to
		// this blip
		unavoided := s.unavoidLocked(m.Name(), first)
		ms.epEnd, ms.proofs = now, nil
		ms.badSince, ms.lastBad = time.Time{}, time.Time{}
		if ms.state == rxUnknown {
			ms.state = rxGood
		}
		msg = func() {
			log.Infoln("[SmartLite] %s: %s transient, not degraded (%s; passing again %ds after the first evidence [%s]; %d per-target avoidance(s) taken back)",
				s.f.Name(), m.Name(), c.why, int(now.Sub(first).Seconds()), strings.Join(parts, ", "), unavoided)
		}
	default:
		ms.refutedAt, ms.epEnd, ms.refutedStalls = now, now, stalls != nil
		ms.badSince, ms.lastBad = time.Time{}, time.Time{}
		msg = func() {
			log.Debugln("[SmartLite] %s: %s %s, confirm undecidable or no control passed (%s): not degraded",
				s.f.Name(), m.Name(), c.why, strings.Join(parts, ", "))
		}
	}
	// a cue dropped while the confirm waited (the member was suspect) is taken up now:
	// its verification starts at once (no quiet: it came before this outcome)
	start, replay := false, held != "" && s.f.selected == ""
	if replay {
		start = s.enqueueLocked(ms, m, held, heldBy)
	}
	s.mu.Unlock()
	msg()
	if replay {
		log.Debugln("[SmartLite] %s: %s %s while its confirm waited: verifying", s.f.Name(), m.Name(), held)
	}
	if start {
		go s.verifyWorker()
	}
}

// holdLocked is the earliest return after the degrade: at backoff level 0 twice the
// bad time (rxMinHold to recover-hold), else the backoff's hold.
func (s *rxFb) holdLocked(ms *rxMember) time.Duration {
	if s.fixedHold {
		return ms.hold
	}
	return rxEffectiveHold(ms.level, ms.hold, ms.badSince, ms.lastBad, s.recoverHold)
}

func rxEffectiveHold(level int, hold time.Duration, badSince, lastBad time.Time, recoverHold time.Duration) time.Duration {
	if level > 0 || badSince.IsZero() {
		return hold
	}
	h := 2 * lastBad.Sub(badSince)
	if h < rxMinHold {
		h = rxMinHold
	}
	if h > recoverHold {
		h = recoverHold
	}
	return h
}

// roundsLocked is how many passing rounds a degraded member needs, and how often it is
// measured: a short outage (< rxShortOutage, no backoff) rxShortChecks at most
// rxShortInterval apart, else recover-checks at recover-interval.
func (s *rxFb) roundsLocked(ms *rxMember) (int, time.Duration) {
	if s.fixedHold || ms.level > 0 || ms.badSince.IsZero() || ms.lastBad.Sub(ms.badSince) >= rxShortOutage {
		return s.recoverChecks, s.recoverInterval
	}
	checks, every := rxShortChecks, rxShortInterval
	if s.recoverChecks < checks {
		checks = s.recoverChecks
	}
	if s.recoverInterval < every {
		every = s.recoverInterval
	}
	return checks, every
}

// regressTick is the scheduler's tick: members are measured at their own interval.
func (s *rxFb) regressTick() time.Duration {
	if s.fixedHold || s.recoverInterval < rxRegressTick {
		return s.recoverInterval
	}
	return rxRegressTick
}

// rxControl is a later member and the path it was on when a verification began.
type rxControl struct {
	p    C.Proxy
	path rxPath
}

// controls lists, before any probe, the members a verification of m may use as control:
// later in order (the rescuer first), eligible (§3: not degraded, not being verified,
// Unknown only when alive), and on a node none of m's paths uses. It also counts the
// suspect peers: the later members on other nodes that are no control only for being
// suspect themselves (being verified, or failed by their last regular test), not
// degraded. A member that failed with no control but such peers failed with the rest of
// the group (a test round that failed everywhere cues every member at once): widespread.
func (s *rxFb) controls(m, rescuer C.Proxy, mine []rxPath) ([]rxControl, int, []rxControl) {
	proxies := s.f.GetProxies(false)
	pos := -1
	for i, p := range proxies {
		if p == m {
			pos = i
			break
		}
	}
	if pos < 0 {
		return nil, 0, nil
	}
	later := proxies[pos+1:]
	order := make([]C.Proxy, 0, len(later))
	if rescuer != nil && rxIsMember(rescuer, later) {
		order = append(order, rescuer)
	}
	for _, p := range later {
		if p != rescuer {
			order = append(order, p)
		}
	}
	views := s.views(order)
	now := s.now()
	s.mu.Lock()
	eligible, suspect, staleOnly := order[:0:0], order[:0:0], order[:0:0]
	for _, v := range views {
		switch ms := s.peekLocked(v.p); {
		case s.eligibleLocked(v, "", now):
			eligible = append(eligible, v.p)
		case s.degrade && (ms == nil || ms.state != rxDegraded):
			suspect = append(suspect, v.p)
			if ms == nil || (!ms.verifying && ms.confirm == nil) { // only its last regular test failed
				staleOnly = append(staleOnly, v.p)
			}
		}
	}
	s.mu.Unlock()
	shared := func(path rxPath) bool {
		for _, q := range mine {
			if q.leaf == path.leaf || q.leaf.Name() == path.leaf.Name() {
				return true // the same node is no control for itself
			}
		}
		return false
	}
	out := make([]rxControl, 0, len(eligible))
	for _, p := range eligible {
		if path := s.firstPath(p); !shared(path) {
			out = append(out, rxControl{p: p, path: path})
		}
	}
	peers := 0
	for _, p := range suspect {
		if !shared(s.firstPath(p)) {
			peers++
		}
	}
	var stale []rxControl
	for _, p := range staleOnly {
		if path := s.firstPath(p); !shared(path) {
			stale = append(stale, rxControl{p: p, path: path})
		}
	}
	return out, peers, stale
}

// rxMeasuredAt is a control path's measurement and when it was taken.
type rxMeasuredAt struct {
	r  rxMeasured
	at time.Time
}

// findControl measures the controls one at a time, in order, until one passes within
// limit on the path it was fixed with. A path measured as control within the round
// (rxControlReuse, the same node, selection and generation) is not measured again.
func (s *rxFb) findControl(controls []rxControl, limit time.Duration) (*rxControl, rxMeasured) {
	for i := range controls {
		if s.ctx.Err() != nil {
			break
		}
		c := &controls[i]
		r, ok := s.controlMeasured(c.path)
		if !ok {
			d, err := s.measure(c.path.leaf)
			r = rxMeasured{path: c.path, delay: d, err: err}
			if s.ctx.Err() == nil {
				s.controlStore(c.path, r)
			}
		}
		if r.within(limit) && s.stillOn(c.p, c.path, true) {
			return c, r
		}
	}
	return nil, rxMeasured{}
}

func (s *rxFb) controlMeasured(p rxPath) (rxMeasured, bool) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.controlSeen[rxRegKey{leaf: p.leaf, sel: p.sel, gen: s.gen}]
	if !ok || now.Sub(e.at) >= rxControlReuse {
		return rxMeasured{}, false
	}
	return e.r, true
}

// controlStore keeps a control measurement for the round; older ones are dropped, so the
// store holds at most the paths of one round (one per member).
func (s *rxFb) controlStore(p rxPath, r rxMeasured) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.controlSeen {
		if now.Sub(e.at) >= rxControlReuse || k.gen != s.gen {
			delete(s.controlSeen, k)
		}
	}
	s.controlSeen[rxRegKey{leaf: p.leaf, sel: p.sel, gen: s.gen}] = rxMeasuredAt{r: r, at: now}
}

// degradeLocked sets ms Degraded and its hold: recover-hold, 2.5x when it degrades again
// within 10 minutes of returning, 5x after that; reset after 30 minutes back.
func (s *rxFb) degradeLocked(ms *rxMember, now time.Time) {
	window := s.backoffWindow // degraded again this soon after its return: it backs off
	if !s.fixedHold && ms.lastHold > 0 && 2*ms.lastHold < window {
		window = 2 * ms.lastHold
	}
	switch {
	case ms.recoveredAt.IsZero() || now.Sub(ms.recoveredAt) >= s.backoffResetTime:
		ms.level = 0
	case now.Sub(ms.recoveredAt) <= window:
		if ms.level < 2 {
			ms.level++
		}
	}
	ms.hold = s.recoverHold * []time.Duration{2, 5, 10}[ms.level] / 2 // level 0: the cap (holdLocked)
	ms.state = rxDegraded
	ms.degradedAt = now
	ms.lastRound = time.Time{}
	ms.reg, ms.regPasses, ms.regDelays, ms.regLeaf = rxRegKey{}, 0, nil, ""
	ms.renewed = "" // of an earlier episode
}

// --- regression -----------------------------------------------------------------------

// needSchedulerLocked reports whether the caller must start the regression scheduler.
func (s *rxFb) needSchedulerLocked() bool {
	if s.scheduling || s.noScheduler || s.retired {
		return false
	}
	s.scheduling = true
	s.wg.Add(1)
	return true
}

// schedule runs regression rounds while a member is degraded.
func (s *rxFb) schedule() {
	defer s.wg.Done()
	tick, stop := s.newTicker(s.regressTick())
	defer stop()
	for {
		select {
		case <-s.ctx.Done():
			s.mu.Lock()
			s.scheduling = false
			s.mu.Unlock()
			return
		case <-tick:
		}
		if !s.regressRound() {
			s.mu.Lock()
			if !s.anyDegradedLocked() {
				s.scheduling = false
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
		}
	}
}

func (s *rxFb) anyDegradedLocked() bool {
	for _, m := range s.members {
		if m.state == rxDegraded {
			return true
		}
	}
	return s.carriedDegradedLocked()
}

// regressRound measures every degraded member once; it reports whether any member is
// still degraded.
func (s *rxFb) regressRound() bool {
	s.confirmDue()
	proxies := s.f.GetProxies(false)
	now := s.now()
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return false
	}
	if s.f.selected != "" { // a pin: upstream behaviour, regression waits
		s.mu.Unlock()
		return true
	}
	var degraded []C.Proxy
	var addrs []string // their target handshakes (§17), "" for none
	var slows []bool   // degraded as too slow (rx_slow.go): measured on the group tests' scale
	current := make(map[string]struct{}, len(proxies))
	for _, p := range proxies {
		current[p.Name()] = struct{}{}
		if m := s.peekLocked(p); m != nil && m.state == rxDegraded {
			if _, every := s.roundsLocked(m); !m.lastRound.IsZero() && now.Sub(m.lastRound) < every-s.regressTick()/2 {
				continue // measured at its own interval
			}
			m.lastRound = now
			degraded = append(degraded, p)
			addr := s.shakeAddrLocked(p.Name(), now)
			if addr == "" {
				addr = s.renewedAddrLocked(m, now)
			}
			addrs = append(addrs, addr)
			slows = append(slows, m.slow && s.slowDelay > 0)
		}
	}
	// members that left the group (or were replaced by a provider update) keep no
	// state, so they cannot keep the scheduler running
	for name, m := range s.members {
		if _, ok := current[name]; !ok {
			delete(s.members, name)
		} else if m.state == rxDegraded && !rxIsMember(m.p, proxies) {
			delete(s.members, name)
		}
	}
	gen := s.gen
	s.mu.Unlock()
	if len(degraded) == 0 {
		return false
	}

	var wg sync.WaitGroup
	// front members first: a probe slot of the group is taken in order before the
	// member's probe starts (at most two of the group run at once)
probes:
	for i, p := range degraded {
		select {
		case s.sem <- struct{}{}:
		case <-s.ctx.Done():
			break probes
		}
		p, addr, slow := p, addrs[i], slows[i]
		path := s.firstPath(p)
		wg.Add(1)
		go func() {
			defer wg.Done()
			var d uint16
			var err error
			limit := s.goodDelay
			if slow {
				// its url-test takes its fastest node first, when within slow-good-delay
				// and its own is not (rx_slow.go): that node is what the round measures
				if s.slowBest(p) {
					path = s.firstPath(p)
				}
				d, err = s.uprobe(s.ctx, path.leaf)
				limit = s.slowGood
			} else {
				d, err = s.probe(s.ctx, path.leaf, s.probeTimeout)
			}
			r := rxMeasured{path: path, delay: d, err: err}
			if addr != "" && r.within(limit) && s.ctx.Err() == nil {
				// a passing 204 says nothing of full-size segments (§17): the round passes
				// only with the target handshake too, in the same probe slot
				// only, failing, if it passes through a control (a target down for everyone
				// would hold the member forever)
				if err := s.handshake(s.ctx, path.leaf, addr, s.probeTimeout); err != nil && s.ctx.Err() == nil {
					via, cerr := s.shakeControl(p, path, addr)
					s.renew(p, addr, cerr == nil)
					if cerr == nil {
						r.err = err
						log.Infoln("[SmartLite] %s: %s round on %s failed: the probe passed (%d ms), the handshake with %s did not (%v), %s it did: avoidance renewed",
							s.f.Name(), p.Name(), path.leaf.Name(), d, addr, err, via)
					} else {
						log.Infoln("[SmartLite] %s: %s round on %s: the handshake with %s failed (%v), %s too (%v): inconclusive, its sample dropped",
							s.f.Name(), p.Name(), path.leaf.Name(), addr, err, via, cerr)
					}
				}
			}
			<-s.sem
			s.regressResult(p, path, r, gen, proxies)
		}()
	}
	wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.anyDegradedLocked()
}

func (s *rxFb) regressResult(p C.Proxy, path rxPath, r rxMeasured, gen uint64, proxies []C.Proxy) {
	if s.ctx.Err() != nil {
		return // stopped
	}
	moved := !s.stillOn(p, path, true)
	now := s.now()
	s.mu.Lock()
	ms := s.peekLocked(p)
	if ms == nil || ms.state != rxDegraded || s.gen != gen || s.retired {
		s.mu.Unlock()
		return
	}
	key := rxRegKey{leaf: path.leaf, sel: path.sel, gen: gen}
	if !moved && ms.reg.leaf == nil && ms.regLeaf != "" && ms.regLeaf == path.leaf.Name() {
		ms.reg = key // a streak carried over a reload goes on: the same node by name
	}
	ms.regLeaf = ""
	if moved || ms.reg != key { // the member's path changed: a streak is of one path
		ms.reg, ms.regPasses, ms.regDelays = rxRegKey{}, 0, nil
		if moved {
			s.mu.Unlock()
			return // undecidable: the member's choice changed while it was measured
		}
		ms.reg = key
	}
	limit := s.goodDelay
	if ms.slow && s.slowDelay > 0 {
		limit = s.slowGood // rx8m: back within slow-good-delay (rx_slow.go)
	}
	if !r.within(limit) {
		ms.regPasses, ms.regDelays = 0, nil
		ms.lastBad = now
		s.mu.Unlock()
		return
	}
	ms.regPasses++
	ms.regDelays = append(ms.regDelays, r.delay)
	if len(ms.regDelays) > s.recoverChecks {
		ms.regDelays = ms.regDelays[len(ms.regDelays)-s.recoverChecks:]
	}
	if checks, _ := s.roundsLocked(ms); ms.regPasses < checks || now.Sub(ms.degradedAt) < s.holdLocked(ms) {
		s.mu.Unlock()
		return
	}
	rounds, delays := ms.regPasses, append([]uint16(nil), ms.regDelays...)
	s.mu.Unlock()

	// the member returns only on the measured path: its url-test takes the node as its
	// choice first (it refuses under a pin, or when the node left it)
	taken := s.stillOn(p, path, true)
	if taken && path.inner != nil {
		taken = path.inner.rxCommitLeaf(path.leaf) && path.inner.rxFirstLeaf() == path.leaf
	}

	now = s.now()
	s.mu.Lock()
	if s.peekLocked(p) != ms || ms.state != rxDegraded || s.gen != gen || s.retired ||
		ms.reg != key || ms.regPasses != rounds {
		s.mu.Unlock()
		return // a cue or another round came in between
	}
	if !taken {
		ms.reg, ms.regPasses, ms.regDelays = rxRegKey{}, 0, nil
		s.mu.Unlock()
		log.Debugln("[SmartLite] %s: %s passed %d rounds on %s, but its group does not take that node: count reset",
			s.f.Name(), p.Name(), rounds, path.leaf.Name())
		return
	}
	hold, bad := s.holdLocked(ms), ms.lastBad.Sub(ms.badSince)
	unavoided := 0
	if !s.fixedHold && !ms.badSince.IsZero() {
		// the episode's per-target avoidances were the outage of the whole member
		unavoided = s.unavoidLocked(p.Name(), ms.badSince)
	}
	ms.lastHold = hold
	ms.epEnd, ms.badSince, ms.lastBad = now, time.Time{}, time.Time{}
	ms.state = rxGood
	ms.recoveredAt = now
	ms.reg, ms.regPasses, ms.regDelays = rxRegKey{}, 0, nil
	ms.slow, ms.slowAt = false, now // rx8m: not checked again at once
	from := s.lastCarrier
	s.mu.Unlock()

	parts := make([]string, len(delays))
	for i, d := range delays {
		parts[i] = fmt.Sprint(d)
	}
	tail := ", eligible again"
	if from != "" && from != p.Name() && rxBefore(proxies, p.Name(), from) {
		tail = ", back from " + from
	}
	if !s.fixedHold && bad >= 0 {
		tail += fmt.Sprintf(" (bad %ds, hold %ds", int(bad.Seconds()), int(hold.Seconds()))
		if unavoided > 0 {
			tail += fmt.Sprintf(", %d per-target avoidance(s) taken back", unavoided)
		}
		tail += ")"
	}
	log.Infoln("[SmartLite] %s: %s recovered (%d rounds, %s ms on %s)%s",
		s.f.Name(), p.Name(), rounds, strings.Join(parts, "/"), path.leaf.Name(), tail)
}

// rxBefore reports whether member a comes before member b.
func rxBefore(proxies []C.Proxy, a, b string) bool {
	for _, p := range proxies {
		switch p.Name() {
		case a:
			return true
		case b:
			return false
		}
	}
	return false
}

var _ rxCueListener = (*rxFb)(nil)
