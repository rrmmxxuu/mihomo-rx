package outboundgroup

// mihomo-rx: per-connection failover for url-test groups.
//
//	failover: true          retry a broken connection through another member
//	failover-timeout: 3000  cap in ms of the "no reply" timeout
//
//  1. A failed dial (TCP or UDP) is retried once through the best other member. A TCP
//     dial gets min(T, half the caller's remaining time); past that the other member
//     is dialed while the first dial goes on, and the first dial is used if the other
//     fails.
//  2. A TCP connection whose first bytes (gathered until 6 are there) are a TLS
//     ClientHello is watched until the first byte comes back; the client's bytes are
//     kept meanwhile (64 KiB at most, more disarms the watch). If no byte arrives
//     within T = clamp(2 x the node's median delay, 1.5 s, failover-timeout), or the
//     connection fails before any byte, the kept bytes are replayed on a connection
//     through the best other member. The first connection stays open: whichever
//     answers first wins and the other is closed. At most one retry per connection;
//     after the first byte the wrapper only passes data through and lets sing's copy
//     unwrap it.
//  3. The first member is blamed only with proof: the other member answered (its
//     first byte; within T when the first member was retried for being silent or
//     closing). Then it is marked suspect and charged a real failure, which adds
//     fail-penalty to its score for 10 minutes, and other connections still waiting
//     on it retry at once. When the other member fails too, nobody is blamed.
//
// Health checks (a URL test of the group itself) and a pinned member are not retried.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/network"
	"golang.org/x/net/publicsuffix"
)

const (
	rxDefaultFailoverTimeout = 3000 * time.Millisecond
	rxMinFailoverTimeout     = 500 * time.Millisecond
	rxMaxFailoverTimeout     = 30 * time.Second
	rxReplyTimeoutFloor      = 1500 * time.Millisecond
	rxFailoverBufCap         = 64 << 10
	rxRealFailWindow         = 10 * time.Minute
	rxRealFailDedup          = 5 * time.Second // one incident, however many connections saw it
	rxMaxRealFails           = rxMaxScoreWindow
	rxCascadeMembers         = 3 // distinct members blamed within the window = widespread
	rxCascadeWindow          = 60 * time.Second
	rxCascadeHold            = 60 * time.Second
	rxTargetTTL              = 10 * time.Minute // per-target blame
	rxMaxTargets             = 4096             // per group, oldest evicted
	rxEscalateTargets        = 2                // failed domain targets that blame the member for the group
	rxEscalateIPTargets      = 3                // failed targets, IP-only ones included, that do the same
)

var errRXNoAlternative = errors.New("no other member")

func rxFailoverTimeoutOption(ms int) time.Duration {
	if ms <= 0 {
		return rxDefaultFailoverTimeout
	}
	d := time.Duration(ms) * time.Millisecond
	if d < rxMinFailoverTimeout {
		d = rxMinFailoverTimeout
	}
	if d > rxMaxFailoverTimeout {
		d = rxMaxFailoverTimeout
	}
	return d
}

// --- group side -----------------------------------------------------------------

// realFailsLocked counts the real failures charged to p in the last 10 minutes, not those
// before since (the forgiving run of its health checks, see baseScoreSince; zero: all).
func (r *rxURLTest) realFailsLocked(p C.Proxy, now, since time.Time) int64 {
	var n int64
	for _, t := range r.realFails[p] {
		if now.Sub(t) <= rxRealFailWindow && !t.Before(since) {
			n++
		}
	}
	return n
}

func (r *rxURLTest) pruneRealFailsLocked(proxies []C.Proxy, now time.Time) {
	for p, fails := range r.realFails {
		if !rxIsMember(p, proxies) {
			delete(r.realFails, p)
			continue
		}
		i := 0
		for i < len(fails) && now.Sub(fails[i]) > rxRealFailWindow {
			i++
		}
		switch {
		case i == len(fails):
			delete(r.realFails, p)
		case i > 0:
			r.realFails[p] = append([]time.Time(nil), fails[i:]...)
		}
	}
}

// charge blames p for a failure another member proved for one connection to target.
// The blame is for that target only: connections to it avoid p for 10 minutes. When p
// has failed for rxEscalateTargets domain targets, or rxEscalateIPTargets targets counting
// bare-IP ones (one app's own servers often span several /24s), within that time (a broken entry hits a
// second target within seconds), or target is "" (a UDP listen, no destination
// involved), p is blamed for the group: selection leaves it at once (suspect until its
// next own sample) and its score carries a real failure for 10 minutes. Connections
// still waiting for p's first byte (to target, or all of them for the group) retry now.
//
// Cascade guard: when blame for the group would hit rxCascadeMembers distinct members
// within rxCascadeWindow, the problem is not the members (a cross-border slowdown, the
// destination network): the blame of that window, per-target blame included, is taken
// back and nothing is blamed for rxCascadeHold. Per-target blame alone never trips it:
// one destination failing through every member only ever affects that destination.
// Retrying connections through other members goes on meanwhile.
func (r *rxURLTest) charge(u *URLTest, p C.Proxy, target string) {
	r.chargeIf(u, p, target, nil)
}

// chargeIf is charge unless valid (when given) reports the blame void by now: an outer
// fallback's cooldown started after it decided to blame (valid reads an atomic; no
// outer lock is taken under r.mu).
func (r *rxURLTest) chargeIf(u *URLTest, p C.Proxy, target string, valid func() bool) {
	now := time.Now()
	r.mu.Lock()
	if now.Before(r.guardUntil) {
		r.mu.Unlock()
		log.Debugln("[SmartLite] %s: %s not blamed: widespread problem", u.Name(), p.Name())
		return
	}
	if valid != nil && !valid() {
		r.mu.Unlock()
		log.Debugln("[SmartLite] %s: %s not blamed: the outer group's widespread cooldown started", u.Name(), p.Name())
		return
	}
	group := target == ""
	targets, escalated := 0, false
	if !group {
		r.markTargetLocked(target, p, now)
		domains, ips := r.failedTargetsLocked(p, now)
		targets = domains + ips
		escalated = domains >= rxEscalateTargets || targets >= rxEscalateIPTargets
		group = escalated
	}
	if group {
		for q, t := range r.charged {
			if now.Sub(t) > rxCascadeWindow {
				delete(r.charged, q)
			}
		}
		r.charged[p] = now
		if n := len(r.charged); n >= rxCascadeMembers {
			r.guardUntil = now.Add(rxCascadeHold)
			r.unchargeLocked(now.Add(-rxCascadeWindow))
			r.mu.Unlock()
			u.fastSingle.Reset()
			log.Infoln("[SmartLite] %s: %d members failed within %ds: widespread problem, no penalty",
				u.Name(), n, int(rxCascadeWindow.Seconds()))
			u.rxCue("cascade guard") // rx8: an outer fallback may verify the whole group
			return
		}
		r.suspect[p] = now
		if r.committed == p {
			r.committed = nil
		}
		fails := r.realFails[p]
		if n := len(fails); n == 0 || now.Sub(fails[n-1]) >= rxRealFailDedup {
			fails = append(fails, now)
			if len(fails) > rxMaxRealFails {
				fails = append([]time.Time(nil), fails[len(fails)-rxMaxRealFails:]...)
			}
			r.realFails[p] = fails
		}
	}
	r.mu.Unlock()
	switch {
	case escalated:
		log.Infoln("[SmartLite] %s: %s failed for %d targets: avoiding it for the group", u.Name(), p.Name(), targets)
	case !group:
		log.Infoln("[SmartLite] %s: %s failed for %s, avoiding it for that target", u.Name(), p.Name(), target)
	}
	if group {
		u.fastSingle.Reset()
	}

	r.wmu.Lock()
	waiting := make([]rxWaiter, 0, len(r.waiting[p]))
	for c := range r.waiting[p] {
		if group || c.rxWaitTarget() == target {
			waiting = append(waiting, c)
		}
	}
	r.wmu.Unlock()
	for _, c := range waiting {
		c.provenBad()
	}
	if len(waiting) > 0 {
		log.Infoln("[SmartLite] %s: %s proven bad, %d waiting connection(s) retry now", u.Name(), p.Name(), len(waiting))
	}
}

// markTargetLocked records that p failed for target, evicting the stalest target when
// the store is full.
func (r *rxURLTest) markTargetLocked(target string, p C.Proxy, now time.Time) {
	members := r.targetFails[target]
	if members == nil {
		if len(r.targetFails) >= rxMaxTargets {
			var oldest string
			var oldestAt time.Time
			for t, m := range r.targetFails {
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
			delete(r.targetFails, oldest)
		}
		members = map[C.Proxy]time.Time{}
		r.targetFails[target] = members
	}
	members[p] = now
}

// failedTargetsLocked counts the targets p failed for in the last rxTargetTTL: domains
// and bare-IP prefixes (keys from rxPrefixKey) apart.
func (r *rxURLTest) failedTargetsLocked(p C.Proxy, now time.Time) (domains, ips int) {
	for target, members := range r.targetFails {
		if at, ok := members[p]; ok && now.Sub(at) <= rxTargetTTL {
			if rxIsPrefixKey(target) {
				ips++
			} else {
				domains++
			}
		}
	}
	return domains, ips
}

// rxIsPrefixKey reports whether a target key is an IP prefix rather than a domain.
func rxIsPrefixKey(target string) bool {
	return strings.Contains(target, "/")
}

// targetBadLocked reports whether p failed for target in the last rxTargetTTL.
func (r *rxURLTest) targetBadLocked(target string, p C.Proxy, now time.Time) bool {
	at, ok := r.targetFails[target][p]
	return ok && now.Sub(at) <= rxTargetTTL
}

func (r *rxURLTest) pruneTargetsLocked(proxies []C.Proxy, now time.Time) {
	for target, members := range r.targetFails {
		for p, at := range members {
			if now.Sub(at) > rxTargetTTL || !rxIsMember(p, proxies) {
				delete(members, p)
			}
		}
		if len(members) == 0 {
			delete(r.targetFails, target)
		}
	}
}

// unchargeLocked takes back the blame given since: per-target blame and real failures
// from then on, and the suspect marks a charge set (marks from a recheck are kept).
func (r *rxURLTest) unchargeLocked(since time.Time) {
	for target, members := range r.targetFails {
		for p, at := range members {
			if !at.Before(since) {
				delete(members, p)
			}
		}
		if len(members) == 0 {
			delete(r.targetFails, target)
		}
	}
	for q, t := range r.charged {
		if mark, ok := r.suspect[q]; ok && mark.Equal(t) {
			delete(r.suspect, q)
		}
		delete(r.charged, q)
	}
	for q, fails := range r.realFails {
		i := len(fails)
		for i > 0 && !fails[i-1].Before(since) {
			i--
		}
		switch {
		case i == 0:
			delete(r.realFails, q)
		case i < len(fails):
			r.realFails[q] = append([]time.Time(nil), fails[:i]...)
		}
	}
}

// replyTimeout is T for a connection through p.
func (r *rxURLTest) replyTimeout(p C.Proxy, testUrl string) time.Duration {
	hist := rxHistory(p, testUrl)
	window := r.scoreWindow
	if window <= 0 {
		window = rxMaxScoreWindow
	}
	if len(hist) > window {
		hist = hist[len(hist)-window:]
	}
	delays := make([]int64, 0, len(hist))
	for _, h := range hist {
		if h.Delay != 0 {
			delays = append(delays, int64(h.Delay))
		}
	}
	if len(delays) == 0 {
		return r.failoverTimeout
	}
	t := 2 * time.Duration(rxMedian(delays)) * time.Millisecond
	if t < rxReplyTimeoutFloor {
		t = rxReplyTimeoutFloor
	}
	if t > r.failoverTimeout {
		t = r.failoverTimeout
	}
	return t
}

// pickAlt returns the best alive member other than failed, or nil: preferably one that
// is neither suspect nor blamed for target, then one that is not suspect, then any.
func (r *rxURLTest) pickAlt(u *URLTest, failed C.Proxy, udp bool, target string) C.Proxy {
	var proxies []C.Proxy
	for _, p := range u.GetProxies(false) {
		if p == failed || p.Name() == failed.Name() || (udp && !p.SupportUDP()) {
			continue
		}
		proxies = append(proxies, p)
	}
	if len(proxies) == 0 {
		return nil
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	suspect := func(p C.Proxy) bool { return r.isSuspectLocked(p, u.testUrl, now) }
	alt, _ := r.bestLocked(u.testUrl, proxies, func(p C.Proxy) bool {
		return suspect(p) || (target != "" && r.targetBadLocked(target, p, now))
	})
	if alt == nil {
		alt, _ = r.bestLocked(u.testUrl, proxies, suspect)
	}
	if alt == nil {
		alt, _ = r.bestLocked(u.testUrl, proxies, nil)
	}
	return alt
}

// rxPick runs after the group's choice in URLTest.DialContext: a member blamed for this
// connection's target is replaced, for this connection only, by the best other member
// that is neither suspect nor blamed for it (the group's choice stays). It also records
// the attempt for recheck.
func (u *URLTest) rxPick(ctx context.Context, metadata *C.Metadata, proxy C.Proxy) C.Proxy {
	if alt := u.rxAvoid(ctx, metadata, proxy); alt != nil {
		proxy = alt
	}
	rxRecordAttempt(ctx, u, proxy)
	return proxy
}

// rxAvoid returns the member to use instead of proxy for this connection, or nil.
func (u *URLTest) rxAvoid(ctx context.Context, metadata *C.Metadata, proxy C.Proxy) C.Proxy {
	if !u.rxAvoidAllowed(ctx, proxy) {
		return nil
	}
	r := u.rx
	r.mu.Lock()
	blamed := len(r.targetFails) > 0
	r.mu.Unlock()
	if !blamed { // the common case: no key to compute
		return nil
	}
	target := rxTargetKey(metadata)
	if target == "" {
		return nil
	}
	r.mu.Lock()
	bad := r.targetBadLocked(target, proxy, time.Now())
	r.mu.Unlock()
	if !bad {
		return nil
	}
	alt := r.pickAltStrict(u, proxy, target)
	if alt != nil {
		log.Debugln("[SmartLite] %s: avoid %s for %s, using %s", u.Name(), proxy.Name(), target, alt.Name())
	}
	return alt
}

// pickAltStrict is pickAlt's first choice only: alive, not suspect, not blamed for target.
func (r *rxURLTest) pickAltStrict(u *URLTest, failed C.Proxy, target string) C.Proxy {
	proxies := u.GetProxies(false)
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	alt, _ := r.bestLocked(u.testUrl, proxies, func(p C.Proxy) bool {
		return p == failed || p.Name() == failed.Name() || r.isSuspectLocked(p, u.testUrl, now) || r.targetBadLocked(target, p, now)
	})
	return alt
}

// rxTargetKey is the destination per-target blame is kept for: the registrable domain
// of the host (subdomains share it), else the IPv4 /24 or IPv6 /48 of the address.
func rxTargetKey(m *C.Metadata) string {
	host := strings.TrimSuffix(strings.ToLower(m.Host), ".")
	if host != "" {
		if ip, err := netip.ParseAddr(host); err == nil {
			return rxPrefixKey(ip)
		}
		if d, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
			return d
		}
		return host
	}
	if m.DstIP.IsValid() {
		return rxPrefixKey(m.DstIP)
	}
	return ""
}

func rxPrefixKey(ip netip.Addr) string {
	ip = ip.Unmap().WithZone("")
	bits := 48
	if ip.Is4() {
		bits = 24
	}
	prefix, err := ip.Prefix(bits)
	if err != nil {
		return ip.String()
	}
	return prefix.String()
}

// rxFailoverAllowed: not for health checks (they measure the member itself, and recheck
// covers them), not for a pinned member, and only with another member to go to. Not
// either for one attempt of an outer fallback's relay plan (rx8): that plan races it.
func (u *URLTest) rxFailoverAllowed(ctx context.Context, proxy C.Proxy) bool {
	// rx8: a policy (REJECT...) is the group's answer, never a failed route to relay past
	return !C.RXCoordinatedFrom(ctx) && u.rxAvoidAllowed(ctx, proxy) && !rxIsPolicy(proxy)
}

// rxAvoidAllowed is rxFailoverAllowed for per-target avoidance, which an outer relay
// attempt keeps (it only picks the member, it does not race). Probes never avoid: they
// must measure the member they were sent to.
func (u *URLTest) rxAvoidAllowed(ctx context.Context, proxy C.Proxy) bool {
	r := u.rx
	if r == nil || !r.failover || proxy == nil || C.URLTestTraceFrom(ctx) != nil || C.RXProbeFrom(ctx) {
		return false
	}
	r.mu.Lock()
	pinned := r.pinned == proxy
	r.mu.Unlock()
	return !pinned && len(u.GetProxies(false)) > 1
}

// rxDialPrimary replaces the member dial in URLTest.DialContext. With failover it gives
// the member a budget of min(T, half the time the caller has left): a dial still
// running after it (a blackholed entry, SYN unanswered) yields an *rxSlowDial error, so
// rxFailoverDial tries another member while this dial goes on in the background.
func (u *URLTest) rxDialPrimary(ctx context.Context, metadata *C.Metadata, proxy C.Proxy) (C.Conn, error) {
	if !u.rxFailoverAllowed(ctx, proxy) {
		return proxy.DialContext(ctx, metadata)
	}
	budget := u.rx.replyTimeout(proxy, u.testUrl)
	if deadline, ok := ctx.Deadline(); ok {
		if half := time.Until(deadline) / 2; half < budget {
			budget = half
		}
	}
	if budget <= 0 {
		return proxy.DialContext(ctx, metadata)
	}
	result := make(chan rxDialResult, 1)
	go func() {
		c, err := proxy.DialContext(ctx, metadata)
		result <- rxDialResult{c, err}
	}()
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case r := <-result:
		return r.conn, r.err
	case <-timer.C:
		return nil, &rxSlowDial{budget: budget, result: result}
	}
}

type rxDialResult struct {
	conn C.Conn
	err  error
}

// rxSlowDial is a member dial that overran its budget and still runs.
type rxSlowDial struct {
	budget time.Duration
	result chan rxDialResult
}

func (e *rxSlowDial) Error() string {
	return fmt.Sprintf("no connection in %dms", e.budget.Milliseconds())
}

// abandon closes the dial's connection if it still succeeds.
func (e *rxSlowDial) abandon() {
	go func() {
		if r := <-e.result; r.err == nil && r.conn != nil {
			_ = r.conn.Close()
		}
	}()
}

// wait returns the dial's own result, or abandons it when ctx ends first.
func (e *rxSlowDial) wait(ctx context.Context) (C.Conn, error) {
	select {
	case r := <-e.result:
		return r.conn, r.err
	case <-ctx.Done():
		e.abandon()
		return nil, ctx.Err()
	}
}

// rxFailoverDial runs at the end of URLTest.DialContext with the upstream result.
func (u *URLTest) rxFailoverDial(ctx context.Context, metadata *C.Metadata, proxy C.Proxy, c C.Conn, err error) (C.Conn, error) {
	var slow *rxSlowDial
	isSlow := err != nil && errors.As(err, &slow)
	if !u.rxFailoverAllowed(ctx, proxy) {
		if isSlow { // allowed a moment ago (e.g. pinned since): finish the dial as upstream
			pc, perr := slow.wait(ctx)
			if perr != nil {
				return nil, perr
			}
			pc.AppendToChains(u)
			return pc, nil
		}
		return c, err
	}
	if err == nil {
		return newRXFailoverConn(ctx, u, proxy, metadata, c, rxFoIdle, nil, ""), nil
	}
	if ctx.Err() != nil {
		if isSlow {
			slow.abandon()
		}
		return c, err
	}
	alt := u.rx.pickAlt(u, proxy, false, rxTargetKey(metadata))
	if alt == nil {
		if isSlow {
			return u.rxLateDial(ctx, metadata, proxy, slow)
		}
		return c, err
	}
	if isSlow {
		return u.rxRaceDial(ctx, metadata, proxy, alt, slow)
	}

	// a dial error before the budget: a refusal or reset proves the member broken
	// whenever the other member answers; a timeout of its own only when the other
	// member does better within the member's T
	reason := fmt.Sprintf("dial failed (%v)", err)
	var proofIn time.Duration
	if rxIsTimeout(err) {
		proofIn = u.rx.replyTimeout(proxy, u.testUrl)
	}
	start := time.Now()
	ac, aerr := alt.DialContext(ctx, metadata)
	if aerr != nil {
		if ctx.Err() == nil {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too: destination problem, no penalty",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
		}
		return c, err
	}
	ac.AppendToChains(u)
	return u.rxAltConn(ctx, metadata, proxy, alt, ac, reason, start, proofIn), nil
}

// rxAltConn wraps a connection through alt dialed instead of proxy; proxy is blamed when
// alt's first byte comes within proofIn of start (any time when proofIn is 0).
func (u *URLTest) rxAltConn(ctx context.Context, metadata *C.Metadata, proxy, alt C.Proxy, ac C.Conn, reason string, start time.Time, proofIn time.Duration) C.Conn {
	fc := newRXFailoverConn(ctx, u, proxy, metadata, ac, rxFoAlt, alt, reason)
	fc.altSince, fc.proofIn = start, proofIn
	return fc
}

// rxLateDial waits for the member's own slow dial.
func (u *URLTest) rxLateDial(ctx context.Context, metadata *C.Metadata, proxy C.Proxy, slow *rxSlowDial) (C.Conn, error) {
	pc, perr := slow.wait(ctx)
	if perr != nil {
		return nil, perr
	}
	pc.AppendToChains(u)
	return newRXFailoverConn(ctx, u, proxy, metadata, pc, rxFoIdle, nil, ""), nil
}

// rxRaceDial dials alt while the member's slow dial goes on; the first connection wins.
// The member is blamed only if alt connects and answers within the member's budget,
// counted from the start of alt's dial: in a general slowdown both are slow.
func (u *URLTest) rxRaceDial(ctx context.Context, metadata *C.Metadata, proxy, alt C.Proxy, slow *rxSlowDial) (C.Conn, error) {
	reason := slow.Error()
	mc := *metadata // the member's dial still uses metadata
	start := time.Now()
	altResult := make(chan rxDialResult, 1)
	go func() {
		ac, aerr := alt.DialContext(ctx, &mc)
		altResult <- rxDialResult{ac, aerr}
	}()
	abandonAlt := func() {
		go func() {
			if r := <-altResult; r.err == nil && r.conn != nil {
				_ = r.conn.Close()
			}
		}()
	}
	failedToo := func(aerr error) {
		if ctx.Err() == nil {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name(), aerr)
		}
	}

	select {
	case r := <-slow.result:
		if r.err == nil { // the member connected first after all
			abandonAlt()
			log.Debugln("[SmartLite] %s: %s %s (%s) but connected before %s, kept",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
			r.conn.AppendToChains(u)
			return newRXFailoverConn(ctx, u, proxy, metadata, r.conn, rxFoIdle, nil, ""), nil
		}
		var ar rxDialResult
		select { // the member failed: alt is all that is left
		case ar = <-altResult:
		case <-ctx.Done():
			abandonAlt()
			return nil, r.err
		}
		if ar.err != nil {
			failedToo(ar.err)
			return nil, r.err
		}
		ar.conn.AppendToChains(u)
		return u.rxAltConn(ctx, metadata, proxy, alt, ar.conn, fmt.Sprintf("%s, then failed (%v)", reason, r.err), start, slow.budget), nil
	case ar := <-altResult:
		if ar.err != nil {
			failedToo(ar.err)
			return u.rxLateDial(ctx, metadata, proxy, slow)
		}
		slow.abandon()
		ar.conn.AppendToChains(u)
		return u.rxAltConn(ctx, metadata, proxy, alt, ar.conn, reason, start, slow.budget), nil
	case <-ctx.Done():
		slow.abandon()
		abandonAlt()
		return nil, ctx.Err()
	}
}

func rxIsTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// rxFailoverListen runs at the end of URLTest.ListenPacketContext: UDP gets dial retry
// only, and a working listen through the other member is the proof.
func (u *URLTest) rxFailoverListen(ctx context.Context, metadata *C.Metadata, proxy C.Proxy, pc C.PacketConn, err error) (C.PacketConn, error) {
	if err == nil || ctx.Err() != nil || !u.rxFailoverAllowed(ctx, proxy) {
		return pc, err
	}
	alt := u.rx.pickAlt(u, proxy, true, "")
	if alt == nil {
		return pc, err
	}
	reason := fmt.Sprintf("udp dial failed (%v)", err)
	apc, aerr := alt.ListenPacketContext(ctx, metadata)
	if aerr != nil {
		if ctx.Err() == nil {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too: destination problem, no penalty",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
		}
		return pc, err
	}
	apc.AppendToChains(u)
	log.Infoln("[SmartLite] %s: %s %s (%s), retried via %s: ok", u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
	u.rx.charge(u, proxy, "") // a listen does not reach the destination: blame for the group
	return apc, nil
}

// rxDetached keeps a context's values but not its deadline or cancellation (go1.20 has
// no context.WithoutCancel): the dial context of a connection ends long before a retry.
type rxDetached struct{ parent context.Context }

func (d rxDetached) Deadline() (time.Time, bool) { return time.Time{}, false }
func (d rxDetached) Done() <-chan struct{}       { return nil }
func (d rxDetached) Err() error                  { return nil }
func (d rxDetached) Value(key any) any           { return d.parent.Value(key) }

func rxIsClientHello(b []byte) bool {
	// TLS record: handshake (0x16), version 3.x, then handshake type ClientHello (1)
	return len(b) >= 6 && b[0] == 0x16 && b[1] == 0x03 && b[2] <= 0x04 && b[5] == 0x01
}

func rxDeadlinePassed(dl time.Time) bool {
	return !dl.IsZero() && !time.Now().Before(dl)
}

// rxCloseWrite half-closes conn if it can; ok is false when it cannot.
func rxCloseWrite(conn C.Conn) (ok bool, err error) {
	if wc, isWC := common.Cast[network.WriteCloser](conn); isWC {
		return true, wc.CloseWrite()
	}
	return false, nil
}

// --- connection side ------------------------------------------------------------

type rxFoPhase uint8

const (
	rxFoIdle   rxFoPhase = iota // fewer than 6 bytes written: not decided yet
	rxFoArmed                   // a ClientHello went out: keeping client bytes, timer running
	rxFoSwitch                  // dialing another member and replaying
	rxFoRace                    // both connections have the bytes: the first answer wins
	rxFoLast                    // the other member failed: the first one alone, no retry
	rxFoAlt                     // dial retry: on the other member, waiting for its first byte
	rxFoPass                    // plain pass-through, final
)

// rxSwitch is one retry through another member, until its replay went out.
type rxSwitch struct {
	done     chan struct{} // closed when the switch is over, whatever the outcome
	finished bool
	aborted  bool // the first member answered meanwhile
	cancel   context.CancelFunc
	conn     C.Conn // the new connection once dialed, so Close can stop its replay
}

// rxRace is the other member's connection racing the first one for the first byte.
type rxRace struct {
	conn     C.Conn
	alt      C.Proxy
	since    time.Time     // when it got the replay
	done     chan struct{} // closed when the race is decided or the conn closed
	resolved bool
}

type rxFailoverConn struct {
	u       *URLTest
	primary C.Proxy
	meta    C.Metadata    // copy of the dial metadata, for the retry
	target  string        // rxTargetKey of meta
	timeout time.Duration // T of primary

	mu        sync.Mutex
	base      context.Context // the dial context's values; nil once no retry can happen
	conn      C.Conn          // the connection Read and Write use
	gen       uint32          // bumped when conn is replaced
	phase     rxFoPhase
	buf       []byte
	timer     *time.Timer
	sw        *rxSwitch
	race      *rxRace
	pending   []byte // first bytes of a race winner not read yet
	oldDead   bool   // the first connection failed before a byte
	closed    bool
	alt       C.Proxy       // rxFoAlt: the member dialed instead
	altSince  time.Time     // rxFoAlt: when
	reason    string        // why primary was left
	proofIn   time.Duration // the other member must answer within this to blame primary; 0 = any time
	readDL    time.Time
	writeDL   time.Time
	dlChanged chan struct{} // closed and replaced when a deadline changes
	writeShut bool
	chains    []C.ProxyAdapter // appended by callers after the dial
}

var _ C.Conn = (*rxFailoverConn)(nil)

func newRXFailoverConn(ctx context.Context, u *URLTest, primary C.Proxy, metadata *C.Metadata, conn C.Conn, phase rxFoPhase, alt C.Proxy, reason string) *rxFailoverConn {
	c := &rxFailoverConn{
		u:         u,
		primary:   primary,
		meta:      *metadata,
		target:    rxTargetKey(metadata),
		timeout:   u.rx.replyTimeout(primary, u.testUrl),
		base:      rxDetached{ctx},
		conn:      conn,
		phase:     phase,
		alt:       alt,
		reason:    reason,
		dlChanged: make(chan struct{}),
	}
	if phase == rxFoAlt {
		c.base = nil
		c.altSince = time.Now()
	}
	return c
}

func (c *rxFailoverConn) current() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

// passConn returns the final connection once the wrapper only passes data through.
func (c *rxFailoverConn) passConn() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == rxFoPass && !c.closed && len(c.pending) == 0 {
		return c.conn
	}
	return nil
}

func (c *rxFailoverConn) dest() string { return c.meta.RemoteAddress() }

// armLocked starts watching for the first byte; buf holds the ClientHello so far.
func (c *rxFailoverConn) armLocked() {
	c.phase = rxFoArmed
	c.timer = time.AfterFunc(c.timeout, c.onTimeout)
	c.u.rx.addWaiter(c.primary, c)
}

func (r *rxURLTest) addWaiter(p C.Proxy, w rxWaiter) {
	r.wmu.Lock()
	set := r.waiting[p]
	if set == nil {
		set = map[rxWaiter]struct{}{}
		r.waiting[p] = set
	}
	set[w] = struct{}{}
	r.wmu.Unlock()
}

func (r *rxURLTest) removeWaiter(p C.Proxy, w rxWaiter) {
	r.wmu.Lock()
	if set := r.waiting[p]; set != nil {
		delete(set, w)
		if len(set) == 0 {
			delete(r.waiting, p)
		}
	}
	r.wmu.Unlock()
}

func (c *rxFailoverConn) rxWaitTarget() string { return c.target }

// leaveArmedLocked stops the timer and the registration; safe to call in any phase.
func (c *rxFailoverConn) leaveArmedLocked() {
	if c.timer == nil {
		return
	}
	c.timer.Stop()
	c.timer = nil
	c.u.rx.removeWaiter(c.primary, c)
}

func (c *rxFailoverConn) passLocked() {
	c.leaveArmedLocked()
	c.phase = rxFoPass
	c.buf = nil
	c.base = nil
}

// resolveRaceLocked ends the race and returns the other member's connection.
func (c *rxFailoverConn) resolveRaceLocked() *rxRace {
	rc := c.race
	if rc != nil && !rc.resolved {
		rc.resolved = true
		close(rc.done)
	}
	c.race = nil
	return rc
}

func (c *rxFailoverConn) onTimeout() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.phase == rxFoArmed {
		c.startSwitchLocked(fmt.Sprintf("no reply in %dms", c.timeout.Milliseconds()), c.timeout)
	}
}

// provenBad: another connection proved primary bad; retry now if still waiting.
func (c *rxFailoverConn) provenBad() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.phase == rxFoArmed {
		c.startSwitchLocked("no reply yet, proven bad on another connection", c.timeout)
	}
}

func (c *rxFailoverConn) startSwitchLocked(reason string, proofIn time.Duration) {
	c.leaveArmedLocked()
	base := c.base
	if base == nil { // cannot happen while armed; never dial with a nil context
		base = context.Background()
	}
	ctx, cancel := context.WithTimeout(base, C.DefaultTCPTimeout)
	sw := &rxSwitch{done: make(chan struct{}), cancel: cancel}
	c.sw, c.phase, c.reason, c.proofIn = sw, rxFoSwitch, reason, proofIn
	data := c.buf
	c.buf, c.base = nil, nil
	go c.runSwitch(ctx, sw, data)
}

func (c *rxFailoverConn) finishSwitchLocked(sw *rxSwitch) {
	if !sw.finished {
		sw.finished = true
		close(sw.done)
	}
}

// runSwitch dials the other member and replays data, then races both connections.
func (c *rxFailoverConn) runSwitch(ctx context.Context, sw *rxSwitch, data []byte) {
	defer sw.cancel()
	alt := c.u.rx.pickAlt(c.u, c.primary, false, c.target)
	var nc C.Conn
	err := errRXNoAlternative
	if alt != nil {
		m := c.meta
		nc, err = alt.DialContext(ctx, &m)
		if err == nil {
			c.mu.Lock()
			live := !c.closed && !sw.aborted
			if live {
				sw.conn = nc
			}
			c.mu.Unlock()
			if !live {
				_ = nc.Close()
				return
			}
			if _, err = nc.Write(data); err != nil {
				_ = nc.Close()
				nc = nil
			}
		}
	}

	c.mu.Lock()
	if c.closed || sw.aborted || c.sw != sw {
		c.mu.Unlock()
		if nc != nil {
			_ = nc.Close()
		}
		return
	}
	if nc == nil { // keep the first connection, like upstream
		c.finishSwitchLocked(sw)
		c.phase = rxFoLast
		if c.oldDead {
			c.passLocked()
		}
		reason := c.reason
		c.mu.Unlock()
		if alt == nil {
			log.Debugln("[SmartLite] %s: %s %s (%s), no other member to retry", c.u.Name(), c.primary.Name(), reason, c.dest())
		} else {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name(), err)
		}
		return
	}
	nc.AppendToChains(c.u)
	for _, a := range c.chains {
		nc.AppendToChains(a)
	}
	if !c.writeDL.IsZero() {
		_ = nc.SetWriteDeadline(c.writeDL)
	}
	rc := &rxRace{conn: nc, alt: alt, since: time.Now(), done: make(chan struct{})}
	c.race, c.phase = rc, rxFoRace
	shut := c.writeShut
	c.finishSwitchLocked(sw)
	c.mu.Unlock()

	if shut {
		_, _ = rxCloseWrite(nc)
	}
	go c.raceRead(rc)
}

// raceRead waits for the other member's first byte; the first connection is read by Read.
// It reads without the caller's read deadline: the race ends by an answer, an error, the
// first connection's answer (which closes this one) or Close.
func (c *rxFailoverConn) raceRead(rc *rxRace) {
	b := make([]byte, 16<<10)
	n, err := rc.conn.Read(b)

	c.mu.Lock()
	if c.closed || c.race != rc || rc.resolved {
		c.mu.Unlock()
		_ = rc.conn.Close() // lost the race, or closed
		return
	}
	c.resolveRaceLocked()
	reason := c.reason
	if n > 0 { // the other member answered first
		old := c.conn
		c.conn, c.gen, c.pending = rc.conn, c.gen+1, b[:n]
		c.passLocked()
		if !c.readDL.IsZero() {
			_ = rc.conn.SetReadDeadline(c.readDL)
		}
		if !c.writeDL.IsZero() {
			_ = rc.conn.SetWriteDeadline(c.writeDL)
		}
		inTime := c.proofIn == 0 || time.Since(rc.since) <= c.proofIn
		c.mu.Unlock()
		_ = old.Close()
		if inTime {
			log.Infoln("[SmartLite] %s: %s %s (%s), retried via %s: ok", c.u.Name(), c.primary.Name(), reason, c.dest(), rc.alt.Name())
			c.u.rx.charge(c.u, c.primary, c.target)
		} else {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s answered late: slow destination, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), rc.alt.Name())
		}
		return
	}
	// the other member failed before a byte: the first one is all that is left
	if c.oldDead {
		c.passLocked()
	} else {
		c.phase = rxFoLast
	}
	c.mu.Unlock()
	_ = rc.conn.Close()
	log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
		c.u.Name(), c.primary.Name(), reason, c.dest(), rc.alt.Name(), err)
}

// gotData records the first byte read from the connection of generation gen. False
// means the bytes came from a connection already replaced and must be dropped.
func (c *rxFailoverConn) gotData(gen uint32) bool {
	c.mu.Lock()
	if gen != c.gen {
		c.mu.Unlock()
		return false
	}
	var drop C.Conn
	kept := ""
	switch c.phase {
	case rxFoIdle, rxFoArmed:
		c.passLocked()
	case rxFoSwitch: // answered while the other member was being dialed
		sw := c.sw
		sw.aborted = true
		sw.cancel()
		drop = sw.conn
		c.finishSwitchLocked(sw)
		c.passLocked()
		kept = "before the retry was ready"
	case rxFoRace: // answered before the other member
		if rc := c.resolveRaceLocked(); rc != nil {
			drop = rc.conn
		}
		c.passLocked()
		kept = "first in the race"
	case rxFoLast:
		c.passLocked()
		kept = "after the other member failed"
	case rxFoAlt:
		inTime := c.proofIn == 0 || time.Since(c.altSince) <= c.proofIn
		alt, reason := c.alt, c.reason
		c.passLocked()
		c.mu.Unlock()
		if inTime {
			log.Infoln("[SmartLite] %s: %s %s (%s), retried via %s: ok", c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name())
			c.u.rx.charge(c.u, c.primary, c.target)
		} else {
			log.Infoln("[SmartLite] %s: %s %s (%s), %s slow too (%dms): no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name(), time.Since(c.altSince).Milliseconds())
		}
		return true
	}
	reason := c.reason
	c.mu.Unlock()
	if drop != nil {
		_ = drop.Close()
	}
	if kept != "" {
		log.Debugln("[SmartLite] %s: %s %s (%s) but answered %s, kept", c.u.Name(), c.primary.Name(), reason, c.dest(), kept)
	}
	return true
}

// wait blocks until done is closed, the deadline of the direction passes, or Close.
func (c *rxFailoverConn) wait(done <-chan struct{}, read bool) error {
	for {
		select {
		case <-done:
			return nil
		default:
		}
		c.mu.Lock()
		dl := c.writeDL
		if read {
			dl = c.readDL
		}
		changed := c.dlChanged
		c.mu.Unlock()

		var expired <-chan time.Time
		var timer *time.Timer
		if !dl.IsZero() {
			d := time.Until(dl)
			if d <= 0 {
				return os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(d)
			expired = timer.C
		}
		select {
		case <-done:
			if timer != nil {
				timer.Stop()
			}
			return nil
		case <-expired:
			return os.ErrDeadlineExceeded
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

// failed handles an error of the connection of generation gen before its first byte.
// For a read, retry means read again; for a write, it means the bytes were delivered by
// the replay. Otherwise it returns err (or the deadline error of a wait).
func (c *rxFailoverConn) failed(gen uint32, err error, read bool) (retry bool, _ error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false, err
	}
	if gen != c.gen {
		c.mu.Unlock()
		return true, nil
	}
	dl := c.writeDL
	if read {
		dl = c.readDL
	}
	if rxDeadlinePassed(dl) { // the caller's own deadline, not the node's fault
		c.mu.Unlock()
		return false, err
	}
	var done chan struct{}
	switch c.phase {
	case rxFoArmed:
		c.oldDead = true
		what := "write failed"
		if read {
			what = "closed before reply"
		}
		c.startSwitchLocked(fmt.Sprintf("%s (%v)", what, err), c.timeout)
		done = c.sw.done
	case rxFoSwitch:
		c.oldDead = true
		done = c.sw.done
	case rxFoRace:
		c.oldDead = true
		done = c.race.done
	case rxFoLast:
		if read {
			reason := c.reason
			c.passLocked()
			c.mu.Unlock()
			log.Debugln("[SmartLite] %s: %s %s (%s), failed after the other member did: %v", c.u.Name(), c.primary.Name(), reason, c.dest(), err)
			return false, err
		}
		c.mu.Unlock()
		return false, err
	case rxFoAlt:
		if read {
			alt, reason := c.alt, c.reason
			c.passLocked()
			c.mu.Unlock()
			log.Infoln("[SmartLite] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name(), err)
			return false, err
		}
		c.mu.Unlock()
		return false, err
	default:
		c.mu.Unlock()
		return false, err
	}
	c.mu.Unlock()

	for {
		if werr := c.wait(done, read); werr != nil {
			return false, werr
		}
		c.mu.Lock()
		switch {
		case c.closed:
			c.mu.Unlock()
			return false, err
		case c.gen != gen:
			c.mu.Unlock()
			return true, nil
		case c.phase == rxFoRace:
			if !read { // the replay carried these bytes
				c.mu.Unlock()
				return true, nil
			}
			done = c.race.done // the switch is over: wait for the other member's answer
			c.mu.Unlock()
		default:
			c.mu.Unlock()
			return false, err
		}
	}
}

// Read implements net.Conn.
func (c *rxFailoverConn) Read(p []byte) (int, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		if len(c.pending) > 0 {
			n := copy(p, c.pending)
			c.pending = c.pending[n:]
			if len(c.pending) == 0 {
				c.pending = nil
			}
			c.mu.Unlock()
			return n, nil
		}
		conn, gen, phase := c.conn, c.gen, c.phase
		c.mu.Unlock()

		n, err := conn.Read(p)
		if phase == rxFoPass {
			return n, err
		}
		if n > 0 {
			if c.gotData(gen) {
				return n, err
			}
			continue // stale bytes of a replaced connection
		}
		if err == nil {
			return 0, nil
		}
		retry, err := c.failed(gen, err, true)
		if !retry {
			return 0, err
		}
	}
}

// Write implements net.Conn.
func (c *rxFailoverConn) Write(b []byte) (int, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		var wait chan struct{}
		switch c.phase {
		case rxFoSwitch: // the bytes must follow the replay
			wait = c.sw.done
		case rxFoRace: // and go to the connection that wins
			wait = c.race.done
		case rxFoIdle:
			if len(b) > 0 { // an empty write (tunnel's handshake without data) decides nothing
				c.buf = append(c.buf, b...)
				if len(c.buf) >= 6 { // enough to tell a ClientHello
					if rxIsClientHello(c.buf) && len(c.buf) <= rxFailoverBufCap {
						c.armLocked()
					} else {
						c.passLocked()
					}
				}
			}
		case rxFoArmed:
			if len(c.buf)+len(b) > rxFailoverBufCap {
				c.passLocked() // too much to keep: behave like upstream
			} else {
				c.buf = append(c.buf, b...)
			}
		}
		if wait != nil {
			c.mu.Unlock()
			if err := c.wait(wait, false); err != nil {
				return 0, err
			}
			continue
		}
		conn, gen, kept := c.conn, c.gen, c.phase == rxFoArmed
		c.mu.Unlock()

		n, err := conn.Write(b)
		if err == nil || !kept {
			return n, err
		}
		// b is in the replay: a successful retry delivers it
		retry, ferr := c.failed(gen, err, false)
		if retry {
			return len(b), nil
		}
		return n, ferr
	}
}

// ReadBuffer implements N.ExtendedReader.
func (c *rxFailoverConn) ReadBuffer(buffer *buf.Buffer) error {
	if conn := c.passConn(); conn != nil {
		return conn.ReadBuffer(buffer)
	}
	n, err := c.Read(buffer.FreeBytes())
	buffer.Truncate(n)
	if n > 0 && err == io.EOF {
		return nil
	}
	return err
}

// WriteBuffer implements N.ExtendedWriter.
func (c *rxFailoverConn) WriteBuffer(buffer *buf.Buffer) error {
	if conn := c.passConn(); conn != nil {
		// The caller sized buffer's headroom for the connection current when its copy
		// started; after a switch the final one may need more (vision: 2 bytes front).
		if buffer.Start() >= N.CalculateFrontHeadroom(conn) && buffer.FreeLen() >= N.CalculateRearHeadroom(conn) {
			return conn.WriteBuffer(buffer)
		}
		defer buffer.Release()
		_, err := conn.Write(buffer.Bytes())
		return err
	}
	defer buffer.Release()
	_, err := c.Write(buffer.Bytes())
	return err
}

// Close implements net.Conn; it also ends a retry in progress.
func (c *rxFailoverConn) Close() error {
	c.mu.Lock()
	var pending C.Conn
	if !c.closed {
		c.closed = true
		c.leaveArmedLocked()
		if sw := c.sw; sw != nil && !sw.finished {
			sw.cancel()
			pending = sw.conn
			c.finishSwitchLocked(sw)
		}
		if rc := c.resolveRaceLocked(); rc != nil {
			pending = rc.conn
		}
		c.buf, c.base, c.pending = nil, nil, nil
	}
	conn := c.conn
	c.mu.Unlock()
	if pending != nil {
		_ = pending.Close()
	}
	return conn.Close()
}

// CloseWrite half-closes the current connection and the racing or next one.
func (c *rxFailoverConn) CloseWrite() error {
	c.mu.Lock()
	c.writeShut = true
	conn := c.conn
	var racing C.Conn
	if c.race != nil {
		racing = c.race.conn
	}
	c.mu.Unlock()
	if racing != nil {
		_, _ = rxCloseWrite(racing)
	}
	if ok, err := rxCloseWrite(conn); ok {
		return err
	}
	return c.Close() // what N.Relay does for a connection without half-close
}

func (c *rxFailoverConn) setDeadlineLocked(read, write bool, t time.Time) error {
	if read {
		c.readDL = t
	}
	if write {
		c.writeDL = t
		if c.race != nil {
			_ = c.race.conn.SetWriteDeadline(t)
		}
	}
	if c.phase != rxFoPass {
		close(c.dlChanged)
		c.dlChanged = make(chan struct{})
	}
	switch {
	case read && write:
		return c.conn.SetDeadline(t)
	case read:
		return c.conn.SetReadDeadline(t)
	default:
		return c.conn.SetWriteDeadline(t)
	}
}

func (c *rxFailoverConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(true, true, t)
}

func (c *rxFailoverConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(true, false, t)
}

func (c *rxFailoverConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(false, true, t)
}

func (c *rxFailoverConn) LocalAddr() net.Addr  { return c.current().LocalAddr() }
func (c *rxFailoverConn) RemoteAddr() net.Addr { return c.current().RemoteAddr() }

// Chains implements C.Connection.
func (c *rxFailoverConn) Chains() C.Chain { return c.current().Chains() }

// ProviderChains implements C.Connection.
func (c *rxFailoverConn) ProviderChains() C.Chain { return c.current().ProviderChains() }

// RemoteDestination implements C.Connection.
func (c *rxFailoverConn) RemoteDestination() string { return c.current().RemoteDestination() }

// AppendToChains implements C.Connection; a retry's connection gets the same entries.
func (c *rxFailoverConn) AppendToChains(a C.ProxyAdapter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.chains = append(c.chains, a)
	c.conn.AppendToChains(a)
	if c.race != nil {
		c.race.conn.AppendToChains(a)
	}
}

// NeedHandshake forwards the current connection's EarlyConn state, so tunnel still
// writes the client's first bytes inside its dial retry loop.
func (c *rxFailoverConn) NeedHandshake() bool { return N.NeedHandshake(c.current()) }

// Upstream, ReaderReplaceable and WriterReplaceable let sing's copy unwrap the wrapper,
// but only once it passes data through; until then the *PossiblyReplaceable methods
// make the copy look again after every chunk.
func (c *rxFailoverConn) Upstream() any                   { return c.current() }
func (c *rxFailoverConn) ReaderReplaceable() bool         { return c.passConn() != nil }
func (c *rxFailoverConn) WriterReplaceable() bool         { return c.passConn() != nil }
func (c *rxFailoverConn) ReaderPossiblyReplaceable() bool { return c.passConn() == nil }
func (c *rxFailoverConn) WriterPossiblyReplaceable() bool { return c.passConn() == nil }
