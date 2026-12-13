package outboundgroup

// mihomo-rx (rx8k): layer 2 acting. The stall detector (component/rxstall, run once a
// second by tunnel/statistic) aggregates requests left unanswered per (member, group) pair
// of the connections' chains. An aggregate about member M of a live rx fallback F is
// evidence as the relay's proofs are: M is avoided for each of its targets (10 minutes)
// and cued for each (two domains or three targets: a verification). Nothing else is new:
// the verification, the confirm and the regression decide as before, except that the
// confirm does not take a passing probe for a transient while M has connections
// unanswered on two targets or more right then (stalling), nor such a member as its
// control.
//
// Guard: aggregates of two members of one group within the detector's window are a local
// or ISP problem (everything stalls): the group's widespread cooldown, nobody blamed.
//
// A member that is a group (a url-test) is judged by its current node, the one its new
// connections use at the decision (firstPath): requests still hanging through a node it
// has left say nothing of it (lab one-node-bad: a fallback leaves a member only when the
// member as a whole is bad). That holds for an aggregate and for stalling. A member that
// is a node is judged by all of its connections, as before. An aggregate of a member
// degraded already is no evidence (lab blip-a-20s: connections opened before the
// degrade); its connections are closed (below), nothing else.
//
// Closing (design §2.5): a degrade of M, whatever its cause, closes the connections
// through (M, F) unanswered at the detector's last sweep and still without an answer, so
// that their applications retry now, on the next member; a degrade moves only new
// connections. While M stays degraded, every sweep closes those unanswered since
// (requests that hang later on connections opened before the degrade: HTTP/2,
// keep-alive). A relay's proof against M for one target (memberProof: a new connection to
// it got no reply through M, the next member answered) closes the connections through
// (M, F) to that target unanswered right now (rx8l: real 12-12 23:44, two YouTube API
// connections hung 2m10s on a member avoided for their target, one target, no aggregate,
// until the member's degrade). Nothing else closes: not an aggregate's avoidance, a
// verification, a transient.

import (
	"fmt"
	"strings"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

// rxStallRecheck: a confirm that finds its member bad only by connections unanswered now
// (its probes and handshake passing) decides this much later, by the stall term alone:
// requests of a short outage may still wait on TCP's retransmission backoff (a doubled
// RTO) when the path is back already (lab blip-a-8s).
const rxStallRecheck = 8 * time.Second

func init() {
	rxstall.SetSink(rxStallSink)
	rxstall.SetSwept(rxStallSwept)
}

// rxStallMember resolves a pair: its group an rx fallback of the live configuration, its
// member one of the group's (by name); nil otherwise.
func rxStallMember(p rxstall.Pair) (*rxFb, C.Proxy) {
	g := tunnel.Proxies()[p.Group]
	if g == nil {
		return nil, nil
	}
	f, ok := g.Adapter().(*Fallback)
	if !ok || f.rx.st == nil {
		return nil, nil
	}
	for _, m := range f.GetProxies(false) {
		if m.Name() == p.Member {
			return f.rx.st, m
		}
	}
	return nil, nil
}

// rxStallSink takes an aggregate about a member of an rx fallback.
func rxStallSink(e rxstall.Event) {
	a := e.Agg
	if e.Kind != rxstall.Aggregate || a == nil {
		return
	}
	if s, m := rxStallMember(rxstall.Pair{Member: a.Member, Group: a.Group}); s != nil {
		s.stalled(m, a)
	}
}

// rxStallSwept takes each sweep's connections unanswered (act mode only): those through
// a member degraded in its rx fallback are closed.
func rxStallSwept(w map[rxstall.Pair]*rxstall.Waiting) {
	for p := range w {
		if s, m := rxStallMember(p); s != nil {
			s.closeDegraded(m)
		}
	}
}

// stalled acts on an aggregate of member m: per target, the relay's member proof (no TLS
// sample) and member cue; or, another member's aggregate within the window, the guard.
func (s *rxFb) stalled(m C.Proxy, a *rxstall.AggInfo) {
	all := fmt.Sprintf("%s stalled on %d connections to %d targets (%s)", m.Name(), a.Conns, len(a.Targets), strings.Join(a.Targets, ", "))
	if leaf := s.stallLeaf(m); leaf != "" {
		if a = a.Through(leaf, rxstall.DefaultParams()); a == nil {
			log.Debugln("[SmartLite] %s: %s, too few through its node %s now: not evidence", s.f.Name(), all, leaf)
			return
		}
	}
	now := s.now()
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return
	}
	if ms := s.peekLocked(m); ms != nil && ms.state == rxDegraded {
		s.mu.Unlock()
		log.Debugln("[SmartLite] %s: %s while degraded: not evidence", s.f.Name(), all)
		return
	}
	other, otherAt := "", time.Time{}
	for name, at := range s.stallAt {
		if now.Sub(at) >= rxstall.DefaultParams().Window {
			delete(s.stallAt, name)
		} else if name != m.Name() && (other == "" || at.After(otherAt)) {
			other, otherAt = name, at
		}
	}
	s.stallAt[m.Name()] = now
	if other != "" { // as a widespread verdict of a verification (rx_degrade.go verify)
		if !s.coolingLocked(now) {
			s.coolStartLocked(now)
		}
		s.coolUntil = now.Add(s.cooldown)
		taken := 0
		for name := range s.stallAt {
			taken += s.unavoidLocked(name, now.Add(-s.memberProofTTL))
		}
		s.mu.Unlock()
		log.Infoln("[SmartLite] %s: %s stalled on %d targets %ds after %s did: widespread problem, no penalty (cooldown %ds, %d avoidance(s) taken back)",
			s.f.Name(), m.Name(), len(a.Targets), int(now.Sub(otherAt).Seconds()), other, int(s.cooldown.Seconds()), taken)
		return
	}
	cool := s.coolingLocked(now)
	if !cool {
		for _, t := range a.Targets {
			s.proveLocked(t, m.Name(), "", now)
		}
	}
	s.mu.Unlock()
	for _, t := range a.Targets {
		s.memberCue(m, t, nil)
	}
	what := "avoiding them"
	if cool {
		what = "not avoided: widespread problem"
	}
	log.Infoln("[SmartLite] %s: %s stalled on %d connections to %d targets (%s), %s",
		s.f.Name(), m.Name(), a.Conns, len(a.Targets), strings.Join(a.Targets, ", "), what)
}

// stalling lists the targets of member m's connections unanswered at the detector's
// last sweep (a group's: through its current node), when there are two or more: its
// traffic still stalls; nil otherwise. Avoided targets count: an aggregate's own
// connections still hanging are the evidence (unanswered earlier but answered late since
// - a blip - are not). Not under s.mu (stallLeaf).
func (s *rxFb) stalling(m C.Proxy) []string {
	if ts := rxstall.PendingVia(rxstall.Pair{Member: m.Name(), Group: s.f.Name()}, s.stallLeaf(m)); len(ts) >= 2 {
		return ts
	}
	return nil
}

// stallLeaf is the node whose connections are stall evidence about member m, now: for a
// group, the node its next connection would use (firstPath; it may select, so not under
// s.mu); "" for a node (or a group without one), all of its connections.
func (s *rxFb) stallLeaf(m C.Proxy) string {
	if _, ok := m.Adapter().(ProxyGroup); ok {
		if l := s.firstPath(m).leaf; l != nil {
			return l.Name()
		}
	}
	return ""
}

// closeUnanswered closes member m's connections unanswered right now (m just degraded;
// no lock held). Without the sampler's closer (shadow, off) nothing is closed.
func (s *rxFb) closeUnanswered(m C.Proxy) {
	if n, ts := rxstall.CloseUnanswered(rxstall.Pair{Member: m.Name(), Group: s.f.Name()}); n > 0 {
		log.Infoln("[SmartLite] %s: closed %d unanswered connection(s) through %s (%s)", s.f.Name(), n, m.Name(), rxCapList(ts, 5))
	}
}

// closeUnansweredTo closes member m's connections to target unanswered right now (a
// relay proved m bad for target; no lock held).
func (s *rxFb) closeUnansweredTo(m C.Proxy, target string) {
	if n := rxstall.CloseUnansweredTo(rxstall.Pair{Member: m.Name(), Group: s.f.Name()}, target); n > 0 {
		log.Infoln("[SmartLite] %s: closed %d unanswered connection(s) through %s to %s", s.f.Name(), n, m.Name(), target)
	}
}

// closeDegraded closes member m's connections unanswered right now if m is degraded
// (rxStallSwept): one Info line a minute per group at most, the others Debug.
func (s *rxFb) closeDegraded(m C.Proxy) {
	s.mu.Lock()
	ms := s.peekLocked(m)
	degraded := !s.retired && ms != nil && ms.state == rxDegraded
	s.mu.Unlock()
	if !degraded {
		return
	}
	n, ts := rxstall.CloseUnanswered(rxstall.Pair{Member: m.Name(), Group: s.f.Name()})
	if n == 0 {
		return
	}
	now := s.now()
	s.mu.Lock()
	info := s.closedLogAt.IsZero() || now.Sub(s.closedLogAt) >= time.Minute
	if info {
		s.closedLogAt = now
	}
	s.mu.Unlock()
	logf := log.Debugln
	if info {
		logf = log.Infoln
	}
	logf("[SmartLite] %s: closed %d more unanswered connection(s) through %s while degraded (%s)",
		s.f.Name(), n, m.Name(), rxCapList(ts, 5))
}

// rxCapList joins ts, n of them at most.
func rxCapList(ts []string, n int) string {
	if len(ts) > n {
		return strings.Join(ts[:n], ", ") + ", …"
	}
	return strings.Join(ts, ", ")
}
