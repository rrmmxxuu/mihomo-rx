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
// Closing (design §2.5): a degrade of M, whatever its cause, closes the connections
// through (M, F) unanswered at the detector's last sweep and still without an answer, so
// that their applications retry now, on the next member; a degrade moves only new
// connections. Nothing else closes: not an avoidance, a verification, a transient.

import (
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

func init() { rxstall.SetSink(rxStallSink) }

// rxStallSink takes an aggregate whose group is an rx fallback of the live configuration
// and whose member is one of the group's (by name).
func rxStallSink(e rxstall.Event) {
	a := e.Agg
	if e.Kind != rxstall.Aggregate || a == nil {
		return
	}
	p := tunnel.Proxies()[a.Group]
	if p == nil {
		return
	}
	f, ok := p.Adapter().(*Fallback)
	if !ok || f.rx.st == nil {
		return
	}
	for _, m := range f.GetProxies(false) {
		if m.Name() == a.Member {
			f.rx.st.stalled(m, a)
			return
		}
	}
}

// stalled acts on an aggregate of member m: per target, the relay's member proof (no TLS
// sample) and member cue; or, another member's aggregate within the window, the guard.
func (s *rxFb) stalled(m C.Proxy, a *rxstall.AggInfo) {
	now := s.now()
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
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

// stalling lists the targets of member name's connections unanswered at the detector's
// last sweep, when there are two or more: its traffic still stalls; nil otherwise.
// Avoided targets count: an aggregate's own connections still hanging are the evidence
// (unanswered earlier but answered late since - a blip - are not).
func (s *rxFb) stalling(name string) []string {
	if ts := rxstall.Pending(rxstall.Pair{Member: name, Group: s.f.Name()}); len(ts) >= 2 {
		return ts
	}
	return nil
}

// closeUnanswered closes member m's connections unanswered right now (m just degraded;
// no lock held). Without the sampler's closer (shadow, off) nothing is closed.
func (s *rxFb) closeUnanswered(m C.Proxy) {
	if n, ts := rxstall.CloseUnanswered(rxstall.Pair{Member: m.Name(), Group: s.f.Name()}); n > 0 {
		log.Infoln("[SmartLite] %s: closed %d unanswered connection(s) through %s (%s)", s.f.Name(), n, m.Name(), rxCapList(ts, 5))
	}
}

// rxCapList joins ts, n of them at most.
func rxCapList(ts []string, n int) string {
	if len(ts) > n {
		return strings.Join(ts[:n], ", ") + ", …"
	}
	return strings.Join(ts, ", ")
}
