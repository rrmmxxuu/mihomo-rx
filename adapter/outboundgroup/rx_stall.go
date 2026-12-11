package outboundgroup

// mihomo-rx (rx8k): layer 2 acting. The stall detector (component/rxstall, run once a
// second by tunnel/statistic) aggregates requests left unanswered per (member, group) pair
// of the connections' chains. An aggregate about member M of a live rx fallback F is
// evidence as the relay's proofs are: M is avoided for each of its targets (10 minutes)
// and cued for each (two domains or three targets: a verification). Nothing else is new:
// the verification, the confirm and the regression decide as before, except that the
// confirm does not take a passing probe for a transient while M's traffic still stalls
// on targets it is not avoided for (stallsLocked), nor a stalling member as its control.
//
// Guard: aggregates of two members of one group within the detector's window are a local
// or ISP problem (everything stalls): the group's widespread cooldown, nobody blamed.

import (
	"sort"
	"strings"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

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

// stallsLocked lists the targets member name stalled on at or after since (the detector's
// published window) that it is not avoided for, sorted, when there are two or more: its
// traffic still stalls; nil otherwise.
func (s *rxFb) stallsLocked(name string, since, now time.Time) []string {
	var out []string
	seen := map[string]bool{}
	for _, st := range rxstall.Stalls(rxstall.Pair{Member: name, Group: s.f.Name()}, since) {
		if !seen[st.Target] && !s.avoidedLocked(st.Target, name, now) {
			out = append(out, st.Target)
		}
		seen[st.Target] = true
	}
	if len(out) < 2 {
		return nil
	}
	sort.Strings(out)
	return out
}
