package outboundgroup

// mihomo-rx (rx8): what an rx url-test group offers to an outer fallback that relays
// connections across its members: its candidate members for one connection, its
// current choice, a way to make a verified member its next choice, and notices of
// group-wide trouble.

import (
	"context"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

const rxCueDedup = 10 * time.Second // one notice per kind per round of tests

// rxCueListener is an outer fallback interested in group-wide trouble of u.
type rxCueListener interface {
	rxInnerCue(u *URLTest, cue string)
}

// rxExpandable reports whether an outer relay plan may dial u's members itself.
func (u *URLTest) rxExpandable() bool {
	return u.rx != nil && u.rx.failover
}

// rxCandidates returns up to n (1 or 2) members of u for one connection to metadata
// (nil: no particular destination), in the order u itself would try them: its choice
// (touching the providers), replaced by another member when it is avoided for the
// target, then pickAlt's choice of another member. A pinned choice has no alternative.
// Members that cannot carry UDP are left out for udp.
func (u *URLTest) rxCandidates(metadata *C.Metadata, n int, udp bool) []C.Proxy {
	ctx := context.Background() // business traffic: neither a probe nor traced
	first := u.fast(true)
	target := ""
	if metadata != nil {
		if alt := u.rxAvoid(ctx, metadata, first); alt != nil {
			first = alt
		}
		if u.rx != nil {
			u.rx.mu.Lock()
			blamed := len(u.rx.targetFails) > 0
			u.rx.mu.Unlock()
			if blamed {
				target = rxTargetKey(metadata)
			}
		}
	}
	out := make([]C.Proxy, 0, 2)
	if !udp || first.SupportUDP() {
		out = append(out, first)
	}
	if n < 2 || !u.rxAvoidAllowed(ctx, first) {
		return out
	}
	if alt := u.rx.pickAlt(u, first, udp, target); alt != nil {
		out = append(out, alt)
	}
	return out
}

// rxFirstLeaf is the member u's next connection would use.
func (u *URLTest) rxFirstLeaf() C.Proxy {
	return u.fast(false)
}

// rxCommitLeaf makes leaf u's next choice after an outer fallback verified it over
// several rounds: the committed node of a successful recheck, with the same rules (a
// fresh sample of a better node displaces it; not under a pin).
func (u *URLTest) rxCommitLeaf(leaf C.Proxy) bool {
	r := u.rx
	if r == nil {
		return false
	}
	proxies := u.GetProxies(false)
	r.mu.Lock()
	ok := rxIsMember(leaf, proxies) && !rxPinActive(u, proxies)
	if ok {
		r.committed, r.committedAt = leaf, time.Now()
		delete(r.suspect, leaf)
	}
	r.mu.Unlock()
	if ok {
		u.fastSingle.Reset()
	}
	return ok
}

func (u *URLTest) rxListen(l rxCueListener) {
	if u.rx == nil {
		return
	}
	u.rx.cmu.Lock()
	u.rx.cues[l] = struct{}{}
	u.rx.cmu.Unlock()
}

func (u *URLTest) rxUnlisten(l rxCueListener) {
	if u.rx == nil {
		return
	}
	u.rx.cmu.Lock()
	delete(u.rx.cues, l)
	u.rx.cmu.Unlock()
}

// rxCue tells the outer fallbacks about group-wide trouble, once per kind per round.
func (u *URLTest) rxCue(cue string) {
	r := u.rx
	if r == nil {
		return
	}
	now := time.Now()
	r.cmu.Lock()
	if len(r.cues) == 0 || now.Sub(r.lastCue[cue]) < rxCueDedup {
		r.cmu.Unlock()
		return
	}
	r.lastCue[cue] = now
	listeners := make([]rxCueListener, 0, len(r.cues))
	for l := range r.cues {
		listeners = append(listeners, l)
	}
	r.cmu.Unlock()
	for _, l := range listeners {
		l.rxInnerCue(u, cue)
	}
}

// rxAfterHealthCheck runs after a completed health check round of the group's
// providers: every member failing it is group-wide trouble.
func (u *URLTest) rxAfterHealthCheck() {
	if u.rx == nil {
		return
	}
	for _, p := range u.GetProxies(false) {
		if p.AliveForTestUrl(u.testUrl) {
			return
		}
	}
	u.rxCue("every member failed a completed test round")
}
