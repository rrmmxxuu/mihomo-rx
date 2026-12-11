package tunnel

// mihomo-rx (rx8): groups replaced by a reload stop their background work and hand
// their state to the group of the same name in the new configuration.

import (
	C "github.com/metacubex/mihomo/constant"
)

// rxRetire retires the groups of old that are not in current (by identity): their
// schedulers and probes stop. Established connections are not touched. A retired group
// then hands its state to the group of the same name in current, if any.
func rxRetire(old, current map[string]C.Proxy) {
	for name, p := range old {
		q, ok := current[name]
		if ok && q == p {
			continue
		}
		if r, isRetirer := p.Adapter().(C.RXRetirer); isRetirer {
			r.RXRetire()
		}
		if h, isHandOver := p.Adapter().(C.RXHandOver); isHandOver && ok && q != nil {
			h.RXHandOver(q.Adapter())
		}
	}
}
