package tunnel

// mihomo-rx (rx8): groups replaced by a reload stop their background work.

import (
	C "github.com/metacubex/mihomo/constant"
)

// rxRetire retires the groups of old that are not in current (by identity): their
// schedulers and probes stop. Established connections are not touched.
func rxRetire(old, current map[string]C.Proxy) {
	for name, p := range old {
		if q, ok := current[name]; ok && q == p {
			continue
		}
		if r, ok := p.Adapter().(C.RXRetirer); ok {
			r.RXRetire()
		}
	}
}
