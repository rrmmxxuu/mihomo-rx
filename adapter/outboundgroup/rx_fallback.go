package outboundgroup

// mihomo-rx: log every change of the member a fallback group uses.

import (
	"sync/atomic"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type rxFallback struct {
	last atomic.Value // string: name of the member last returned
}

func (f *Fallback) findAliveProxy(touch bool) C.Proxy {
	p := f.findAliveProxyUpstream(touch)
	name := p.Name()
	if old, _ := f.rx.last.Swap(name).(string); old != name {
		if old == "" {
			log.Infoln("[rx] %s: using %s", f.Name(), name)
		} else {
			log.Infoln("[rx] %s: %s -> %s (%s)", f.Name(), old, name, rxFallbackReason(f, old, name))
		}
	}
	return p
}

// rxFallbackReason says why the member before the new one was skipped.
func rxFallbackReason(f *Fallback, old, name string) string {
	for _, p := range f.GetProxies(false) {
		switch p.Name() {
		case name:
			if f.selected == name {
				return "pinned"
			}
			return name + " is back or earlier in order"
		case old:
			if !p.AliveForTestUrl(f.testUrl) {
				return old + " failed its test"
			}
			if f.selected != "" && f.selected != old {
				return "pin changed"
			}
			return old + " is alive but not chosen"
		}
	}
	return old + " is gone"
}
