package adapter

import (
	"context"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

// rxRecheck gives an adapter that implements C.URLTestRechecker one chance to confirm a
// failed URL test before Proxy.URLTest records it. (mihomo-rx patch)
func (p *Proxy) rxRecheck(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16], t uint16, satisfied bool, err error) (uint16, bool, error) {
	if err == nil && satisfied {
		return t, satisfied, err
	}
	r, ok := p.ProxyAdapter.(C.URLTestRechecker)
	if !ok {
		return t, satisfied, err
	}
	if delay, ok := r.RecheckURLTest(ctx, url, expectedStatus); ok {
		if delay == 0 {
			delay = 1 // a zero delay means a failed test to callers
		}
		return delay, true, nil
	}
	return t, satisfied, err
}
