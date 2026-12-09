package constant

import (
	"context"

	"github.com/metacubex/mihomo/common/utils"
)

// URLTestRechecker is implemented by proxy groups that can confirm a failed URL test
// before it is recorded. Proxy.URLTest calls RecheckURLTest after a failed test through
// the group; ok == true replaces the failure with a success of the returned delay.
// (mihomo-rx patch)
type URLTestRechecker interface {
	RecheckURLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (delay uint16, ok bool)
}
