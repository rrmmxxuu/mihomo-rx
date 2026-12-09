package constant

import (
	"context"
	"sync"
	"time"
)

// mihomo-rx: lets a proxy group confirm a failed URL test through another member
// before Proxy.URLTest records the failure.

// URLTestProbe runs one URL test through p without recording anything; ok reports
// whether the response satisfied the expected status.
type URLTestProbe func(ctx context.Context, p Proxy) (delay uint16, ok bool)

// URLTestRechecker is implemented by groups that support recheck. trace tells which
// member the failed test went through; ok == true replaces the failure with a success
// of the returned delay.
type URLTestRechecker interface {
	RecheckURLTest(ctx context.Context, trace *URLTestTrace, probe URLTestProbe) (delay uint16, ok bool)
}

// URLTestTrace records, for one Proxy.URLTest call, the first group that picked a member
// and the member it picked.
type URLTestTrace struct {
	Start time.Time

	mu     sync.Mutex
	group  ProxyAdapter
	member Proxy
}

type urlTestTraceKey struct{}

func WithURLTestTrace(ctx context.Context) (context.Context, *URLTestTrace) {
	t := &URLTestTrace{Start: time.Now()}
	return context.WithValue(ctx, urlTestTraceKey{}, t), t
}

func URLTestTraceFrom(ctx context.Context) *URLTestTrace {
	t, _ := ctx.Value(urlTestTraceKey{}).(*URLTestTrace)
	return t
}

// Record keeps the first group that dials; nested groups below it do not overwrite it.
func (t *URLTestTrace) Record(group ProxyAdapter, member Proxy) {
	t.mu.Lock()
	if t.group == nil {
		t.group, t.member = group, member
	}
	t.mu.Unlock()
}

// Attempt returns the member group dialed through, or nil if group did not dial first.
func (t *URLTestTrace) Attempt(group ProxyAdapter) Proxy {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.group == group {
		return t.member
	}
	return nil
}
