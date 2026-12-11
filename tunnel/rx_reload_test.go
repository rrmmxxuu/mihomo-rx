package tunnel

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
)

type rxRetireAdapter struct {
	C.ProxyAdapter // nil
	retired        int
}

func (a *rxRetireAdapter) RXRetire() { a.retired++ }

type rxRetireProxy struct {
	C.Proxy // nil
	a       C.ProxyAdapter
}

func (p *rxRetireProxy) Adapter() C.ProxyAdapter { return p.a }

func TestRXRetireOnReload(t *testing.T) {
	kept, replaced, removed := &rxRetireAdapter{}, &rxRetireAdapter{}, &rxRetireAdapter{}
	keptP := &rxRetireProxy{a: kept}
	old := map[string]C.Proxy{
		"kept":     keptP,
		"replaced": &rxRetireProxy{a: replaced},
		"removed":  &rxRetireProxy{a: removed},
		"plain":    &rxRetireProxy{a: struct{ C.ProxyAdapter }{}}, // no RXRetire: untouched
	}
	current := map[string]C.Proxy{
		"kept":     keptP,
		"replaced": &rxRetireProxy{a: &rxRetireAdapter{}},
	}
	rxRetire(old, current)
	assert.Equal(t, 0, kept.retired, "the same group stays")
	assert.Equal(t, 1, replaced.retired)
	assert.Equal(t, 1, removed.retired)
}

type rxHandOverAdapter struct {
	rxRetireAdapter
	sawNew bool // the new map was visible when the state came over
	got    C.ProxyAdapter
}

func (a *rxHandOverAdapter) RXHandOver(next C.ProxyAdapter) {
	a.got = next
	a.sawNew = Proxies()["fb"] != nil && Proxies()["fb"].Adapter() == next
}

// Review 3, item 5: the hand-over happens before the new map is published.
func TestRXHandOverBeforePublish(t *testing.T) {
	prev := Proxies()
	t.Cleanup(func() {
		configMux.Lock()
		proxies = prev
		configMux.Unlock()
	})
	oldA, newA := &rxHandOverAdapter{}, &rxRetireAdapter{}
	UpdateProxies(map[string]C.Proxy{"fb": &rxRetireProxy{a: oldA}}, nil)
	UpdateProxies(map[string]C.Proxy{"fb": &rxRetireProxy{a: newA}}, nil)
	assert.Equal(t, 1, oldA.retired)
	assert.Equal(t, C.ProxyAdapter(newA), oldA.got, "handed over to the group of the same name")
	assert.False(t, oldA.sawNew, "the new group was not visible before it had the state")
	assert.Equal(t, C.ProxyAdapter(newA), Proxies()["fb"].Adapter())
}

func TestRXPlanExhaustedStopsRetry(t *testing.T) {
	assert.True(t, shouldStopRetry(fmt.Errorf("%w: %w", C.ErrRXPlanExhausted, errors.New("dial tcp: refused"))))
	assert.False(t, shouldStopRetry(errors.New("dial tcp: refused")), "other errors keep upstream's retry")
}

// Review 2, item 1: a relayed connection's write error stops the retry too.
func TestRXNoRetryStopsRetry(t *testing.T) {
	assert.True(t, shouldStopRetry(fmt.Errorf("%w: %w", C.ErrRXNoRetry, os.ErrDeadlineExceeded)))
	calls := 0
	_, err := retry(context.Background(), func(context.Context) (int, error) {
		calls++
		return 0, fmt.Errorf("%w: %w", C.ErrRXNoRetry, os.ErrDeadlineExceeded)
	}, nil)
	assert.Error(t, err)
	assert.Equal(t, 1, calls, "one dial, the bytes are not sent twice")
}
