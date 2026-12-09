package outboundgroup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxE2ENode is a DIRECT outbound with its own name that can be made to fail.
type rxE2ENode struct {
	*outbound.Direct
	name  string
	fail  atomic.Bool
	dials atomic.Int32
}

func (n *rxE2ENode) Name() string { return n.name }
func (n *rxE2ENode) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	n.dials.Add(1)
	if n.fail.Load() {
		return nil, errors.New("node down")
	}
	return n.Direct.DialContext(ctx, m)
}

func rxE2E(name string) (*rxE2ENode, C.Proxy) {
	n := &rxE2ENode{Direct: outbound.NewDirect(), name: name}
	return n, adapter.NewProxy(n)
}

func rxCompatible(t *testing.T, name, url string, proxies ...C.Proxy) P.ProxyProvider {
	t.Helper()
	hc := provider.NewHealthCheck(proxies, url, 1000, 0, false, nil)
	pd, err := provider.NewCompatibleProvider(name, proxies, hc)
	require.NoError(t, err)
	return pd
}

// fallback -> url-test(recheck) -> nodes, with real Proxy.URLTest and real dials.
func TestRXFallbackAboveRecheckingURLTest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer srv.Close()
	url := srv.URL + "/generate_204"

	na, a := rxE2E("a")
	nb, b := rxE2E("b")
	_, backup := rxE2E("backup")
	ctx := context.Background()
	for _, p := range []C.Proxy{a, b, backup} { // the provider's samples
		_, err := p.URLTest(ctx, url, nil)
		require.NoError(t, err)
	}

	ut, err := NewURLTest(GroupCommonOption{Name: "ut", URL: url, TestTimeout: 1000},
		URLTestOption{Recheck: true}, rxNode("COMPATIBLE"), []P.ProxyProvider{rxCompatible(t, "ut", url, a, b)})
	require.NoError(t, err)
	utProxy := adapter.NewProxy(ut)
	fb, err := NewFallback(GroupCommonOption{Name: "fb", URL: url, TestTimeout: 1000},
		FallbackOption{}, rxNode("COMPATIBLE"), []P.ProxyProvider{rxCompatible(t, "fb", url, utProxy, backup)})
	require.NoError(t, err)

	first := ut.fast(false)
	nFirst, nOther, other := na, nb, b
	if first.Name() == "b" {
		nFirst, nOther, other = nb, na, a
	}

	// the node in use breaks; the fallback's health check of ut must still pass
	nFirst.fail.Store(true)
	d, err := utProxy.URLTest(ctx, url, nil)
	require.NoError(t, err)
	assert.NotZero(t, d)
	assert.Equal(t, "ut", fb.Unwrap(nil, false).Name())
	assert.Equal(t, other.Name(), ut.Now())

	// real traffic through the fallback reaches the verified node
	m := &C.Metadata{NetWork: C.TCP}
	require.NoError(t, m.SetRemoteAddress(srv.Listener.Addr().String()))
	before := nOther.dials.Load()
	c, err := fb.DialContext(ctx, m)
	require.NoError(t, err)
	_ = c.Close()
	assert.Equal(t, before+1, nOther.dials.Load())

	// both nodes down: the recheck fails and the fallback moves on
	nOther.fail.Store(true)
	tctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = utProxy.URLTest(tctx, url, nil)
	assert.Error(t, err)
	assert.Equal(t, "backup", fb.Unwrap(nil, false).Name())
}
