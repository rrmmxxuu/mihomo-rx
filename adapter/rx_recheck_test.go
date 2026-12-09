package adapter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxDialer always refuses to dial.
type rxDialer struct {
	C.ProxyAdapter
	name string
}

func (d *rxDialer) Name() string { return d.name }
func (d *rxDialer) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, errors.New("dial failed")
}

// rxGroupAdapter is a minimal group: it dials through member, records the attempt like
// URLTest does, and on recheck probes through other.
type rxGroupAdapter struct {
	rxDialer
	member, other C.Proxy
	rechecks      int
	attempted     C.Proxy
}

func (g *rxGroupAdapter) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	if t := C.URLTestTraceFrom(ctx); t != nil {
		t.Record(g, g.member)
	}
	return g.member.DialContext(ctx, m)
}

func (g *rxGroupAdapter) RecheckURLTest(ctx context.Context, trace *C.URLTestTrace, probe C.URLTestProbe) (uint16, bool) {
	g.rechecks++
	g.attempted = trace.Attempt(g)
	if g.other == nil {
		return 0, false
	}
	return probe(ctx, g.other)
}

func rxServer(t *testing.T, status int) (string, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return srv.URL + "/generate_204", u.Host
}

func TestRXProxyURLTestWithoutRechecker(t *testing.T) {
	testURL, _ := rxServer(t, 204)
	p := NewProxy(&rxDialer{name: "n"})
	_, err := p.URLTest(context.Background(), testURL, nil)
	assert.Error(t, err)
	assert.False(t, p.AliveForTestUrl(testURL))
}

func TestRXProxyURLTestRecheckOK(t *testing.T) {
	testURL, _ := rxServer(t, 204)
	bad := NewProxy(&rxDialer{name: "bad"})
	good := NewProxy(outbound.NewDirect())
	g := &rxGroupAdapter{rxDialer: rxDialer{name: "g"}, member: bad, other: good}
	p := NewProxy(g)

	d, err := p.URLTest(context.Background(), testURL, nil)
	assert.NoError(t, err)
	assert.NotZero(t, d)
	assert.Equal(t, 1, g.rechecks)
	assert.Same(t, bad, g.attempted)
	assert.True(t, p.AliveForTestUrl(testURL))
	assert.Len(t, p.ExtraDelayHistories()[testURL].History, 1, "the first failure is not recorded")
	assert.Empty(t, good.ExtraDelayHistories()[testURL].History, "the probe records nothing on the member")
}

func TestRXProxyURLTestRecheckFails(t *testing.T) {
	testURL, _ := rxServer(t, 204)
	bad := NewProxy(&rxDialer{name: "bad"})
	g := &rxGroupAdapter{rxDialer: rxDialer{name: "g"}, member: bad}
	p := NewProxy(g)
	_, err := p.URLTest(context.Background(), testURL, nil)
	assert.Error(t, err)
	assert.Equal(t, 1, g.rechecks)
	assert.False(t, p.AliveForTestUrl(testURL))
	assert.Equal(t, uint16(0xffff), p.LastDelayForTestUrl(testURL))
}

// The probe's own status check decides, not a shared liveness flag.
func TestRXProbeChecksItsOwnStatus(t *testing.T) {
	testURL, _ := rxServer(t, 204)
	good := NewProxy(outbound.NewDirect())
	want200, err := utilsRanges("200")
	require.NoError(t, err)
	_, ok := rxProbe(context.Background(), good, testURL, want200)
	assert.False(t, ok)
	d, ok := rxProbe(context.Background(), good, testURL, nil)
	assert.True(t, ok)
	assert.NotZero(t, d)
}

func TestRXNoRecheckWhenTheGroupNeverDialed(t *testing.T) {
	g := &rxGroupAdapter{rxDialer: rxDialer{name: "g"}}
	p := NewProxy(g)
	_, err := p.URLTest(context.Background(), "::not a url", nil)
	assert.Error(t, err)
	assert.Equal(t, 1, g.rechecks)
	assert.Nil(t, g.attempted)
}

func utilsRanges(s string) (utils.IntRanges[uint16], error) {
	return utils.NewUnsignedRanges[uint16](s)
}
