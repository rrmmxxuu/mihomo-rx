package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §9.3 with the real schedule: both expensive members are black holes; the third
// member (a3, T0 + 2 s) carries the connection within 5 s, and the winner keeps
// transferring past the plan's 5 s deadline.
func TestRXRelayDoubleBlackholeRealTiming(t *testing.T) {
	if testing.Short() {
		t.Skip("real 5 s schedule")
	}
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	l1, l2 := rxLeaf("甲骨文-1", rxTo(hole), 300), rxLeaf("甲骨文-2", rxTo(hole), 320)
	_, m1 := rxInner(t, "甲骨文", l1, l2)
	m2 := rxLeaf("低倍率", rxTo(hole), 300)
	m3 := rxLeaf("优化线路", rxTo(ok), 200)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2, m3)
	s.timing = rxTiming{t0Min: rxT0Min, t0Max: rxT0Max, step: rxSlotStep, deadline: C.DefaultTCPTimeout}

	start := time.Now()
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 6*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	took := time.Since(start)
	// T0 = clamp(2 x 300 ms, 1 s, 1.5 s) = 1 s: a3 at 1 + 2 = 3 s
	assert.Less(t, took, C.DefaultTCPTimeout, "a3 wins within 5 s")
	assert.Greater(t, took, 2800*time.Millisecond, "a3 starts at its slot")
	assert.Equal(t, C.Chain{"优化线路", "fb"}, c.Chains())

	time.Sleep(C.DefaultTCPTimeout - took + 500*time.Millisecond) // past the plan's deadline
	_, err = c.Write([]byte("still here"))
	require.NoError(t, err)
	buf := make([]byte, 10)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, err = io.ReadFull(c, buf)
	require.NoError(t, err)
	assert.Equal(t, "still here", string(buf))
}

// §9.7: a URL test of the fallback itself, or through a Select above it, is measured on
// the member the group uses: never relayed, avoided or blamed.
func TestRXRelayProbeIsolation(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	m1, m2 := rxLeaf("m1", rxTo(hole), 100), rxLeaf("m2", rxTo(ok), 100)
	f, s := rxFbGroup(t, FallbackOption{Failover: true, Degrade: true}, m1, m2)
	fp := adapter.NewProxy(f)

	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	_, err := fp.URLTest(ctx, rxTestURL, nil)
	assert.Error(t, err, "the black hole is measured as it is")
	assert.Equal(t, int32(0), m2.dials.Load(), "not relayed")

	sel, err := NewSelector(GroupCommonOption{Name: "sel", URL: rxTestURL}, SelectorOption{}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{fp}, version: 1}})
	require.NoError(t, err)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel2()
	_, err = adapter.NewProxy(sel).URLTest(ctx2, rxTestURL, nil)
	assert.Error(t, err)
	assert.Equal(t, int32(0), m2.dials.Load(), "not relayed through a Select either")
	assert.Equal(t, 0, rxAvoidEntries(s), "no blame from probes")
	st, verifying := rxState(s, m1)
	assert.NotEqual(t, rxDegraded, st)
	assert.False(t, verifying)
	assert.GreaterOrEqual(t, m1.dials.Load(), int32(2))

	// the control: a client connection through the same group is relayed
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, C.Chain{"m2", "fb"}, c.Chains())
}

// Members other than rx url-tests and plain nodes are opaque: dialed once with the
// coordinated marker, so an rx url-test below them does not race a second time.
func TestRXRelayOpaqueMember(t *testing.T) {
	ok := rxServe(t, rxTLSServer(0))
	l1, l2 := rxLeaf("l1", rxTo(ok), 100), rxLeaf("l2", rxTo(ok), 200)
	_, inner := rxInner(t, "ut", l1, l2)
	sel, err := NewSelector(GroupCommonOption{Name: "sel", URL: rxTestURL}, SelectorOption{}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{inner}, version: 1}})
	require.NoError(t, err)
	m1 := &rxGroupMember{rxFakeProxy: rxNode("sel", 100), g: sel}
	m2 := rxLeaf("m2", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2)

	cands, _, okPlan := s.plan(rxMeta(t), rxMetaTarget, false)
	require.True(t, okPlan)
	require.Len(t, cands, 2, "the Select is one route, not expanded")
	assert.Equal(t, "sel", cands[0].String())

	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	ctx := l1.lastCtx.Load()
	require.NotNil(t, ctx)
	assert.True(t, C.RXCoordinatedFrom(*ctx), "the marker reaches the node")
	rc := c.(*rxRelayConn)
	rc.mu.Lock()
	_, wrapped := rc.winner.conn.(*rxFailoverConn)
	rc.mu.Unlock()
	assert.False(t, wrapped, "no second relay inside the url-test")
	assert.Equal(t, C.Chain{"l1", "ut", "sel", "fb"}, c.Chains())
}

// The connection tracker shows the route that carries the connection, once fixed; its
// JSON encoding is upstream's.
func TestRXRelayTrackerFollowsWinner(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	a, b := rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(ok), 100)
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	meta := rxMeta(t)
	c, err := s.f.DialContext(context.Background(), meta)
	require.NoError(t, err)
	tr := statistic.NewTCPTracker(c, statistic.DefaultManager, meta, nil, 0, 0, false)
	defer tr.Close()
	chains := func() []string {
		raw, err := json.Marshal(tr.Info())
		require.NoError(t, err)
		var v struct {
			Chains   []string `json:"chains"`
			Metadata struct {
				RemoteDst string `json:"remoteDestination"`
			} `json:"metadata"`
		}
		require.NoError(t, json.Unmarshal(raw, &v))
		return v.Chains
	}
	assert.Equal(t, []string{"a", "fb"}, chains(), "the first route that connected")
	_, err = rxExchangeTLS(t, tr, rxClientHello(false, 0), 0, time.Second)
	require.NoError(t, err)
	// the refresh runs right after the commit, outside the relay's lock: the client may
	// read the first reply a moment before it
	assert.Eventually(t, func() bool {
		c := chains()
		return len(c) == 2 && c[0] == "b" && c[1] == "fb"
	}, time.Second, time.Millisecond, "the winner")
	var keys map[string]json.RawMessage
	raw, err := json.Marshal(tr.Info())
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &keys))
	for _, k := range []string{"id", "metadata", "upload", "download", "start", "chains", "providerChains", "rule", "rulePayload"} {
		assert.Contains(t, keys, k)
	}
	assert.Len(t, keys, 9, "no extra fields")
}

// §12 UDP: attempts in order, each on the caller's metadata as it came; the winner's
// changes (a resolved address) stay for the NAT mapping; exhaustion stops the tunnel's
// retry and blames nobody.
func TestRXRelayUDPSequential(t *testing.T) {
	newNode := func(name string, fail bool, resolve string) *rxNode2 {
		n := rxLeaf(name, rxRefused, 100)
		n.listen = func(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
			assert.Equal(t, "example.com", m.Host, "%s sees the caller's metadata", name)
			assert.False(t, m.DstIP.IsValid(), "%s: no address left over from an earlier attempt", name)
			m.DstIP = netip.MustParseAddr(resolve)
			if fail {
				return nil, errors.New("udp: node down")
			}
			pc, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			assert.True(t, C.RXCoordinatedFrom(ctx))
			return outbound.NewPacketConn(pc, &rxE2ENode{Direct: outbound.NewDirect(), name: name}), nil
		}
		return n
	}
	udpMeta := func() *C.Metadata {
		m := &C.Metadata{NetWork: C.UDP}
		require.NoError(t, m.SetRemoteAddress("example.com:443"))
		return m
	}

	t.Run("second member", func(t *testing.T) {
		m1, m2 := newNode("m1", true, "10.0.0.1"), newNode("m2", false, "10.0.0.2")
		m0 := rxLeaf("m0", rxRefused, 100)
		m0.noUDP = true
		_, s := rxFbGroup(t, rxRelayOpt, m0, m1, m2)
		meta := udpMeta()
		pc, err := s.f.ListenPacketContext(context.Background(), meta)
		require.NoError(t, err)
		defer pc.Close()
		assert.Equal(t, int32(0), m0.dials.Load(), "no UDP: skipped")
		assert.Equal(t, C.Chain{"m2", "fb"}, pc.Chains())
		assert.Equal(t, "10.0.0.2", meta.DstIP.String(), "the winner's address stays")
		assert.Equal(t, 0, rxAvoidEntries(s))
	})
	t.Run("all fail", func(t *testing.T) {
		m1, m2 := newNode("m1", true, "10.0.0.1"), newNode("m2", true, "10.0.0.2")
		_, s := rxFbGroup(t, rxRelayOpt, m1, m2)
		meta := udpMeta()
		_, err := s.f.ListenPacketContext(context.Background(), meta)
		require.Error(t, err)
		assert.ErrorIs(t, err, C.ErrRXPlanExhausted)
		assert.False(t, meta.DstIP.IsValid(), "the metadata is as it came")
		assert.Equal(t, 0, rxAvoidEntries(s))
		assert.Equal(t, int32(1), m1.dials.Load())
		assert.Equal(t, int32(1), m2.dials.Load())
	})
}
