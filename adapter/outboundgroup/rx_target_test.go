package outboundgroup

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRXTargetKey(t *testing.T) {
	host := func(h string) *C.Metadata { return &C.Metadata{Host: h, DstIP: netip.MustParseAddr("203.0.113.9")} }
	ip := func(s string) *C.Metadata { return &C.Metadata{DstIP: netip.MustParseAddr(s)} }
	for _, tc := range []struct {
		m    *C.Metadata
		want string
	}{
		{host("example.com"), "example.com"},
		{host("www.example.com"), "example.com"},
		{host("a.b.cdn.example.com"), "example.com"},
		{host("WWW.Example.COM."), "example.com"},
		{host("news.bbc.co.uk"), "bbc.co.uk"},
		{host("bbc.co.uk"), "bbc.co.uk"},
		{host("user.github.io"), "user.github.io"}, // private suffix: users kept apart
		{host("localhost"), "localhost"},           // no registrable domain: the host
		{host("co.uk"), "co.uk"},                   // a public suffix itself
		{host("1.2.3.4"), "1.2.3.0/24"},            // an IP literal as host
		{host("2001:db8:1:2::1"), "2001:db8:1::/48"},
		{ip("10.1.2.3"), "10.1.2.0/24"},
		{ip("10.1.2.250"), "10.1.2.0/24"},
		{ip("10.1.3.3"), "10.1.3.0/24"},
		{ip("::ffff:10.1.2.3"), "10.1.2.0/24"}, // 4in6 is the IPv4 address
		{ip("2001:db8:1:2::1"), "2001:db8:1::/48"},
		{ip("2001:db8:1:ffff::9"), "2001:db8:1::/48"},
		{ip("2001:db8:2::1"), "2001:db8:2::/48"},
		{ip("fe80::1%eth0"), "fe80::/48"},
		{&C.Metadata{}, ""},
	} {
		assert.Equal(t, tc.want, rxTargetKey(tc.m), "%+v", *tc.m)
	}
}

// One proof blames the member for that target only: connections to it go to another
// member, the group's choice (now) and the member's use for other targets stay.
func TestRXPerTargetAvoid(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	a := rxFoNodeOf("a", rxDialTo(ok), 100)
	b := rxFoNodeOf("b", rxDialTo(ok), 200)
	c := rxFoNodeOf("c", rxDialTo(ok), 300)
	g := rxFoGroup(t, rxFoOpt, a, b, c)
	require.Equal(t, "a", g.fast(false).Name())

	g.rx.charge(g, a, rxMetaTarget)
	rxBlamedForTarget(t, g, a, rxMetaTarget)

	dial := func(addr string) C.Conn {
		t.Helper()
		m := &C.Metadata{NetWork: C.TCP}
		require.NoError(t, m.SetRemoteAddress(addr))
		conn, err := g.DialContext(context.Background(), m)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		got, err := rxExchange(t, conn, 2*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		return conn
	}
	assert.Equal(t, C.Chain{"b", "g"}, dial("example.com:443").Chains(), "the best other member")
	assert.Equal(t, C.Chain{"b", "g"}, dial("img.example.com:443").Chains(), "subdomains share the blame")
	assert.Equal(t, int32(0), a.dials.Load())
	assert.Equal(t, C.Chain{"a", "g"}, dial("other.org:443").Chains(), "another target still uses a")
	assert.Equal(t, int32(1), a.dials.Load())

	assert.Equal(t, "a", g.fast(false).Name())
	g.fastSingle.Reset()
	assert.Equal(t, "a", g.fast(false).Name(), "now stays a after a fresh selection")
	assert.False(t, rxIsSuspect(g, a))

	// b is suspect: c, the best member neither suspect nor blamed for the target
	g.rx.mu.Lock()
	g.rx.suspect[b] = time.Now()
	g.rx.mu.Unlock()
	assert.Equal(t, C.Chain{"c", "g"}, dial("example.com:443").Chains())
	assert.Equal(t, int32(1), a.dials.Load())
}

// The avoidance needs a member that is neither suspect nor blamed for the target; it
// is off with failover off, for health checks and for a pinned member.
func TestRXPerTargetAvoidLimits(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	setup := func(opt URLTestOption) (*URLTest, *rxFoNode, *rxFoNode) {
		a := rxFoNodeOf("a", rxDialTo(ok), 100)
		b := rxFoNodeOf("b", rxDialTo(ok), 200)
		g := rxFoGroup(t, opt, a, b)
		require.Equal(t, "a", g.fast(false).Name())
		g.rx.mu.Lock()
		g.rx.targetFails[rxMetaTarget] = map[C.Proxy]time.Time{a: time.Now()}
		g.rx.mu.Unlock()
		return g, a, b
	}
	dialA := func(t *testing.T, ctx context.Context, g *URLTest, a *rxFoNode) {
		t.Helper()
		conn, err := g.DialContext(ctx, rxMeta(t))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, C.Chain{"a", "g"}, conn.Chains())
		assert.Equal(t, int32(1), a.dials.Load())
	}
	t.Run("only other member blamed for the target too", func(t *testing.T) {
		g, a, b := setup(rxFoOpt)
		g.rx.mu.Lock()
		g.rx.targetFails[rxMetaTarget][b] = time.Now()
		g.rx.mu.Unlock()
		dialA(t, context.Background(), g, a)
	})
	t.Run("only other member suspect", func(t *testing.T) {
		g, a, b := setup(rxFoOpt)
		g.rx.mu.Lock()
		g.rx.suspect[b] = time.Now()
		g.rx.mu.Unlock()
		dialA(t, context.Background(), g, a)
	})
	t.Run("failover off", func(t *testing.T) {
		g, a, _ := setup(URLTestOption{ScoreWindow: 10, Recheck: true}) // rx state without failover
		dialA(t, context.Background(), g, a)
	})
	t.Run("health check", func(t *testing.T) {
		g, a, _ := setup(rxFoOpt)
		ctx, _ := C.WithURLTestTrace(context.Background())
		dialA(t, ctx, g, a)
	})
	t.Run("pinned", func(t *testing.T) {
		g, a, _ := setup(rxFoOpt)
		require.NoError(t, g.Set("a"))
		dialA(t, context.Background(), g, a)
	})
	t.Run("blame expired", func(t *testing.T) {
		g, a, _ := setup(rxFoOpt)
		g.rx.mu.Lock()
		g.rx.targetFails[rxMetaTarget][a] = time.Now().Add(-rxTargetTTL - time.Second)
		g.rx.mu.Unlock()
		dialA(t, context.Background(), g, a)
	})
}

// A member failing for a second target within the TTL is blamed for the group.
func TestRXPerTargetEscalation(t *testing.T) {
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxRefuse, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	require.Equal(t, "a", g.fast(false).Name())
	r := g.rx

	r.mu.Lock()
	r.targetFails["stale.net"] = map[C.Proxy]time.Time{a: time.Now().Add(-rxTargetTTL - time.Second)}
	r.mu.Unlock()
	r.charge(g, a, "t1.com")
	r.charge(g, a, "t1.com") // the same target again
	assert.False(t, rxIsSuspect(g, a), "an expired target and a repeat do not count")
	assert.Equal(t, 0, rxRealFails(g, a))
	assert.Equal(t, "a", g.fast(false).Name())

	r.charge(g, a, "t2.com")
	assert.True(t, rxIsSuspect(g, a))
	assert.Equal(t, 1, rxRealFails(g, a))
	assert.True(t, rxBlamed(g, a, "t2.com"))
	assert.Equal(t, "b", g.fast(false).Name(), "selection leaves the member at once")

	// the real failure stays in the score after a passing health check clears the mark
	a.add(100)
	g.fastSingle.Reset()
	r.mu.Lock()
	assert.Equal(t, int64(100+rxDefaultFailPenalty), r.score(a, rxTestURL))
	r.mu.Unlock()
	assert.Equal(t, "b", g.fast(false).Name())
	assert.False(t, rxIsSuspect(g, a), "the selection dropped the mark")
	r.mu.Lock()
	_, stale := r.targetFails["stale.net"]
	r.mu.Unlock()
	assert.False(t, stale, "the sweep drops expired blame")
}

// Bare-IP targets (one app's servers often span several /24s) escalate at three targets,
// domains at two; a domain and an IP prefix together are still two.
func TestRXPerTargetEscalationIP(t *testing.T) {
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxRefuse, 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	require.Equal(t, "a", g.fast(false).Name())
	r := g.rx

	r.charge(g, a, "52.199.11.0/24")
	r.charge(g, a, "13.251.102.0/24")
	assert.False(t, rxIsSuspect(g, a), "two IP prefixes do not escalate")
	assert.True(t, rxBlamed(g, a, "13.251.102.0/24"))
	assert.Equal(t, "a", g.fast(false).Name())

	r.charge(g, a, "2001:db8:1::/48")
	assert.True(t, rxIsSuspect(g, a), "the third does")
	assert.Equal(t, 1, rxRealFails(g, a))
	assert.Equal(t, "b", g.fast(false).Name())

	c := rxFoNodeOf("c", rxRefuse, 100)
	d := rxFoNodeOf("d", rxRefuse, 200)
	g2 := rxFoGroup(t, rxFoOpt, c, d)
	require.Equal(t, "c", g2.fast(false).Name())
	g2.rx.charge(g2, c, "example.com")
	g2.rx.charge(g2, c, "47.129.123.0/24")
	assert.False(t, rxIsSuspect(g2, c), "a domain and an IP prefix are two targets, below three")
	g2.rx.charge(g2, c, "example.org")
	assert.True(t, rxIsSuspect(g2, c), "two domains escalate")
}

// A proof against a member releases the connections waiting on it for the same target;
// escalation releases all of them.
func TestRXPerTargetWaiters(t *testing.T) {
	hole := rxServe(t, rxBlackhole)
	a := rxFoNodeOf("a", rxDialTo(hole), 2000) // T = cap 3000 ms
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 2500)
	g := rxFoGroup(t, URLTestOption{Failover: true}, a, b)
	require.Equal(t, "a", g.fast(false).Name())

	type result struct {
		got []byte
		err error
	}
	wait := func(addr string) chan result {
		m := &C.Metadata{NetWork: C.TCP}
		require.NoError(t, m.SetRemoteAddress(addr))
		c, err := g.DialContext(context.Background(), m)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		_, err = c.Write(rxHello)
		require.NoError(t, err)
		ch := make(chan result, 1)
		go func() {
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			got := make([]byte, len(rxHello))
			_, err := io.ReadFull(c, got)
			ch <- result{got, err}
		}()
		return ch
	}
	same, sub, other := wait("example.com:443"), wait("www.example.com:443"), wait("other.org:443")
	require.Equal(t, 3, rxWaiting(g))
	start := time.Now()

	g.rx.charge(g, a, rxMetaTarget)
	for _, ch := range []chan result{same, sub} {
		res := <-ch
		require.NoError(t, res.err)
		assert.Equal(t, rxHello, res.got)
	}
	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, 1, rxWaiting(g), "the other target still waits")
	select {
	case <-other:
		t.Fatal("a connection to another target was released")
	case <-time.After(100 * time.Millisecond):
	}

	g.rx.charge(g, a, "third.net") // escalation
	res := <-other
	require.NoError(t, res.err)
	assert.Equal(t, rxHello, res.got)
	assert.Less(t, time.Since(start), 1500*time.Millisecond, "released long before its own 3 s timer")
	assert.Equal(t, 0, rxWaiting(g))
	assert.Equal(t, int32(3), b.dials.Load())
}

// The store is bounded: a new target evicts the one whose newest blame is oldest.
func TestRXPerTargetBound(t *testing.T) {
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxRefuse, 200)
	c := rxFoNodeOf("c", rxRefuse, 300)
	g := rxFoGroup(t, rxFoOpt, a, b, c)
	r := g.rx
	now := time.Now()
	r.mu.Lock()
	for i := 0; i < rxMaxTargets; i++ {
		r.targetFails[fmt.Sprintf("t%d.com", i)] = map[C.Proxy]time.Time{b: now.Add(-time.Minute)}
	}
	r.targetFails["t0.com"] = map[C.Proxy]time.Time{b: now.Add(-9 * time.Minute), c: now.Add(-time.Second)}
	r.targetFails["t1.com"] = map[C.Proxy]time.Time{b: now.Add(-8 * time.Minute)}
	r.mu.Unlock()

	r.charge(g, a, "new.com")
	r.mu.Lock()
	n := len(r.targetFails)
	_, t0 := r.targetFails["t0.com"]
	_, t1 := r.targetFails["t1.com"]
	r.mu.Unlock()
	assert.Equal(t, rxMaxTargets, n)
	assert.True(t, rxBlamed(g, a, "new.com"))
	assert.True(t, t0, "kept: its newest blame is recent")
	assert.False(t, t1, "evicted: the stalest target")

	r.charge(g, c, "t0.com") // an existing target: nothing evicted
	r.mu.Lock()
	n = len(r.targetFails)
	r.mu.Unlock()
	assert.Equal(t, rxMaxTargets, n)
}

// Real dial path: a proof for one target, then that target avoids the member at once.
func TestRXPerTargetAfterProof(t *testing.T) {
	a := rxFoNodeOf("a", rxRefuse, 100)
	b := rxFoNodeOf("b", rxDialTo(rxServe(t, rxEchoAfter(0))), 200)
	g := rxFoGroup(t, rxFoOpt, a, b)
	for i := 0; i < 2; i++ {
		conn, err := g.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		got, err := rxExchange(t, conn, 2*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		_ = conn.Close()
		rxBlamedForTarget(t, g, a, rxMetaTarget)
	}
	assert.Equal(t, int32(1), a.dials.Load(), "the second connection skips a")
	assert.Equal(t, int32(2), b.dials.Load())
	assert.Equal(t, "a", g.fast(false).Name())
}

// A retry prefers a member not blamed for the connection's target.
func TestRXPerTargetRetryChoice(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	for _, tc := range []struct {
		name string
		dial func(ctx context.Context, k int32) (net.Conn, error)
	}{
		{"refused dial", rxRefuse},
		{"silent node", rxDialTo(rxServe(t, rxBlackhole))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := rxFoNodeOf("a", tc.dial, 100)
			b := rxFoNodeOf("b", rxDialTo(ok), 200)
			c := rxFoNodeOf("c", rxDialTo(ok), 300)
			g := rxFoGroup(t, rxFoOpt, a, b, c)
			require.Equal(t, "a", g.fast(false).Name())
			g.rx.mu.Lock()
			g.rx.targetFails[rxMetaTarget] = map[C.Proxy]time.Time{b: time.Now()}
			g.rx.mu.Unlock()

			conn, err := g.DialContext(context.Background(), rxMeta(t))
			require.NoError(t, err)
			defer conn.Close()
			got, err := rxExchange(t, conn, 3*time.Second)
			require.NoError(t, err)
			assert.Equal(t, rxHello, got)
			assert.Equal(t, C.Chain{"c", "g"}, conn.Chains())
			assert.Equal(t, int32(0), b.dials.Load())
		})
	}
}

// One destination failing through every member is that destination's problem: the
// cascade guard does not trip, the blame stays for that target and nothing else.
func TestRXPerTargetNoCascade(t *testing.T) {
	ok := rxServe(t, rxEchoAfter(0))
	var nodes []*rxFoNode
	var members []C.Proxy
	for i, name := range []string{"a", "b", "c", "d", "e"} {
		n := rxFoNodeOf(name, rxDialTo(ok), uint16(100+10*i))
		nodes = append(nodes, n)
		members = append(members, n)
	}
	g := rxFoGroup(t, rxFoOpt, members...)
	require.Equal(t, "a", g.fast(false).Name())
	dial := func(addr string) C.Chain {
		t.Helper()
		m := &C.Metadata{NetWork: C.TCP}
		require.NoError(t, m.SetRemoteAddress(addr))
		conn, err := g.DialContext(context.Background(), m)
		require.NoError(t, err)
		defer conn.Close()
		got, err := rxExchange(t, conn, 2*time.Second)
		require.NoError(t, err)
		assert.Equal(t, rxHello, got)
		return conn.Chains()
	}

	for _, p := range members[:4] { // within a second, well inside 60 s
		g.rx.charge(g, p, rxMetaTarget)
	}
	g.rx.mu.Lock()
	assert.True(t, g.rx.guardUntil.IsZero(), "no cascade guard")
	assert.Empty(t, g.rx.charged)
	g.rx.mu.Unlock()
	for _, p := range members[:4] {
		assert.True(t, rxBlamed(g, p, rxMetaTarget), p.Name())
		assert.False(t, rxIsSuspect(g, p), p.Name())
		assert.Equal(t, 0, rxRealFails(g, p), p.Name())
	}
	assert.Equal(t, 4, rxTargetEntries(g), "only that target")
	assert.Equal(t, "a", g.fast(false).Name())

	assert.Equal(t, C.Chain{"e", "g"}, dial("example.com:443"), "the one member left for it")
	assert.Equal(t, C.Chain{"a", "g"}, dial("other.org:443"), "other targets unaffected")

	// every member blamed for it: no candidate, the group's choice as upstream
	g.rx.charge(g, members[4], rxMetaTarget)
	assert.Equal(t, 5, rxTargetEntries(g))
	assert.Equal(t, C.Chain{"a", "g"}, dial("example.com:443"))
	assert.Equal(t, int32(2), nodes[0].dials.Load())

	// blame for the group still trips the guard, and takes the window's blame back
	g.rx.charge(g, members[0], "")
	g.rx.charge(g, members[1], "")
	assert.True(t, rxIsSuspect(g, members[1]))
	g.rx.charge(g, members[2], "")
	g.rx.mu.Lock()
	assert.False(t, g.rx.guardUntil.IsZero())
	g.rx.mu.Unlock()
	assert.Equal(t, 0, rxTargetEntries(g))
	for _, p := range members[:3] {
		assert.False(t, rxIsSuspect(g, p), p.Name())
		assert.Equal(t, 0, rxRealFails(g, p), p.Name())
	}
}
