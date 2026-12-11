package outboundgroup

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §17: a PMTU blackhole on a member's path passes the small 204 probe and drops the
// full-size segments of real traffic. With live per-target avoidances of domains, the
// confirm and every regression round also complete one TLS handshake with one of those
// targets through the member's node; a handshake that does not complete counts as the
// member still failing.

// rxPMTUPass is what gets through of every server write while the path is broken: the
// start of the flight, never the certificate.
const rxPMTUPass = 512

// rxPMTUTarget is a real TLS server (crypto/tls, a self-signed certificate) standing in
// for the proxied targets. While broken only the first rxPMTUPass bytes of each server
// write get through (the rest vanishes, as full-size segments do in a PMTU blackhole):
// the client sees the start of the flight, then nothing. It records the SNI of every
// ClientHello and the destination of every dial through the node.
type rxPMTUTarget struct {
	addr   string
	broken atomic.Bool
	mu     sync.Mutex
	snis   []string
	dialed []string
	ctl    *rxPMTUTarget // rxPMTUEnv: the server the control m2's node reaches (healthy unless broken)
}

var (
	rxPMTUCertOnce sync.Once
	rxPMTUCertVal  tls.Certificate
	rxPMTUCertErr  error
)

func rxPMTUCert() (tls.Certificate, error) {
	rxPMTUCertOnce.Do(func() { rxPMTUCertVal, rxPMTUCertErr = rxPMTUNewCert() })
	return rxPMTUCertVal, rxPMTUCertErr
}

func rxPMTUNewCert() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rx pmtu target"},
		DNSNames:     []string{"*.example"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

func newRXPMTUTarget(t *testing.T) *rxPMTUTarget {
	t.Helper()
	cert, err := rxPMTUCert()
	require.NoError(t, err)
	g := &rxPMTUTarget{}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}}
	cfg.GetConfigForClient = func(h *tls.ClientHelloInfo) (*tls.Config, error) {
		g.mu.Lock()
		g.snis = append(g.snis, h.ServerName)
		g.mu.Unlock()
		return nil, nil
	}
	g.addr = rxServe(t, func(c net.Conn) {
		tc := tls.Server(&rxPMTUConn{Conn: c, broken: &g.broken}, cfg)
		if tc.Handshake() == nil {
			_, _ = io.Copy(io.Discard, tc)
		}
	})
	return g
}

// dial is the node's dial: every destination ends at the target server.
func (g *rxPMTUTarget) dial(ctx context.Context, m *C.Metadata) (net.Conn, error) {
	g.mu.Lock()
	g.dialed = append(g.dialed, fmt.Sprintf("%s probe=%v", m.RemoteAddress(), C.RXProbeFrom(ctx)))
	g.mu.Unlock()
	var d net.Dialer
	return d.DialContext(ctx, "tcp", g.addr)
}

func (g *rxPMTUTarget) handshakes() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.snis...)
}

func (g *rxPMTUTarget) dials() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.dialed...)
}

type rxPMTUConn struct {
	net.Conn
	broken *atomic.Bool
}

func (c *rxPMTUConn) Write(b []byte) (int, error) {
	if c.broken.Load() && len(b) > rxPMTUPass {
		if _, err := c.Conn.Write(b[:rxPMTUPass]); err != nil {
			return 0, err
		}
		return len(b), nil // the full-size segments vanish
	}
	return c.Conn.Write(b)
}

// rxPMTUEnv is the lab case: member m1, whose node reaches the targets through tgt, and
// m2 (the control), the production degrade, the handshake timeout 300 ms. evidence runs
// 70 s before the cue: per-target avoidances older than the minute of member cues (and
// than the episode), still live, as when 甲骨文 was avoided for 18 targets and its
// recheck cue came a minute later.
func rxPMTUEnv(t *testing.T, evidence func(e *rxDegEnv, m1, m2 C.Proxy)) (*rxDegEnv, C.Proxy, *rxPMTUTarget) {
	t.Helper()
	tgt := newRXPMTUTarget(t)
	tgt.ctl = newRXPMTUTarget(t) // a regression handshake is also tried through the control (§20)
	m1, m2 := rxLeaf("m1", tgt.dial, 100), rxLeaf("m2", tgt.ctl.dial, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	e.s.probeTimeout = 300 * time.Millisecond
	if evidence != nil {
		evidence(e, m1, m2)
	}
	e.clk.Add(70 * time.Second)
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	require.NotNil(t, e.member(m1).confirm, "found bad, the confirm pending")
	e.pr.reset()
	return e, m1, tgt
}

// rxTwoDomains: m1 proven bad for a.example, then (a second later, the newest) b.example.
func rxTwoDomains(e *rxDegEnv, m1, m2 C.Proxy) {
	e.s.memberProof(m1, "a.example", "www.a.example:443", m2)
	e.clk.Add(time.Second)
	e.s.memberProof(m1, "b.example", "cdn.b.example:443", m2)
}

// The bug: at the confirm the 204 passes again while the path still drops the
// certificate flight. The handshake with the newest proven target fails, the control
// passes: degraded, the avoidances kept, no transient.
func TestRXPMTUConfirmDegrades(t *testing.T) {
	e, m1, tgt := rxPMTUEnv(t, rxTwoDomains)
	logs := rxCaptureFresh(t)
	tgt.broken.Store(true)
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	st := e.member(m1)
	require.Equal(t, rxDegraded, st.state)
	assert.False(t, st.verifying)
	assert.Equal(t, []string{"m1", "m2"}, e.pr.callList(), "the probe passing, then the control")
	assert.Equal(t, []string{"cdn.b.example"}, tgt.handshakes(), "one handshake, SNI of the newest proven target")
	assert.Equal(t, []string{"cdn.b.example:443 probe=true"}, tgt.dials(), "through m1's node, to that host and port, as a probe")
	assert.True(t, rxAvoided(e.s, m1, "a.example"), "avoidances kept")
	assert.True(t, rxAvoided(e.s, m1, "b.example"))
	assert.Equal(t, "m2", e.firstMember())
	logs.wait(t, "fb: m1 degraded (test cue, verified: 1/1 failed [failed], control m2 80 ms; still failing 10s after the first evidence [120 ms, handshake cdn.b.example:443 failed")
	logs.wait(t, "], control m2 80 ms), back in 20s at the earliest")
	assert.False(t, logs.has("m1 transient"))
	assert.False(t, logs.has("passing again"))
}

// The handshake failing but no control passing: not degraded, and no transient either
// (the avoidances stay), as a confirm still failing without a control.
func TestRXPMTUConfirmNoControl(t *testing.T) {
	e, m1, tgt := rxPMTUEnv(t, rxTwoDomains)
	logs := rxCaptureFresh(t)
	tgt.broken.Store(true)
	e.pr.set("m1", 120, "m2", 0)
	e.confirm()
	st := e.member(m1)
	assert.NotEqual(t, rxDegraded, st.state)
	assert.False(t, st.refutedAt.IsZero(), "as a confirm without a control")
	assert.True(t, rxAvoided(e.s, m1, "a.example"))
	assert.True(t, rxAvoided(e.s, m1, "b.example"))
	logs.wait(t, "fb: m1 test cue, confirm undecidable or no control passed (120 ms, handshake cdn.b.example:443 failed")
	assert.False(t, logs.has("m1 transient"))
}

// Counter-example: the handshake completes, a transient as in rx8g (the avoidances from
// before the episode stay, as they did).
func TestRXPMTUConfirmTransientHandshakeOK(t *testing.T) {
	e, m1, tgt := rxPMTUEnv(t, rxTwoDomains)
	logs := rxCaptureFresh(t)
	e.pr.set("m1", 120, "m2", 80)
	e.confirm()
	st := e.member(m1)
	assert.Equal(t, rxGood, st.state)
	assert.True(t, st.badSince.IsZero())
	assert.Equal(t, []string{"m1"}, e.pr.callList(), "no control when it passes")
	assert.Equal(t, []string{"cdn.b.example"}, tgt.handshakes())
	assert.Equal(t, "m1", e.firstMember())
	assert.True(t, rxAvoided(e.s, m1, "a.example"), "older than the episode: kept, as in rx8g")
	logs.wait(t, "fb: m1 transient, not degraded (test cue; passing again 10s after the first evidence [120 ms, handshake cdn.b.example:443 ok]; 0 per-target avoidance(s) taken back)")
}

// Counter-examples: evidence without a domain sample changes nothing - the target
// broken, no handshake is tried and the confirm is the rx8g transient, word for word.
func TestRXPMTUConfirmNoSample(t *testing.T) {
	for _, tc := range []struct {
		name     string
		evidence func(e *rxDegEnv, m1, m2 C.Proxy)
	}{
		{"bare-IP targets only", func(e *rxDegEnv, m1, m2 C.Proxy) {
			// an address passed with a prefix key is not kept either
			e.s.memberProof(m1, "203.0.113.0/24", "203.0.113.7:443", m2)
			e.s.memberProof(m1, "198.51.100.0/24", "", m2)
			e.s.memberProof(m1, "192.0.2.0/24", "", m2)
		}},
		{"one domain: a site, not the member", func(e *rxDegEnv, m1, m2 C.Proxy) {
			e.s.memberProof(m1, "a.example", "www.a.example:443", m2)
		}},
		{"domains without a sample (direct commit, carried)", func(e *rxDegEnv, m1, m2 C.Proxy) {
			e.s.memberProof(m1, "a.example", "", m2)
			e.s.memberProof(m1, "b.example", "", m2)
		}},
		{"no evidence", nil},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			e, m1, tgt := rxPMTUEnv(t, tc.evidence)
			logs := rxCaptureFresh(t)
			tgt.broken.Store(true)
			e.pr.set("m1", 120, "m2", 80)
			e.confirm()
			assert.Equal(t, rxGood, e.member(m1).state)
			assert.Empty(t, tgt.dials(), "no handshake")
			assert.Equal(t, []string{"m1"}, e.pr.callList())
			if tc.name == "bare-IP targets only" {
				e.s.mu.Lock()
				assert.Empty(t, e.s.avoidAddr, "no sample kept for a prefix key")
				e.s.mu.Unlock()
			}
			logs.wait(t, "fb: m1 transient, not degraded (test cue; passing again 10s after the first evidence [120 ms]; 0 per-target avoidance(s) taken back)")
		})
	}
}

// rxPMTUDegraded is rxPMTUEnv degraded at the confirm (the probe still failing then).
func rxPMTUDegraded(t *testing.T, evidence func(e *rxDegEnv, m1, m2 C.Proxy)) (*rxDegEnv, C.Proxy, *rxPMTUTarget) {
	t.Helper()
	e, m1, tgt := rxPMTUEnv(t, evidence)
	e.confirm()
	require.Equal(t, rxDegraded, e.member(m1).state)
	e.pr.reset()
	return e, m1, tgt
}

// Degraded, the probe passing again, the path still broken: no regression round passes
// while the handshake fails (one per round). Healed, it returns after the normal rounds.
func TestRXPMTURegressHeld(t *testing.T) {
	e, m1, tgt := rxPMTUDegraded(t, rxTwoDomains)
	logs := rxCaptureFresh(t)
	tgt.broken.Store(true)
	e.pr.set("m1", 120)
	for i := 0; i < 36; i++ { // 3 minutes of rounds
		e.round(5 * time.Second)
		require.Equal(t, rxDegraded, e.member(m1).state, "round %d", i)
	}
	probes := 0
	for _, c := range e.pr.callList() {
		if c == "m1" {
			probes++
		}
	}
	require.Greater(t, probes, 5)
	shakes := tgt.handshakes()
	assert.Len(t, shakes, probes, "one handshake per round")
	for _, sni := range shakes {
		assert.Equal(t, "cdn.b.example", sni)
	}
	logs.wait(t, "fb: m1 round on m1 failed: the probe passed (120 ms), the handshake with cdn.b.example:443 did not")
	assert.False(t, logs.has("m1 recovered"))

	tgt.broken.Store(false)
	healed := e.clk.Now()
	took := e.recoverNow(m1, 5*time.Second, "m1")
	back := e.member(m1).recoveredAt.Sub(healed)
	assert.LessOrEqual(t, back, 5*rxDefaultRecoverInterval+5*time.Second, "the normal rounds after it healed")
	assert.Greater(t, took, 3*time.Minute)
	logs.wait(t, "fb: m1 recovered (5 rounds, 300/300/300/300/300 ms on m1)")
}

// Counter-example: the handshake passing from the start, the regression is rx8g's - the
// same return, at the same time, as without any evidence (and as with bare-IP evidence,
// which tries no handshake).
func TestRXPMTURegressHandshakeOK(t *testing.T) {
	run := func(evidence func(e *rxDegEnv, m1, m2 C.Proxy)) (time.Duration, int, int) {
		e, m1, tgt := rxPMTUDegraded(t, evidence)
		took := e.recoverNow(m1, 5*time.Second, "m1")
		probes := 0
		for _, c := range e.pr.callList() {
			if c == "m1" {
				probes++
			}
		}
		return took, probes, len(tgt.dials())
	}
	baseTook, baseProbes, baseDials := run(nil)
	require.Zero(t, baseDials)
	took, probes, dials := run(rxTwoDomains)
	assert.Equal(t, baseTook, took, "returns when rx8g does")
	assert.Equal(t, baseProbes, probes)
	assert.Equal(t, probes, dials, "a handshake each passing round")
	ipTook, ipProbes, ipDials := run(func(e *rxDegEnv, m1, m2 C.Proxy) {
		e.s.memberProof(m1, "203.0.113.0/24", "", m2)
		e.s.memberProof(m1, "198.51.100.0/24", "", m2)
		e.s.memberProof(m1, "192.0.2.0/24", "", m2)
	})
	assert.Equal(t, baseTook, ipTook)
	assert.Equal(t, baseProbes, ipProbes)
	assert.Zero(t, ipDials)
}

// The samples come from the relay: the host and port of a connection whose winner's
// ServerHello won the race (the target speaks TLS), domains only; a direct commit (the
// client's first bytes not a ClientHello) keeps none.
func TestRXPMTUSampleFromRelay(t *testing.T) {
	sample := func(s *rxFb, target, name string) string {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.avoidAddr[target][name]
	}
	dial := func(t *testing.T, s *rxFb, addr string) C.Conn {
		m := &C.Metadata{NetWork: C.TCP}
		require.NoError(t, m.SetRemoteAddress(addr))
		conn, err := s.f.DialContext(context.Background(), m)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	race := func(t *testing.T, addr string) (*rxFb, *rxNode2) {
		want := rxFlightOf(rxTaggedServerHello(0xbb))
		s, first, _ := rxTwoRoutes(t, false, rxProdTiming,
			rxScript(rxPiece{0, rxTaggedServerHello(0xaa)}), rxScript(rxPiece{0, want}))
		conn := dial(t, s, addr)
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, err := conn.Write(rxClientHello(false, 0))
		require.NoError(t, err)
		_, err = io.ReadFull(conn, make([]byte, len(want)))
		require.NoError(t, err)
		return s, first
	}
	t.Run("domain, ServerHello race", func(t *testing.T) {
		s, first := race(t, "www.example.com:8443")
		require.Eventually(t, func() bool { return rxAvoided(s, first, "example.com") }, 2*time.Second, 5*time.Millisecond)
		assert.Equal(t, "www.example.com:8443", sample(s, "example.com", "first"))
	})
	t.Run("IP destination", func(t *testing.T) {
		s, first := race(t, "203.0.113.9:443")
		require.Eventually(t, func() bool { return rxAvoided(s, first, "203.0.113.0/24") }, 2*time.Second, 5*time.Millisecond)
		s.mu.Lock()
		assert.Empty(t, s.avoidAddr)
		s.mu.Unlock()
	})
	t.Run("direct commit", func(t *testing.T) {
		second := rxLeaf("second", rxTo(rxServe(t, func(c net.Conn) {
			if _, err := c.Read(make([]byte, 64)); err != nil {
				return
			}
			_, _ = c.Write([]byte("HTTP/1.1 204 No Content\r\n\r\n"))
			_, _ = io.Copy(io.Discard, c)
		})), 100)
		first := rxLeaf("first", rxRefused, 100)
		_, s := rxFbGroup(t, rxRelayOpt, first, second)
		s.timing = rxProdTiming
		conn := dial(t, s, "www.example.com:80")
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: www.example.com\r\n\r\n"))
		require.NoError(t, err)
		_, err = io.ReadFull(conn, make([]byte, 8))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return rxAvoided(s, first, "example.com") }, 2*time.Second, 5*time.Millisecond)
		assert.Empty(t, sample(s, "example.com", "first"))
	})
}

// A sample goes with its avoidance: taken back (a transient, a return), pruned (expired,
// the member gone), evicted. Nothing is left behind.
func TestRXPMTUSampleLifetime(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	count := func() int {
		e.s.mu.Lock()
		defer e.s.mu.Unlock()
		n := 0
		for _, a := range e.s.avoidAddr {
			n += len(a)
		}
		return n
	}
	e.s.memberProof(m1, "a.example", "www.a.example:443", m2)
	e.s.memberProof(m2, "a.example", "img.a.example:443", m1)
	e.clk.Add(time.Second)
	e.s.memberProof(m1, "b.example", "cdn.b.example:443", m2)
	require.Equal(t, 3, count())
	e.s.mu.Lock()
	assert.Equal(t, "cdn.b.example:443", e.s.shakeAddrLocked("m1", e.clk.Now()))
	assert.Empty(t, e.s.shakeAddrLocked("m2", e.clk.Now()), "one domain only")
	assert.Equal(t, 2, e.s.unavoidLocked("m1", time.Time{}))
	e.s.mu.Unlock()
	assert.Equal(t, 1, count(), "taken back with the avoidances")

	e.s.memberProof(m1, "b.example", "cdn.b.example:443", m2)
	e.clk.Add(rxTargetTTL + time.Second)
	e.s.memberProof(m1, "c.example", "c.example:443", m2)
	e.s.mu.Lock()
	e.s.pruneAvoidLocked(e.clk.Now(), map[string]struct{}{"m1": {}})
	assert.Empty(t, e.s.shakeAddrLocked("m1", e.clk.Now()), "one live domain left")
	e.s.mu.Unlock()
	assert.Equal(t, 1, count(), "expired and gone members' samples pruned")

	e.s.mu.Lock()
	for i := 0; i < rxMaxTargets; i++ {
		e.s.markAvoidLocked(fmt.Sprintf("t%d.example", i), "m2", e.clk.Now().Add(time.Duration(i+1)*time.Millisecond))
	}
	_, kept := e.s.avoid["c.example"]
	e.s.mu.Unlock()
	require.False(t, kept, "the stalest target evicted")
	assert.Zero(t, count(), "with its sample")
}

// A reload carries the avoidances, not their samples: the new group tries no handshake
// and confirms as rx8g did.
func TestRXPMTUCarryNoSample(t *testing.T) {
	tgt := newRXPMTUTarget(t)
	members := func() []C.Proxy {
		return []C.Proxy{rxLeaf("甲骨文", tgt.dial, 100), rxLeaf("低倍率", rxRefused, 100), rxLeaf("优化", rxRefused, 100)}
	}
	r := newRXReload(t)
	old := r.install(r.gen(rxDegOpt, members()...))
	a, b := old.f.GetProxies(false)[0], old.f.GetProxies(false)[1]
	old.s.memberProof(a, "a.example", "www.a.example:443", b)
	r.clk.Add(time.Second)
	old.s.memberProof(a, "b.example", "cdn.b.example:443", b)
	r.clk.Add(70 * time.Second) // live, older than the episode (as in rxPMTUEnv)
	e := r.install(r.gen(rxDegOpt, members()...)).gate()
	e.s.probeTimeout = 300 * time.Millisecond
	a, b = e.f.GetProxies(false)[0], e.f.GetProxies(false)[1]
	e.f.findAliveProxy(false) // the members seen: carried avoidances merged
	require.True(t, rxAvoided(e.s, a, "a.example"), "carried")
	require.True(t, rxAvoided(e.s, a, "b.example"))
	e.s.mu.Lock()
	assert.Empty(t, e.s.shakeAddrLocked(a.Name(), r.clk.Now()), "no sample carried")
	e.s.mu.Unlock()

	logs := rxCaptureFresh(t)
	tgt.broken.Store(true)
	r.pr.set("甲骨文", 0, "低倍率", 80)
	e.cue(a, nil)
	r.pr.set("甲骨文", 120)
	e.confirm()
	assert.Equal(t, rxGood, e.member(a).state)
	assert.Empty(t, tgt.dials())
	logs.wait(t, "fb: 甲骨文 transient, not degraded (test cue; passing again 10s after the first evidence [120 ms]; 0 per-target avoidance(s) taken back)")
}
