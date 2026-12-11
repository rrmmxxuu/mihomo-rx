package outboundgroup

import (
	"context"
	"fmt"
	"io"
	"net"
	"sort"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// §15: a bare ServerHello is provisional. The lab's pmtu-blackhole shape: a route's
// ServerHello gets through, the rest of the flight never does.

// rxProdTiming is the relay's real timing, in short: T0 1 s, steps of 1 s, plan 3 s. A
// stall (300 ms after a ServerHello that came at once) ends long before T0.
var rxProdTiming = rxTiming{t0Min: time.Second, t0Max: time.Second, step: time.Second, deadline: 3 * time.Second}

// rxTaggedServerHello is a bare ServerHello whose random starts with tag.
func rxTaggedServerHello(tag byte) []byte {
	body := rxServerHelloBody(nil)
	body[2] = tag
	return rxHandshakeRecords(rxHSServerHello, body, 1<<14)
}

// rxAppRecord is an encrypted record (application_data framing, as TLS 1.3 sends its
// flight).
var rxAppRecord = []byte{0x17, 0x03, 0x03, 0x00, 0x04, 1, 2, 3, 4}

// rxFlightOf is a whole TLS 1.3 first flight: the ServerHello, CCS, an encrypted record.
func rxFlightOf(sh []byte) []byte {
	return append(append(append([]byte(nil), sh...), rxCCS...), rxAppRecord...)
}

type rxPiece struct {
	after time.Duration
	data  []byte
}

// rxScript answers the ClientHello with the pieces, each after its pause, then reads on
// without answering (no EOF) until the connection closes.
func rxScript(pieces ...rxPiece) func(net.Conn) {
	return func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		for _, p := range pieces {
			time.Sleep(p.after)
			if _, err := c.Write(p.data); err != nil {
				return
			}
		}
		_, _ = io.Copy(io.Discard, c)
	}
}

// rxPipeLeaf is a node whose connections are pipes served by handle.
func rxPipeLeaf(name string, handle func(net.Conn)) *rxNode2 {
	return rxLeaf(name, func(context.Context, *C.Metadata) (net.Conn, error) {
		a, b := net.Pipe()
		go func() { defer b.Close(); handle(b) }()
		return outbound.NewConn(a, &rxE2ENode{Direct: outbound.NewDirect(), name: name}), nil
	}, 100)
}

// rxTwoRoutes is a fallback of first then second (plain nodes), with timing.
func rxTwoRoutes(t *testing.T, pipe bool, timing rxTiming, first, second func(net.Conn)) (*rxFb, *rxNode2, *rxNode2) {
	t.Helper()
	var a, b *rxNode2
	if pipe {
		a, b = rxPipeLeaf("first", first), rxPipeLeaf("second", second)
	} else {
		a, b = rxLeaf("first", rxTo(rxServe(t, first)), 100), rxLeaf("second", rxTo(rxServe(t, second)), 100)
	}
	_, s := rxFbGroup(t, rxRelayOpt, a, b)
	s.timing = timing
	return s, a, b
}

// rxTLSRound dials, sends a ClientHello and reads n bytes of the reply.
func rxTLSRound(t *testing.T, s *rxFb, n int, within time.Duration) (C.Conn, []byte, time.Duration) {
	t.Helper()
	conn, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	start := time.Now()
	_ = conn.SetDeadline(start.Add(within))
	_, err = conn.Write(rxClientHello(false, 0))
	require.NoError(t, err)
	got := make([]byte, n)
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	_ = conn.SetDeadline(time.Time{})
	return conn, got, time.Since(start)
}

// The lab case: the first route sends a whole ServerHello, then nothing (no EOF); the
// second answers a whole flight. The client gets the second's bytes only, the first is
// proven bad for the target, and the stall, not T0, moved the plan on. Inline (the first
// route is the caller's own) over TCP and pipes; pmtu: a ServerHello of about 1200
// bytes (a post-quantum key share, as Reality sends) gets through, then nothing.
func TestRXRelayServerHelloThenStall(t *testing.T) {
	for _, tc := range []struct {
		name string
		sh   []byte
	}{
		{"bare", rxTaggedServerHello(0xaa)},
		{"pmtu 1200", rxPaddedServerHello()},
	} {
		for _, pipe := range []bool{false, true} {
			tc, pipe := tc, pipe
			t.Run(fmt.Sprintf("%s pipe=%v", tc.name, pipe), func(t *testing.T) {
				logs := rxCaptureLogs(t)
				want := rxFlightOf(rxTaggedServerHello(0xbb))
				s, first, _ := rxTwoRoutes(t, pipe, rxProdTiming,
					rxScript(rxPiece{0, tc.sh}), rxScript(rxPiece{0, want}))
				conn, got, took := rxTLSRound(t, s, len(want), 2*time.Second)
				require.Equal(t, want, got, "the second route's flight, nothing of the first's")
				assert.Equal(t, "second", conn.Chains()[0])
				assert.Less(t, took, 800*time.Millisecond, "the stall (300 ms) moved the plan on, not T0 (1 s)")
				assert.GreaterOrEqual(t, took, rxStallMin-20*time.Millisecond, "the first route had its stall budget")
				require.Eventually(t, func() bool { return rxAvoided(s, first, rxMetaTarget) }, time.Second, 5*time.Millisecond,
					"a stall is proof for the target")
				logs.wait(t, "stalled after its ServerHello")
				logs.wait(t, "retried via second: ok")
				_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
				n, _ := conn.Read(make([]byte, 64))
				assert.Zero(t, n, "nothing after the winner's flight")
			})
		}
	}
}

// The goroutine path: the route that stalls is not the caller's own. a0 is silent, a1
// (from T0) stalls after its ServerHello, a2 starts on the stall instead of its slot.
func TestRXRelayServerHelloThenStallRaced(t *testing.T) {
	logs := rxCaptureLogs(t)
	want := rxFlightOf(rxTaggedServerHello(0xcc))
	m1 := rxLeaf("m1", rxTo(rxServe(t, rxBlackhole)), 100)
	m2 := rxLeaf("m2", rxTo(rxServe(t, rxScript(rxPiece{0, rxTaggedServerHello(0xaa)}))), 100)
	m3 := rxLeaf("m3", rxTo(rxServe(t, rxScript(rxPiece{0, want}))), 100)
	m3.starts = make(chan time.Time, 1)
	_, s := rxFbGroup(t, rxRelayOpt, m1, m2, m3)
	s.timing = rxTiming{t0Min: 150 * time.Millisecond, t0Max: 150 * time.Millisecond, step: time.Second, deadline: 1500 * time.Millisecond}
	start := time.Now()
	conn, got, _ := rxTLSRound(t, s, len(want), 2*time.Second)
	require.Equal(t, want, got)
	assert.Equal(t, "m3", conn.Chains()[0])
	a2 := <-m3.starts
	assert.InDelta(t, 150+300, a2.Sub(start).Milliseconds(), 100, "a2 starts at a1's stall, not its slot (1150 ms)")
	require.Eventually(t, func() bool { return rxAvoided(s, m2, rxMetaTarget) }, 2*time.Second, 10*time.Millisecond)
	logs.wait(t, "retried via m3: ok")
}

// What follows a ServerHello decides, the first route answering each time; the second
// answers a whole flight at once.
func TestRXRelayServerHelloFollowUp(t *testing.T) {
	sh := rxTaggedServerHello(0xaa)
	other := rxFlightOf(rxTaggedServerHello(0xbb))
	tls12Abbrev := append(append([]byte(nil), rxCCS...), 0x16, 3, 3, 0, 40) // CCS, encrypted Finished
	tls12Abbrev = append(tls12Abbrev, make([]byte, 40)...)
	big := func() []byte { // a ServerHello and a big Certificate in one record of 18000 bytes
		msg := []byte{rxHSServerHello, 0, 0, 38}
		msg = append(msg, rxServerHelloBody(nil)...)
		cert := 18000 - len(msg) - 4
		msg = append(msg, 0x0b, byte(cert>>16), byte(cert>>8), byte(cert))
		msg = append(msg, make([]byte, cert)...)
		return append([]byte{rxTLSHandshake, 3, 3, byte(len(msg) >> 8), byte(len(msg))}, msg...)
	}()
	for _, tc := range []struct {
		name   string
		pieces []rxPiece
		read   int
		winner string
	}{
		{"ServerHello and CCS apart", []rxPiece{{0, sh}, {20 * time.Millisecond, rxCCS}, {5 * time.Millisecond, rxAppRecord}},
			len(sh) + len(rxCCS) + len(rxAppRecord), "first"},
		{"the next record after the stall budget", []rxPiece{{0, sh}, {600 * time.Millisecond, rxCCS}},
			len(other), "second"},
		{"a HelloRetryRequest alone", []rxPiece{{0, rxHRR(false)}}, len(rxHRR(false)), "first"},
		{"TLS 1.2 resumed: ServerHello, then CCS and Finished", []rxPiece{{0, sh}, {10 * time.Millisecond, tls12Abbrev}},
			len(sh) + len(tls12Abbrev), "first"},
		{"TLS 1.2 full: the flight in one record", []rxPiece{{0, rxTLS12Flight()}}, len(rxTLS12Flight()), "first"},
		{"TLS 1.2 full: the flight's record in part", []rxPiece{{0, rxTLS12Flight()[:50]}}, len(other), "second"},
		{"the buffer full before the record ends", []rxPiece{{0, big[:rxReplyReadSize+100]}}, rxReplyReadSize + 100, "first"},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var all []byte
			for _, p := range tc.pieces {
				all = append(all, p.data...)
			}
			s, _, _ := rxTwoRoutes(t, false, rxProdTiming, rxScript(tc.pieces...), rxScript(rxPiece{0, other}))
			conn, got, took := rxTLSRound(t, s, tc.read, 2*time.Second)
			assert.Equal(t, tc.winner, conn.Chains()[0])
			if tc.winner == "first" {
				assert.Equal(t, all[:tc.read], got)
			} else {
				assert.Equal(t, other, got)
				assert.Less(t, took, 800*time.Millisecond, "the stall moved the plan on")
			}
		})
	}
}

// A normal handshake is not slowed: the ServerHello and the rest of the flight arrive
// together, the client gets them as soon as without §15. Measured from the server's
// write to the client's read, median of 30.
func TestRXRelayServerHelloNoAddedLatency(t *testing.T) {
	wrote := make(chan time.Time, 1)
	srv := rxServe(t, func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		wrote <- time.Now()
		_, _ = c.Write(rxServerHello)
		_, _ = io.Copy(io.Discard, c)
	})
	_, s := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(srv), 100))
	var lat []time.Duration
	for i := 0; i < 30; i++ {
		conn, err := s.f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		_, err = rxExchangeTLS(t, conn, rxClientHello(false, 0), 0, time.Second)
		require.NoError(t, err)
		lat = append(lat, time.Since(<-wrote))
		_ = conn.Close()
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("server write to client read: median %v, max %v", lat[len(lat)/2], lat[len(lat)-1])
	assert.Less(t, lat[len(lat)/2], 20*time.Millisecond)
}
