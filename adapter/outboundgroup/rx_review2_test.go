package outboundgroup

// Regression tests from the second rx8 code review (2026-12-10, Codex): each one first
// failed on 7d32a0fa.

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxFaultConn fails its failAt-th write (1-based) after writing short bytes of it.
type rxFaultConn struct {
	net.Conn
	writes atomic.Int32
	failAt int32
	short  int
	err    error
}

func (c *rxFaultConn) Write(b []byte) (int, error) {
	if c.writes.Add(1) != c.failAt {
		return c.Conn.Write(b)
	}
	n := c.short
	if n > len(b) {
		n = len(b)
	}
	if n > 0 {
		if _, err := c.Conn.Write(b[:n]); err != nil {
			return 0, err
		}
	}
	return n, c.err
}

func rxFaultDial(addr string, failAt int32, short int, err error) func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
	return func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		nc, e := rxTo(addr)(ctx, m)
		if e != nil {
			return nil, e
		}
		return &rxFaultConn{Conn: nc, failAt: failAt, short: short, err: err}, nil
	}
}

// Review 2, item 1: a write error after client bytes went to a relay route must not let
// the tunnel's generic retry dial again and resend them; the count is the real one.
func TestRXRelayWriteErrorStopsRetry(t *testing.T) {
	t.Run("a short pre-write of a plain request", func(t *testing.T) {
		srv, got := rxRecorder(false)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 1, 3, os.ErrDeadlineExceeded), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first, rxLeaf("second", rxTo(addr), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		n, err := c.Write([]byte("POST / HTTP/1.1\r\n\r\n"))
		require.Error(t, err)
		assert.Equal(t, 3, n, "the bytes that went out")
		assert.ErrorIs(t, err, C.ErrRXNoRetry, "the tunnel must not dial again and resend")
		assert.ErrorIs(t, err, os.ErrDeadlineExceeded, "the cause is kept")
		var ne net.Error
		require.True(t, errors.As(err, &ne))
		assert.True(t, ne.Timeout(), "still a timeout for callers that ask")
		require.NoError(t, c.Close())
		assert.Equal(t, "POS", string(<-got))
	})
	t.Run("bytes after the ClientHello fail on the race winner", func(t *testing.T) {
		srv, _ := rxRecorder(true)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 2, 2, io.ErrClosedPipe), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		hello := rxClientHello(false, 0)
		b := append(append([]byte(nil), hello...), "0123456789"...)
		n, err := c.Write(b)
		require.Error(t, err)
		assert.ErrorIs(t, err, C.ErrRXNoRetry)
		assert.ErrorIs(t, err, io.ErrClosedPipe)
		assert.Equal(t, len(hello)+2, n, "the ClientHello and the 2 bytes written after it")
	})
	t.Run("a write error after the route is fixed", func(t *testing.T) {
		srv, _ := rxRecorder(false)
		addr := rxServe(t, srv)
		first := rxLeaf("first", rxFaultDial(addr, 2, 0, io.ErrClosedPipe), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, first)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
		require.NoError(t, err)
		_, err = c.Write([]byte("more"))
		assert.ErrorIs(t, err, C.ErrRXNoRetry)
		assert.ErrorIs(t, err, io.ErrClosedPipe)
	})
}

// rxServerHelloBody is a minimal ServerHello body (no extensions unless ext is set).
func rxServerHelloBody(ext []byte) []byte {
	body := []byte{0x03, 0x03}
	body = append(body, make([]byte, 32)...)
	body = append(body, 0, 0x13, 0x01, 0)
	if ext != nil {
		body = append(body, byte(len(ext)>>8), byte(len(ext)))
		body = append(body, ext...)
	}
	return body
}

// rxHandshakeRecords frames a handshake message (type, body) into records of at most
// size bytes each.
func rxHandshakeRecords(typ byte, body []byte, size int) []byte {
	msg := append([]byte{typ, byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))}, body...)
	var out []byte
	for len(msg) > 0 {
		n := size
		if n > len(msg) {
			n = len(msg)
		}
		out = append(out, rxTLSHandshake, 0x03, 0x03, byte(n>>8), byte(n))
		out = append(out, msg[:n]...)
		msg = msg[n:]
	}
	return out
}

// rxTLS12Flight is a TLS 1.2 server's first flight in one record: ServerHello,
// Certificate, ServerHelloDone.
func rxTLS12Flight() []byte {
	msg := []byte{rxHSServerHello, 0, 0, 38}
	msg = append(msg, rxServerHelloBody(nil)...)
	msg = append(msg, 0x0b, 0, 0, 3, 0, 0, 0) // Certificate: no certificates
	msg = append(msg, 0x0e, 0, 0, 0)          // ServerHelloDone
	rec := []byte{rxTLSHandshake, 0x03, 0x03, 0, byte(len(msg))}
	return append(rec, msg...)
}

// rxHRR is a HelloRetryRequest (off: with its random's last byte changed).
func rxHRR(off bool) []byte {
	body := rxServerHelloBody([]byte{0, 43, 0, 2, 3, 4, 0, 51, 0, 2, 0, 0x1d})
	copy(body[2:34], rxHRRRandom[:])
	if off {
		body[33] ^= 1
	}
	return rxHandshakeRecords(rxHSServerHello, body, 1<<14)
}

// rxPaddedServerHello is a TLS 1.3 ServerHello of about 1200 bytes: supported_versions
// and an X25519MLKEM768 key share (1120 bytes).
func rxPaddedServerHello() []byte {
	share := make([]byte, 1120)
	ext := []byte{0, 43, 0, 2, 3, 4}
	ext = append(ext, 0, 51, byte((4+len(share))>>8), byte(4+len(share)), 0x11, 0xec, byte(len(share)>>8), byte(len(share)))
	ext = append(ext, share...)
	return rxHandshakeRecords(rxHSServerHello, rxServerHelloBody(ext), 1<<14)
}

func TestRXJudgeReply(t *testing.T) {
	sh := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody(nil), 1<<14)
	require.Equal(t, rxBareServerHello, sh, "the tests' ServerHello is a valid one")
	withExt := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody([]byte{0, 43, 0, 2, 3, 4}), 1<<14)
	frag := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody([]byte{0, 43, 0, 2, 3, 4}), 1)
	badExt := rxHandshakeRecords(rxHSServerHello, append(rxServerHelloBody([]byte{0, 43, 0, 2, 3, 4}), 9), 1<<14)
	shortExt := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody([]byte{0, 43, 0, 9, 3, 4}), 1<<14)
	sh12 := rxTLS12Flight()
	hrr, hrrOff := rxHRR(false), rxHRR(true)
	mlkem := rxPaddedServerHello()
	for _, tc := range []struct {
		name string
		b    []byte
		want rxReplyVerdict
	}{
		{"nothing", nil, rxReplyMore},
		{"the truncated reply of the review", []byte{0x16, 3, 3, 0, 0x50, 2}, rxReplyMore},
		{"a header without its message", sh[:9], rxReplyMore},
		{"all but one byte", sh[:len(sh)-1], rxReplyMore},
		{"a bare ServerHello is provisional (§15)", sh, rxReplyHello},
		{"with extensions", withExt, rxReplyHello},
		{"one byte per record", frag, rxReplyHello},
		{"one byte per record, then a CCS", append(append([]byte(nil), frag...), rxCCS...), rxReplyValid},
		{"one byte per record, in part", frag[:40], rxReplyMore},
		{"more records after it", append(append([]byte(nil), sh...), 0x14, 3, 3, 0, 1, 1, 0x17, 3, 3, 0, 1, 0), rxReplyValid},
		{"the next record's header", append(append([]byte(nil), sh...), 0x17, 3, 3, 0x10, 0), rxReplyValid},
		{"part of the next record's header", append(append([]byte(nil), sh...), 0x14, 3, 3, 0), rxReplyHello},
		{"a TLS 1.2 flight in its record", sh12, rxReplyValid},
		{"a TLS 1.2 flight in its record, in part", sh12[:len(sh12)-1], rxReplyHello},
		{"a TLS 1.2 flight, the ServerHello only", sh12[:5+42], rxReplyHello},
		{"a HelloRetryRequest wins alone", hrr, rxReplyValid},
		{"the HelloRetryRequest random's last byte off", hrrOff, rxReplyHello},
		{"a ServerHello with a TLS 1.3 key share", mlkem, rxReplyHello},
		{"a ServerHello with a TLS 1.3 key share, then a CCS", append(append([]byte(nil), mlkem...), rxCCS...), rxReplyValid},
		{"an alert", rxAlert, rxReplyInvalid},
		{"a certificate first", rxHandshakeRecords(0x0b, make([]byte, 40), 1<<14), rxReplyInvalid},
		{"too short to be a ServerHello", rxHandshakeRecords(rxHSServerHello, make([]byte, 10), 1<<14), rxReplyInvalid},
		{"a zero-length record", []byte{0x16, 3, 3, 0, 0, 2}, rxReplyInvalid},
		{"bytes after the extensions", badExt, rxReplyInvalid},
		{"an extension running past the vector", shortExt, rxReplyInvalid},
		{"HTTP", []byte("HTTP/1.1 200 OK\r\n"), rxReplyInvalid},
		{"an alert record after a part", append(append([]byte(nil), frag[:12]...), rxAlert...), rxReplyInvalid},
	} {
		assert.Equal(t, tc.want, rxJudgeReply(tc.b), tc.name)
	}
}

// Review 2, item 2: a reply that stops before a whole ServerHello is no winner: the
// healthy route behind it still gets its chance.
func TestRXRelayTruncatedServerHello(t *testing.T) {
	trunc := rxServe(t, func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		_, _ = c.Write([]byte{0x16, 3, 3, 0, 0x50, 2})
	})
	ok := rxServe(t, rxTLSServer(0))
	a := rxLeaf("a", rxTo(trunc), 100)
	b := rxLeaf("b", rxTo(ok), 100)
	f, _ := rxFbGroup(t, rxRelayOpt, a, b)
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	assert.Equal(t, C.Chain{"b", "fb"}, c.Chains())
	assert.EqualValues(t, 1, b.dials.Load())
}

// rxEOFWithData returns its data together with io.EOF in one Read, then blocks: the EOF
// must come from the relay, once, after the data.
type rxEOFWithData struct {
	net.Conn
	data []byte
	once sync.Once
}

func (c *rxEOFWithData) Read(p []byte) (int, error) {
	n := 0
	sent := false
	c.once.Do(func() {
		n = copy(p, c.data)
		sent = true
	})
	if sent {
		return n, io.EOF
	}
	return c.Conn.Read(p)
}

// Review 2, item 2: bytes read together with an error are delivered, then the error.
func TestRXRelayReplyWithError(t *testing.T) {
	addr := rxServe(t, func(c net.Conn) { _, _ = io.Copy(io.Discard, c) })
	a := rxLeaf("a", func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		nc, err := rxTo(addr)(ctx, m)
		if err != nil {
			return nil, err
		}
		return &rxEOFWithData{Conn: nc, data: rxServerHello}, nil
	}, 100)
	f, _ := rxFbGroup(t, rxRelayOpt, a)
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	got, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, rxServerHello, got)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, err = c.Read(make([]byte, 16))
	assert.ErrorIs(t, err, io.EOF, "the error read with the reply comes next, not a wait for more")
}

// Review 2, item 13: when nothing wins, the client gets the first attempt's own reply or
// error, not a later route's alert.
func TestRXRelayFirstAttemptAnswersWhenAllFail(t *testing.T) {
	alert := rxServe(t, rxAlertServer)
	t.Run("a0 closes, a1 alerts: a0's error", func(t *testing.T) {
		closer := rxServe(t, func(c net.Conn) { _, _ = rxReadRecord(c) })
		a := rxLeaf("a", rxTo(closer), 100)
		b := rxLeaf("b", rxTo(alert), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		if err == nil {
			got := make([]byte, len(rxAlert))
			_, err = io.ReadFull(c, got)
			assert.NotEqual(t, rxAlert, got, "b's alert")
		}
		assert.ErrorIs(t, err, C.ErrRXPlanExhausted)
		assert.ErrorIs(t, err, io.EOF, "a0's own end")
	})
	t.Run("a0 answers part of a reply, then closes: those bytes, then its error", func(t *testing.T) {
		part := rxServe(t, func(c net.Conn) {
			if _, err := rxReadRecord(c); err != nil {
				return
			}
			_, _ = c.Write([]byte{0x16, 3, 3, 0, 0x50, 2})
		})
		a := rxLeaf("a", rxTo(part), 100)
		b := rxLeaf("b", rxTo(alert), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		require.NoError(t, err)
		got, err := io.ReadAll(c)
		assert.Equal(t, []byte{0x16, 3, 3, 0, 0x50, 2}, got)
		assert.NoError(t, err, "io.ReadAll ends on EOF")
		assert.Equal(t, C.Chain{"a", "fb"}, c.Chains())
	})
}

// Review 2, item 2: a ClientHello whose extensions end before its body does is not
// replayed.
func TestRXClassifyHelloTrailingBytes(t *testing.T) {
	h := append(rxClientHello(false, 0), 0xee) // one byte after the extensions
	h[4]++                                     // record length
	h[8]++                                     // handshake length (low byte)
	kind, _, _, why := rxClassifyHello(h)
	assert.Equal(t, rxHelloNo, kind)
	assert.Equal(t, "malformed ClientHello", why)
}

// rxRejectLeaf is an opaque member whose current answer for every target is the built-in
// REJECT (a Select or a nested group would reach it at dial time).
func rxRejectLeaf(name string) *rxNode2 {
	r := outbound.NewReject()
	return rxLeaf(name, func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		return r.DialContext(ctx, m)
	}, 100)
}

// Review 2, item 3: a policy reached through the target's avoidance inside an inner
// url-test, or through an opaque member at dial time, ends the plan as the group's
// answer: no later member is dialed, nobody is blamed.
func TestRXRelayPolicyAtDialTime(t *testing.T) {
	t.Run("an inner url-test avoids its node for the target and picks REJECT", func(t *testing.T) {
		ok := rxServe(t, rxTLSServer(0))
		l1 := rxLeaf("l1", rxTo(ok), 100)
		inner, m1 := rxInner(t, "m1", l1, adapter.NewProxy(outbound.NewReject()))
		inner.rx.mu.Lock()
		inner.rx.targetFails[rxMetaTarget] = map[C.Proxy]time.Time{l1: time.Now()}
		inner.rx.mu.Unlock()
		m2 := rxLeaf("m2", rxTo(ok), 100)
		f, s := rxFbGroup(t, rxRelayOpt, m1, m2)
		_, _, planned := s.plan(rxMeta(t), rxMetaTarget, false)
		assert.False(t, planned, "REJECT is the first member's answer: upstream behaviour")
		c, err := f.DialContext(context.Background(), rxMeta(t))
		if err == nil {
			_ = c.SetDeadline(time.Now().Add(time.Second))
			_, _ = c.Write(rxClientHello(false, 0))
			_, _ = c.Read(make([]byte, 8))
			_ = c.Close()
		}
		assert.Zero(t, m2.dials.Load(), "the REJECT was passed by")
		assert.Zero(t, l1.dials.Load())
	})
	t.Run("an opaque first member answers REJECT", func(t *testing.T) {
		ok := rxServe(t, rxTLSServer(0))
		m1 := rxRejectLeaf("m1")
		m2 := rxLeaf("m2", rxTo(ok), 100)
		f, s := rxFbGroup(t, rxRelayOpt, m1, m2)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		assert.ErrorIs(t, err, io.EOF, "REJECT's own answer (the tunnel takes it as upstream does)")
		assert.Contains(t, c.Chains(), "REJECT")
		time.Sleep(rxFast.t0Max + 2*rxFast.step)
		assert.Zero(t, m2.dials.Load(), "nothing after the policy")
		assert.Zero(t, rxAvoidEntries(s))
	})
	t.Run("a later opaque member answers REJECT", func(t *testing.T) {
		ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
		m1 := rxLeaf("m1", rxTo(hole), 100)
		m2 := rxRejectLeaf("m2")
		m3 := rxLeaf("m3", rxTo(ok), 100)
		f, s := rxFbGroup(t, rxRelayOpt, m1, m2, m3)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		assert.ErrorIs(t, err, io.EOF, "m1 never answered: the group's answer is m2's REJECT")
		assert.Contains(t, c.Chains(), "REJECT")
		assert.Zero(t, m3.dials.Load(), "nothing after the policy")
		time.Sleep(50 * time.Millisecond)
		assert.Zero(t, rxAvoidEntries(s), "a REJECT proves nothing")
	})
}

// Review 2, item 8: an inner url-test's pin is written and read under one lock (the
// panel's ForceSet against the outer group's commit, a recheck and the JSON), and a
// pin change is a new selection generation. Run with -race.
func TestRXURLTestPinSynchronised(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
	inner, _ := rxInner(t, "m1", l1, l2)
	gen := inner.rx.selGen.Load()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if i%2 == 0 {
				inner.ForceSet("l2")
			} else {
				inner.ForceSet("")
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			inner.rxCommitLeaf(l1)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_, _ = inner.MarshalJSON()
		}
	}()
	wg.Wait()
	assert.Greater(t, inner.rx.selGen.Load(), gen, "a pin change is a new selection")
	inner.ForceSet("l2")
	assert.Same(t, l2, inner.rxFirstLeaf().(*rxNode2))
	assert.False(t, inner.rxCommitLeaf(l1), "no commit under a pin")
}

// Review 2, item 4: a regression streak belongs to one path: the member, the node
// object and the selection that leads to it. A change restarts it, and the member
// returns only once its url-test took the measured node as its choice.
func TestRXRegressStreakBoundToPath(t *testing.T) {
	setup := func(t *testing.T) (*rxDegEnv, *URLTest, C.Proxy, *rxNode2, *rxNode2) {
		l1, l2 := rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200)
		inner, m1 := rxInner(t, "m1", l1, l2)
		m2 := rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		e.pr.set("m2", 80)
		e.degradeNow(m1, "l1", "l2")
		e.pr.set("l1", 300, "l2", 300)
		e.clk.Add(10 * time.Minute) // the hold is over: only the streak counts
		for i := 0; i < 4; i++ {
			e.round(15 * time.Second)
		}
		require.Equal(t, 4, e.member(m1).regPasses)
		return e, inner, m1, l1, l2
	}
	t.Run("another node under the same name", func(t *testing.T) {
		e, inner, m1, _, l2 := setup(t)
		inner.providers[0].(*rxFakeProvider).set(rxLeaf("l1", rxRefused, 100), l2)
		inner.fastSingle.Reset()
		e.round(15 * time.Second)
		st := e.member(m1)
		assert.Equal(t, rxDegraded, st.state, "one round on the new node is not five")
		assert.Equal(t, 1, st.regPasses)
	})
	t.Run("a change while measuring restarts the count", func(t *testing.T) {
		e, inner, m1, _, l2 := setup(t)
		e.pr.reset()
		g := e.pr.gate("l1")
		res := make(chan bool, 1)
		go func() { res <- e.round(15 * time.Second) }()
		<-e.pr.entered
		require.True(t, inner.rxCommitLeaf(l2))
		close(g)
		<-res
		e.pr.ungate("l1")
		assert.Equal(t, 0, e.member(m1).regPasses, "no resuming an old streak later")
		e.round(15 * time.Second)
		assert.Equal(t, rxDegraded, e.member(m1).state)
		assert.Equal(t, 1, e.member(m1).regPasses)
	})
	t.Run("the url-test does not take the node: no return", func(t *testing.T) {
		e, inner, m1, _, _ := setup(t)
		e.pr.reset()
		g := e.pr.gate("l1")
		res := make(chan bool, 1)
		go func() { res <- e.round(15 * time.Second) }()
		<-e.pr.entered
		inner.ForceSet("l1") // a pin: the url-test refuses commits
		close(g)
		<-res
		e.pr.ungate("l1")
		assert.Equal(t, rxDegraded, e.member(m1).state)
	})
	t.Run("a pin of the outer group in between restarts the count", func(t *testing.T) {
		e, _, m1, _, _ := setup(t)
		require.NoError(t, e.f.Set("m2"))
		e.round(15 * time.Second)
		e.f.ForceSet("")
		e.round(15 * time.Second)
		st := e.member(m1)
		assert.Equal(t, rxDegraded, st.state)
		assert.Equal(t, 1, st.regPasses)
	})
}

// Review 2, item 5: the control of a verification is another path, fixed before the
// probes: a later, eligible member on a different node; a change of either side before
// the verdict changes nothing.
func TestRXDegradeControlIsIndependent(t *testing.T) {
	t.Run("a node shared with the later member is no control", func(t *testing.T) {
		x := rxLeaf("x", rxRefused, 100)
		_, m1 := rxInner(t, "m1", x)
		_, m2 := rxInner(t, "m2", x)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		var calls atomic.Int32
		e.s.probe = func(ctx context.Context, p C.Proxy, d time.Duration) (uint16, error) {
			if p.Name() == "x" && calls.Add(1) == 1 {
				return 0, errors.New("a passing hiccup")
			}
			return 90, nil
		}
		e.cue(m1, nil)
		assert.NotEqual(t, rxDegraded, e.member(m1).state, "x failed, then x passed: no evidence against m1")
	})
	t.Run("a member that is not eligible is no control", func(t *testing.T) {
		m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2, m3)
		e.pr.set("m3", 80)
		e.degradeNow(m2, "m2")
		e.pr.set("m1", 0, "m2", 80, "m3", 0)
		e.clk.Add(time.Minute) // a new round: m3 is measured again
		e.cue(m1, nil)
		assert.NotEqual(t, rxDegraded, e.member(m1).state, "degraded m2 passing proves nothing")
	})
	t.Run("the control's path changes while it is measured", func(t *testing.T) {
		c1, c2 := rxLeaf("c1", rxRefused, 100), rxLeaf("c2", rxRefused, 200)
		inner2, m2 := rxInner(t, "m2", c1, c2)
		m1 := rxLeaf("m1", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		e.pr.set("m1", 0, "c1", 80, "c2", 80)
		g := e.pr.gate("c1")
		e.s.cue(m1, "test cue", nil)
		for n := ""; n != "c1"; n = <-e.pr.entered {
		}
		require.True(t, inner2.rxCommitLeaf(c2))
		close(g)
		e.waitVerify()
		assert.NotEqual(t, rxDegraded, e.member(m1).state, "the control measured is no longer m2's path")
	})
}

// Review 2, item 6 (§4.1): while a member is eligible, the plan holds eligible members
// only; the §3 fallback (the last carrier, then the rest) is for when none is.
func TestRXPlanEligibleOnly(t *testing.T) {
	m1, m2, m3 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100), rxLeaf("m3", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2, m3)
	e.pr.set("m3", 80)
	e.degradeNow(m2, "m2")
	assert.Equal(t, []string{"m1", "m3"}, e.planMembers(), "degraded: nowhere in the plan")

	g := e.pr.gate("m1")
	e.s.cue(m1, "test cue", nil)
	<-e.pr.entered
	assert.Equal(t, []string{"m3"}, e.planMembers(), "suspect: nowhere in the plan")
	close(g)
	e.waitVerify()

	e.s.memberProof(m1, rxMetaTarget, "", m3)
	assert.Equal(t, []string{"m3"}, e.planMembers(), "avoided for the target: nowhere in its plan")

	e.s.memberProof(m3, rxMetaTarget, "", m1)
	e.s.carried(m3)
	assert.Equal(t, []string{"m3", "m1", "m2"}, e.planMembers(), "none eligible: the last carrier first, then the rest")
}

// Review 2, item 6: an attempt that registers on a member right after it was degraded
// (its plan taken before) moves the next attempt up as one already waiting would.
func TestRXRelayLateRegistrationAdvances(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	m1 := rxLeaf("m1", rxTo(hole), 100)
	m2 := rxLeaf("m2", rxTo(ok), 100)
	m2.starts = make(chan time.Time, 1)
	e := newRXDeg(t, rxDegOpt, m1, m2)
	e.s.timing = rxTiming{t0Min: time.Second, t0Max: 1500 * time.Millisecond, step: time.Second, deadline: 5 * time.Second}
	cands, gen, planned := e.s.plan(rxMeta(t), rxMetaTarget, false)
	require.True(t, planned)
	require.Equal(t, "m1", cands[0].member.Name())
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	require.Equal(t, rxDegraded, e.member(m1).state)

	start := time.Now()
	c, err := e.s.dialRelay(context.Background(), rxMeta(t), cands, rxMetaTarget, gen)
	require.NoError(t, err)
	defer c.Close()
	go func() { _, _ = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 3*time.Second) }()
	select {
	case at := <-m2.starts:
		assert.Less(t, at.Sub(start), 500*time.Millisecond, "a1 starts at once, not at T0 (1 s)")
	case <-time.After(2 * time.Second):
		t.Fatal("a1 did not start")
	}
}

func rxFailedTimes(gb *GroupBase) int {
	gb.failedTestMux.Lock()
	defer gb.failedTestMux.Unlock()
	return gb.failedTimes
}

func rxTimeoutDial(context.Context, *C.Metadata) (net.Conn, error) {
	return nil, errors.New("dial tcp: i/o timeout")
}

// Review 2, item 7 (§4.4, §12.6): a probe through the group is measurement only: it
// does not make a member the last carrier or Good, and it does not feed the dial
// failure/success counters. Verification and regression probes want 204 whatever the
// group's expected-status.
func TestRXProbeDialsLeaveNoTrace(t *testing.T) {
	ok := rxServe(t, rxTLSServer(0))
	t.Run("a working probe", func(t *testing.T) {
		m1, m2 := rxLeaf("m1", rxTo(ok)), rxLeaf("m2", rxTo(ok)) // no samples: Unknown stays
		e := newRXDeg(t, rxDegOpt, m1, m2)
		c, err := e.f.DialContext(C.WithRXProbe(context.Background()), rxMeta(t))
		require.NoError(t, err)
		_ = c.Close()
		e.s.mu.Lock()
		carrier := e.s.lastCarrier
		e.s.mu.Unlock()
		assert.Empty(t, carrier, "a probe carries no traffic")
		assert.Equal(t, rxUnknown, e.member(m1).state, "a dial is no test result")
	})
	t.Run("a failing probe through the fallback and its url-test", func(t *testing.T) {
		l1, l2 := rxLeaf("l1", rxTimeoutDial, 100), rxLeaf("l2", rxTimeoutDial, 200)
		inner, m1 := rxInner(t, "m1", l1, l2)
		e := newRXDeg(t, rxDegOpt, m1, rxLeaf("m2", rxTimeoutDial, 100))
		for i := 0; i < 3; i++ {
			_, err := e.f.DialContext(C.WithRXProbe(context.Background()), rxMeta(t))
			require.Error(t, err)
		}
		time.Sleep(50 * time.Millisecond) // onDialFailed counts on a goroutine
		assert.Zero(t, rxFailedTimes(e.f.GroupBase), "the fallback's counter")
		assert.Zero(t, rxFailedTimes(inner.GroupBase), "the url-test's counter")
	})
	t.Run("204 only", func(t *testing.T) {
		f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, ExpectedStatus: "200-299"},
			rxDegOpt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{rxNode("m1", 100)}, version: 1}})
		require.NoError(t, err)
		defer f.RXRetire()
		assert.True(t, f.rx.st.expected.Check(204))
		assert.False(t, f.rx.st.expected.Check(200), "a verification must see the path answer 204")
	})
}

func rxListening(u *URLTest, s *rxFb) bool {
	u.rx.cmu.Lock()
	defer u.rx.cmu.Unlock()
	_, ok := u.rx.cues[s]
	return ok
}

// Review 2, item 9: a retired fallback does not subscribe to an inner url-test again
// (an old connection building a plan after the reload), and a subscription ends when
// the url-test leaves the group.
func TestRXRetiredFallbackDoesNotListen(t *testing.T) {
	t.Run("after the reload", func(t *testing.T) {
		inner, m1 := rxInner(t, "m1", rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200))
		f, s := rxFbGroup(t, rxRelayOpt, m1, rxLeaf("m2", rxRefused, 100))
		f.RXRetire()
		s.plan(rxMeta(t), rxMetaTarget, false)
		assert.False(t, rxListening(inner, s), "the inner group would keep the old fallback alive")
	})
	t.Run("concurrent with the reload", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			inner, m1 := rxInner(t, "m1", rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200))
			f, s := rxFbGroup(t, rxRelayOpt, m1, rxLeaf("m2", rxRefused, 100))
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); s.listenTo(inner) }()
			go func() { defer wg.Done(); f.RXRetire() }()
			wg.Wait()
			require.False(t, rxListening(inner, s), "round %d", i)
		}
	})
	t.Run("the url-test leaves the group", func(t *testing.T) {
		inner, m1 := rxInner(t, "m1", rxLeaf("l1", rxRefused, 100), rxLeaf("l2", rxRefused, 200))
		m2 := rxLeaf("m2", rxRefused, 100)
		e := newRXDeg(t, rxDegOpt, m1, m2)
		e.s.plan(rxMeta(t), rxMetaTarget, false)
		require.True(t, rxListening(inner, e.s))
		e.prov.set(m2)
		e.clk.Add(time.Minute)
		e.s.plan(rxMeta(t), rxMetaTarget, false)
		assert.False(t, rxListening(inner, e.s))
	})
}

// rxReleased reports whether an established relay connection holds nothing but its
// winner: no group, no callers' adapters, no losers, no closed first route.
func rxReleased(c C.Conn) bool {
	rc := c.(*rxRelayConn)
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.s == nil && rc.chains == nil && len(rc.attempts) == 1 && rc.cur == rc.winner &&
		rc.winner != nil && rc.winner.s == nil && rc.winner.cand.member == nil
}

// Review 2, item 10: a long-lived relayed connection keeps neither the losers nor the
// group (and through it the configuration and its providers) once the blame is done.
func TestRXRelayReleasesAfterBlame(t *testing.T) {
	t.Run("a race won by the second route, a witness first", func(t *testing.T) {
		ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
		f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(ok), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return rxReleased(c) }, 2*time.Second, 5*time.Millisecond)
		assert.Equal(t, C.Chain{"b", "fb"}, c.Chains(), "the winner keeps its chains")
		_, err = c.Write([]byte("ping"))
		require.NoError(t, err)
		got := make([]byte, 4)
		_, err = io.ReadFull(c, got)
		require.NoError(t, err)
		assert.Equal(t, "ping", string(got))
	})
	t.Run("a direct route after its first byte", func(t *testing.T) {
		echo := rxServe(t, func(c net.Conn) { _, _ = io.Copy(c, c) })
		f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(echo), 100), rxLeaf("b", rxTo(echo), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
		require.NoError(t, err)
		_, err = io.ReadFull(c, make([]byte, 4))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return rxReleased(c) }, 2*time.Second, 5*time.Millisecond)
	})
}

// Review 2, item 11: in a total outage of a big group the verification work stays
// bounded: at most two verifications at a time (the rest wait in one queue), and a
// control path measured once is reused for the round instead of being measured again by
// every verification.
func TestRXVerificationWorkBounded(t *testing.T) {
	const n = 20
	setup := func(t *testing.T) (*rxDegEnv, []C.Proxy) {
		members := make([]C.Proxy, n)
		for i := range members {
			members[i] = rxLeaf(string(rune('a'+i)), rxRefused, 100)
		}
		return newRXDeg(t, rxDegOpt, members...), members
	}
	t.Run("one control measurement per path and round", func(t *testing.T) {
		e, members := setup(t)
		// every member verified: no widespread cooldown, which would stop the cues after
		// the first verification from verifying (TestRXWidespreadCooldown*)
		e.s.cooldown = 0
		for _, m := range members { // cues one after another: every member fails
			e.cue(m, nil)
		}
		calls := e.pr.callList()
		assert.LessOrEqual(t, len(calls), 2*n, "probes: %d", len(calls))
		for _, m := range members {
			assert.NotEqual(t, rxDegraded, e.member(m).state)
		}
	})
	t.Run("two verifications at a time", func(t *testing.T) {
		e, members := setup(t)
		gates := make([]chan struct{}, n)
		for i, m := range members {
			gates[i] = e.pr.gate(m.Name())
		}
		base := runtime.NumGoroutine()
		for _, m := range members {
			e.s.cue(m, "test cue", nil)
		}
		<-e.pr.entered
		<-e.pr.entered
		time.Sleep(50 * time.Millisecond)
		assert.LessOrEqual(t, runtime.NumGoroutine()-base, 6, "goroutines while %d members wait for verification", n)
		for _, m := range members {
			assert.True(t, e.member(m).verifying, "%s: suspect while queued", m.Name())
		}
		for _, g := range gates {
			close(g)
		}
		for range members {
			e.waitVerify()
		}
	})
}
