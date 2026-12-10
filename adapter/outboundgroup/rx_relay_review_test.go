package outboundgroup

// Regression tests from the rx8 code review (2026-12-10): kept client bytes, deadlines
// on wrapped winners, policy members, replay framing, half-close, late loser dials.

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/net/deadline"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxRecorder returns a server that keeps every byte until EOF and hands them over;
// answer makes it reply a ServerHello once a ClientHello record arrived.
func rxRecorder(answer bool) (func(net.Conn), chan []byte) {
	got := make(chan []byte, 4)
	return func(c net.Conn) {
		var all []byte
		if answer {
			rec, err := rxReadRecord(c)
			if err != nil {
				got <- nil
				return
			}
			all = rec
			if _, err := c.Write(rxServerHello); err != nil {
				got <- all
				return
			}
		}
		rest, _ := io.ReadAll(c)
		got <- append(all, rest...)
	}, got
}

func rxPhaseOf(c C.Conn) rxRelayPhase {
	rc := c.(*rxRelayConn)
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.phase
}

// Review bug 1: client bytes the coordinator accepted reach the chosen route exactly
// once, in order, on every way out of the race.
func TestRXRelayKeptBytesReachTheRoute(t *testing.T) {
	hello := rxClientHello(false, 0)

	t.Run("deadline between two writes of the ClientHello", func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		first := rxLeaf("primary", func(context.Context, *C.Metadata) (net.Conn, error) { return client, nil })
		f, s := rxFbGroup(t, rxRelayOpt, first)
		s.timing.deadline = 75 * time.Millisecond
		c, err := f.DialContext(context.Background(), rxMetaHost(t, "example.com"))
		require.NoError(t, err)
		defer c.Close()
		n, err := c.Write(hello[:11])
		require.NoError(t, err)
		require.Equal(t, 11, n)
		got := make(chan []byte, 1)
		go func() {
			p := make([]byte, len(hello))
			_, _ = io.ReadFull(peer, p)
			got <- p
		}()
		require.Eventually(t, func() bool { return rxPhaseOf(c) == rxRlPass }, time.Second, time.Millisecond)
		n, err = c.Write(hello[11:])
		require.NoError(t, err)
		require.Equal(t, len(hello)-11, n)
		assert.Equal(t, hello, <-got, "prefix and suffix, in order")
		require.Eventually(t, func() bool { return c.(*rxRelayConn).passConn() != nil }, time.Second, time.Millisecond)
	})

	cases := []struct {
		name   string
		writes [][]byte
	}{
		{"a TLS-looking start that is not TLS", [][]byte{hello[:3], []byte("not a record at all")}},
		{"early_data found in the second write", func() [][]byte {
			e := rxClientHello(true, 0)
			return [][]byte{e[:20], e[20:]}
		}()},
		{"too big to keep", func() [][]byte {
			// a ClientHello record claiming 16000 bytes, then more than the buffer cap
			head := []byte{rxTLSHandshake, 0x03, 0x01, 0, 0, rxHSClientHello, 0, 0, 0}
			binary.BigEndian.PutUint16(head[3:], 16000)
			head[7], head[8] = byte(15996>>8), byte(15996&0xff)
			big := bytes.Repeat([]byte{7}, rxFailoverBufCap+10)
			return [][]byte{head, big}
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, got := rxRecorder(false)
			addr := rxServe(t, srv)
			a := rxLeaf("a", rxTo(addr), 100)
			b := rxLeaf("b", rxTo(addr), 100)
			f, _ := rxFbGroup(t, rxRelayOpt, a, b)
			c, err := f.DialContext(context.Background(), rxMeta(t))
			require.NoError(t, err)
			var want []byte
			for _, w := range tc.writes {
				n, err := c.Write(w)
				require.NoError(t, err)
				require.Equal(t, len(w), n)
				want = append(want, w...)
			}
			require.NoError(t, c.Close())
			assert.Equal(t, want, <-got)
			assert.Equal(t, int32(0), b.dials.Load(), "not raced")
		})
	}

	t.Run("bytes after the ClientHello and later writes go to the race winner in order", func(t *testing.T) {
		hole := rxServe(t, rxBlackhole)
		srv, got := rxRecorder(true)
		addr := rxServe(t, srv)
		a := rxLeaf("a", rxTo(hole), 100)
		b := rxLeaf("b", rxTo(addr), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, a, b)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		first := append(append([]byte(nil), hello...), []byte("extra-1")...)
		_, err = c.Write(first)
		require.NoError(t, err)
		_, err = c.Write([]byte("later-2"))
		require.NoError(t, err)
		reply := make([]byte, len(rxServerHello))
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err = io.ReadFull(c, reply)
		require.NoError(t, err)
		require.NoError(t, c.Close())
		assert.Equal(t, string(hello)+"extra-1later-2", string(<-got))
	})
}

// Review bug 2: the plan's deadline must not stay on a winner whose connection keeps
// read deadlines itself (deadline.Conn: outbound.NewConn wraps most proxy connections
// in it), neither through Read nor once the copy unwrapped the coordinator.
func TestRXRelayWinnerDeadlineCleared(t *testing.T) {
	wrapped := func(addr string) func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		return func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
			nc, err := rxTo(addr)(ctx, m)
			if err != nil {
				return nil, err
			}
			return deadline.NewConn(nc), nil
		}
	}
	for _, tc := range []struct {
		name   string
		unwrap bool
		race   bool
		caller bool // the caller sets a deadline and clears it with SetDeadline
	}{
		{"first route, Read", false, false, false},
		{"first route, unwrapped", true, false, false},
		{"race winner, Read", false, true, false},
		{"race winner, unwrapped", true, true, false},
		{"caller's deadline cleared", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
			var members []C.Proxy
			if tc.race {
				members = append(members, rxLeaf("a", wrapped(hole), 100))
			}
			members = append(members, rxLeaf("w", wrapped(ok), 100))
			f, s := rxFbGroup(t, rxRelayOpt, members...)
			s.timing.deadline = 400 * time.Millisecond
			c, err := f.DialContext(context.Background(), rxMeta(t))
			require.NoError(t, err)
			defer c.Close()
			// no deadlines of the caller here (but in the caller case): only the plan's
			// could be left behind
			if tc.caller {
				require.NoError(t, c.SetDeadline(time.Now().Add(300*time.Millisecond)))
			}
			_, err = c.Write(rxClientHello(false, 0))
			require.NoError(t, err)
			got := make([]byte, len(rxServerHello))
			_, err = io.ReadFull(c, got)
			require.NoError(t, err)
			assert.Equal(t, rxServerHello, got)
			if tc.caller {
				require.NoError(t, c.SetDeadline(time.Time{})) // set before the commit, cleared after
			}
			time.Sleep(time.Until(c.(*rxRelayConn).deadline) + 100*time.Millisecond) // past the plan's deadline
			var r io.Reader = c
			if tc.unwrap {
				r = N.UnwrapReader(c)
				assert.NotSame(t, c, r, "unwrapped")
			}
			_, err = c.Write([]byte("ping"))
			require.NoError(t, err)
			p := make([]byte, 4)
			_, err = io.ReadFull(r, p)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
			require.NoError(t, err)
			assert.Equal(t, "ping", string(p))
		})
	}
}

// Review bug 3: a policy member (REJECT, REJECT-DROP, PASS, COMPATIBLE, DNS) ends the
// group's answer: the relay never passes it by.
func TestRXRelayPolicyMemberIsTerminal(t *testing.T) {
	for _, policy := range []C.Proxy{adapter.NewProxy(outbound.NewReject()), adapter.NewProxy(outbound.NewRejectDrop()), adapter.NewProxy(outbound.NewPass())} {
		t.Run(policy.Name()+" first", func(t *testing.T) {
			ok := rxServe(t, rxTLSServer(0))
			good := rxLeaf("working", rxTo(ok), 100)
			f, s := rxFbGroup(t, rxRelayOpt, policy, good)
			_, _, planned := s.plan(rxMeta(t), rxMetaTarget, false)
			assert.False(t, planned, "no relay plan: upstream behaviour")
			c, err := f.DialContext(context.Background(), rxMeta(t))
			if err == nil {
				_, isRelay := c.(*rxRelayConn)
				assert.False(t, isRelay)
				_ = c.SetDeadline(time.Now().Add(200 * time.Millisecond))
				_, _ = c.Write(rxClientHello(false, 0))
				_ = c.Close()
			}
			assert.Zero(t, good.dials.Load(), "the policy was bypassed")
		})
	}
	t.Run("REJECT in the middle", func(t *testing.T) {
		ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
		m1 := rxLeaf("m1", rxTo(hole), 100)
		m3 := rxLeaf("m3", rxTo(ok), 100)
		f, _ := rxFbGroup(t, rxRelayOpt, m1, adapter.NewProxy(outbound.NewReject()), m3)
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Write(rxClientHello(false, 0))
		assert.ErrorIs(t, err, C.ErrRXPlanExhausted, "m1 is all the plan has")
		assert.Zero(t, m3.dials.Load(), "nothing after the REJECT")
	})
	t.Run("a Select member currently on REJECT", func(t *testing.T) {
		ok := rxServe(t, rxTLSServer(0))
		sel, err := NewSelector(GroupCommonOption{Name: "sel", URL: rxTestURL}, SelectorOption{}, rxNode("COMPATIBLE"),
			[]P.ProxyProvider{&rxFakeProvider{proxies: []C.Proxy{adapter.NewProxy(outbound.NewReject())}, version: 1}})
		require.NoError(t, err)
		good := rxLeaf("working", rxTo(ok), 100)
		_, s := rxFbGroup(t, rxRelayOpt, &rxGroupMember{rxFakeProxy: rxNode("sel", 100), g: sel}, good)
		_, _, planned := s.plan(rxMeta(t), rxMetaTarget, false)
		assert.False(t, planned)
	})
	t.Run("UDP", func(t *testing.T) {
		good := rxLeaf("working", rxRefused, 100)
		good.listen = func(context.Context, *C.Metadata) (C.PacketConn, error) {
			t.Error("the policy was bypassed")
			return nil, io.EOF
		}
		f, _ := rxFbGroup(t, rxRelayOpt, adapter.NewProxy(outbound.NewReject()), good)
		m := &C.Metadata{NetWork: C.UDP}
		require.NoError(t, m.SetRemoteAddress("example.com:443"))
		if pc, err := f.ListenPacketContext(context.Background(), m); err == nil {
			_ = pc.Close()
		}
	})
}

// Review bug 4: replay and reply framing.
func TestRXReplayFraming(t *testing.T) {
	assert.Equal(t, rxReplyInvalid, rxJudgeReply([]byte{0x16, 3, 3, 0, 0, 2}), "a zero-length record")
	assert.Equal(t, rxReplyMore, rxJudgeReply([]byte{0x16, 3, 3, 0, 4, 2}), "a header is not a ServerHello yet (review 2)")
	assert.Equal(t, rxReplyValid, rxJudgeReply(rxServerHello))

	h := rxClientHello(false, 0)
	h[4] += 4
	h = append(h, 1, 0, 0, 0) // another handshake message in the ClientHello's record
	kind, _, _, why := rxClassifyHello(h)
	assert.Equal(t, rxHelloNo, kind)
	assert.Equal(t, "ClientHello record carries more", why)

	// the same over several records: the last one carries more
	frag := rxSplitHello(h, 30)
	kind, _, _, why = rxClassifyHello(frag)
	assert.Equal(t, rxHelloNo, kind)
	assert.Equal(t, "ClientHello record carries more", why)

	// a separate record after the ClientHello is not part of it: still replayable
	ok := rxClientHello(false, 0)
	kind, n, _, _ := rxClassifyHello(append(append([]byte(nil), ok...), 0x14, 3, 3, 0, 1, 1))
	assert.Equal(t, rxHelloReplay, kind)
	assert.Equal(t, len(ok), n)
}

// Review (a): a half-close from the client follows its bytes: at once when nothing is
// racing (the first route is fixed with what was kept), after the winner otherwise.
func TestRXRelayHalfClose(t *testing.T) {
	hello := rxClientHello(false, 0)
	t.Run("idle: kept prefix, then EOF", func(t *testing.T) {
		srv, got := rxRecorder(false)
		addr := rxServe(t, srv)
		f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(addr), 100), rxLeaf("b", rxTo(addr), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write(hello[:20])
		require.NoError(t, err)
		require.NoError(t, c.(*rxRelayConn).CloseWrite())
		select {
		case b := <-got:
			assert.Equal(t, hello[:20], b, "the prefix, then the half-close")
		case <-time.After(time.Second):
			t.Fatal("no half-close")
		}
	})
	t.Run("racing: after the winner and its bytes", func(t *testing.T) {
		hole := rxServe(t, rxBlackhole)
		srv, got := rxRecorder(true)
		addr := rxServe(t, srv)
		f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(hole), 100), rxLeaf("b", rxTo(addr), 100))
		c, err := f.DialContext(context.Background(), rxMeta(t))
		require.NoError(t, err)
		defer c.Close()
		done := make(chan error, 1)
		go func() {
			_, err := c.Write(append(append([]byte(nil), hello...), "tail"...))
			done <- err
		}()
		require.Eventually(t, func() bool { return rxPhaseOf(c) != rxRlIdle }, time.Second, time.Millisecond)
		require.NoError(t, c.(*rxRelayConn).CloseWrite()) // while armed
		require.NoError(t, <-done)
		select {
		case b := <-got:
			assert.Equal(t, string(hello)+"tail", string(b))
		case <-time.After(2 * time.Second):
			t.Fatal("no half-close after the winner")
		}
	})
}

// Review (c): a loser whose dial ignores cancellation and returns a connection after the
// winner is fixed gets that connection closed; nothing leaks.
func TestRXRelayLateLoserDialClosed(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	release := make(chan struct{})
	var lateClosed atomic.Bool
	late := rxLeaf("late", func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
		<-release // ignores ctx, as a handshake that does not watch it
		nc, err := rxTo(ok)(context.Background(), m)
		if err != nil {
			return nil, err
		}
		return &rxClosedConn{Conn: nc, closed: &lateClosed}, nil
	}, 100)
	m1 := rxLeaf("m1", rxTo(hole), 100)
	m3 := rxLeaf("m3", rxTo(ok), 100)
	f, _ := rxFbGroup(t, rxRelayOpt, m1, late, m3)
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	_, err = rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, C.Chain{"m3", "fb"}, c.Chains())
	close(release)
	require.Eventually(t, lateClosed.Load, 2*time.Second, 5*time.Millisecond, "the late connection is closed")
	require.NoError(t, c.Close())
}
