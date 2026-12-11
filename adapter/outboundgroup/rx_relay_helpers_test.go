package outboundgroup

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/require"
)

// rxClientHello builds a well-formed TLS ClientHello record; early adds the early_data
// extension (0-RTT). pad makes it bigger (split over two TCP segments by some clients).
func rxClientHello(early bool, pad int) []byte {
	var ext []byte
	sni := []byte("example.com")
	sn := make([]byte, 0, 9+len(sni))
	sn = binary.BigEndian.AppendUint16(sn, uint16(3+len(sni))) // server_name_list
	sn = append(sn, 0)
	sn = binary.BigEndian.AppendUint16(sn, uint16(len(sni)))
	sn = append(sn, sni...)
	ext = binary.BigEndian.AppendUint16(ext, 0)
	ext = binary.BigEndian.AppendUint16(ext, uint16(len(sn)))
	ext = append(ext, sn...)
	if pad > 0 {
		ext = binary.BigEndian.AppendUint16(ext, 21) // padding
		ext = binary.BigEndian.AppendUint16(ext, uint16(pad))
		ext = append(ext, make([]byte, pad)...)
	}
	if early {
		ext = binary.BigEndian.AppendUint16(ext, rxExtEarlyData)
		ext = binary.BigEndian.AppendUint16(ext, 0)
	}
	body := []byte{0x03, 0x03}
	body = append(body, make([]byte, 32)...) // random
	body = append(body, 0)                   // session id
	body = append(body, 0, 2, 0x13, 0x01)    // one suite
	body = append(body, 1, 0)                // null compression
	body = binary.BigEndian.AppendUint16(body, uint16(len(ext)))
	body = append(body, ext...)
	hs := []byte{rxHSClientHello, byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))}
	hs = append(hs, body...)
	rec := []byte{rxTLSHandshake, 0x03, 0x01, byte(len(hs) >> 8), byte(len(hs))}
	return append(rec, hs...)
}

// rxBareServerHello is a server's first record: a minimal ServerHello (TLS 1.2 framing,
// no extensions). Alone it is only provisional (§15).
var rxBareServerHello = append([]byte{rxTLSHandshake, 0x03, 0x03, 0x00, 42, rxHSServerHello, 0, 0, 38, 0x03, 0x03},
	append(make([]byte, 32), 0, 0x13, 0x01, 0)...)

// rxCCS is a ChangeCipherSpec record: what a TLS 1.3 server sends right after its
// ServerHello in middlebox compatibility mode, and a resuming TLS 1.2 one too.
var rxCCS = []byte{0x14, 0x03, 0x03, 0x00, 0x01, 0x01}

// rxServerHello is a server's first write, which wins: its ServerHello and a CCS.
var rxServerHello = append(append([]byte(nil), rxBareServerHello...), rxCCS...)

// rxAlert is a plaintext fatal alert (handshake_failure).
var rxAlert = []byte{0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28}

// rxReadRecord reads one TLS record.
func rxReadRecord(c net.Conn) ([]byte, error) {
	h := make([]byte, 5)
	if _, err := io.ReadFull(c, h); err != nil {
		return nil, err
	}
	body := make([]byte, int(h[3])<<8|int(h[4]))
	if _, err := io.ReadFull(c, body); err != nil {
		return nil, err
	}
	return append(h, body...), nil
}

// rxTLSServer reads the ClientHello, waits delay, answers a ServerHello, then echoes.
func rxTLSServer(delay time.Duration) func(net.Conn) {
	return func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		time.Sleep(delay)
		if _, err := c.Write(rxServerHello); err != nil {
			return
		}
		_, _ = io.Copy(c, c)
	}
}

// rxAlertServer reads the ClientHello and answers an alert, then waits.
func rxAlertServer(c net.Conn) {
	if _, err := rxReadRecord(c); err != nil {
		return
	}
	_, _ = c.Write(rxAlert)
	_, _ = io.Copy(io.Discard, c)
}

// rxNode2 is a fake node whose dial sees the metadata.
type rxNode2 struct {
	*rxFakeProxy
	dials   atomic.Int32
	starts  chan time.Time // every dial's start, when set
	dial    func(ctx context.Context, m *C.Metadata) (net.Conn, error)
	listen  func(ctx context.Context, m *C.Metadata) (C.PacketConn, error)
	noUDP   bool
	lastCtx atomic.Pointer[context.Context] // of the last dial
}

func (n *rxNode2) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	n.dials.Add(1)
	n.lastCtx.Store(&ctx)
	if n.starts != nil {
		select {
		case n.starts <- time.Now():
		default:
		}
	}
	nc, err := n.dial(ctx, m)
	if err != nil {
		return nil, err
	}
	if cc, ok := nc.(C.Conn); ok {
		return cc, nil
	}
	return outbound.NewConn(nc, &rxE2ENode{Direct: outbound.NewDirect(), name: n.name}), nil
}

func (n *rxNode2) ListenPacketContext(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
	n.dials.Add(1)
	return n.listen(ctx, m)
}

func (n *rxNode2) SupportUDP() bool { return !n.noUDP }

func rxLeaf(name string, dial func(ctx context.Context, m *C.Metadata) (net.Conn, error), delays ...uint16) *rxNode2 {
	return &rxNode2{rxFakeProxy: rxNode(name, delays...), dial: dial}
}

func rxTo(addr string) func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
	return func(ctx context.Context, _ *C.Metadata) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
}

func rxRefused(context.Context, *C.Metadata) (net.Conn, error) {
	return nil, errors.New("connection refused")
}

func rxDialHang(ctx context.Context, _ *C.Metadata) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// rxStuckWrite connects to a peer that never reads: the replay write blocks.
func rxStuckWrite(closed *atomic.Bool) func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
	return func(context.Context, *C.Metadata) (net.Conn, error) {
		a, b := net.Pipe() // b never reads: a write on a blocks until a deadline or close
		return &rxClosedConn{Conn: a, closed: closed, peer: b}, nil
	}
}

type rxClosedConn struct {
	net.Conn
	closed *atomic.Bool
	peer   net.Conn
}

func (c *rxClosedConn) Close() error {
	c.closed.Store(true)
	if c.peer != nil {
		_ = c.peer.Close()
	}
	return c.Conn.Close()
}

// rxGroupMember is a fallback member that is a group: health state from rxFakeProxy,
// everything else from the group.
type rxGroupMember struct {
	*rxFakeProxy
	g C.ProxyAdapter
}

func (m *rxGroupMember) Adapter() C.ProxyAdapter { return m.g }
func (m *rxGroupMember) DialContext(ctx context.Context, md *C.Metadata) (C.Conn, error) {
	return m.g.DialContext(ctx, md)
}
func (m *rxGroupMember) ListenPacketContext(ctx context.Context, md *C.Metadata) (C.PacketConn, error) {
	return m.g.ListenPacketContext(ctx, md)
}
func (m *rxGroupMember) SupportUDP() bool                          { return m.g.SupportUDP() }
func (m *rxGroupMember) Unwrap(md *C.Metadata, touch bool) C.Proxy { return m.g.Unwrap(md, touch) }
func (m *rxGroupMember) Type() C.AdapterType                       { return m.g.Type() }

// rxInner is an rx url-test (failover on) of the given nodes, as a fallback member.
func rxInner(t *testing.T, name string, nodes ...C.Proxy) (*URLTest, *rxGroupMember) {
	t.Helper()
	g, err := NewURLTest(GroupCommonOption{Name: name, URL: rxTestURL, TestTimeout: 200},
		URLTestOption{Failover: true, FailoverTimeout: 500, ScoreWindow: 10}, rxNode("COMPATIBLE"),
		[]P.ProxyProvider{&rxFakeProvider{proxies: nodes, version: 1}})
	require.NoError(t, err)
	return g, &rxGroupMember{rxFakeProxy: rxNode(name, 100), g: g}
}

// rxFast is the relay timing of the tests: T0 150 ms, steps of 100 ms, plan 600 ms.
var rxFast = rxTiming{t0Min: 100 * time.Millisecond, t0Max: 150 * time.Millisecond, step: 100 * time.Millisecond, deadline: 600 * time.Millisecond}

// rxFbGroup is a fallback with the given rx options over members; the scheduler is off
// and probes fail unless the test sets s.probe.
func rxFbGroup(t *testing.T, opt FallbackOption, members ...C.Proxy) (*Fallback, *rxFb) {
	t.Helper()
	f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, TestTimeout: 2000},
		opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: members, version: 1}})
	require.NoError(t, err)
	s := f.rx.st
	require.NotNil(t, s)
	s.timing = rxFast
	s.noScheduler = true
	s.probe = func(ctx context.Context, p C.Proxy, _ time.Duration) (uint16, error) {
		return 0, errors.New("no probe in this test")
	}
	t.Cleanup(func() {
		f.RXRetire()
		s.wg.Wait()
	})
	return f, s
}

// rxExchangeTLS writes the hello (in pieces when split) and reads the ServerHello.
func rxExchangeTLS(t *testing.T, c net.Conn, hello []byte, split int, within time.Duration) ([]byte, error) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(within))
	defer func() { _ = c.SetDeadline(time.Time{}) }()
	if split > 0 && split < len(hello) {
		if _, err := c.Write(hello[:split]); err != nil {
			return nil, err
		}
		hello = hello[split:]
	}
	if _, err := c.Write(hello); err != nil {
		return nil, err
	}
	got := make([]byte, len(rxServerHello))
	_, err := io.ReadFull(c, got)
	return got, err
}

// rxGoroutines waits for the goroutine count to fall back to base.
func rxGoroutines(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= base {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Fatalf("goroutines: %d, want <= %d\n%s", n, base, buf)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// rxMetaHost is a TCP metadata to host:443.
func rxMetaHost(t *testing.T, host string) *C.Metadata {
	m := &C.Metadata{NetWork: C.TCP}
	require.NoError(t, m.SetRemoteAddress(host+":443"))
	return m
}

// rxState returns a member's state and whether it is being verified.
func rxState(s *rxFb, p C.Proxy) (rxMemberState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.peekLocked(p); m != nil {
		return m.state, m.verifying
	}
	return rxUnknown, false
}

func rxAvoided(s *rxFb, p C.Proxy, target string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.avoidedLocked(target, p.Name(), s.now())
}

func rxAvoidEntries(s *rxFb) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, m := range s.avoid {
		n += len(m)
	}
	return n
}

func rxWaitingOuter(s *rxFb) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, set := range s.waiting {
		n += len(set)
	}
	return n
}

// rxClock is a settable virtual clock.
type rxClock struct {
	mu  sync.Mutex
	now time.Time
}

func newRXClock() *rxClock { return &rxClock{now: time.Date(2026, 12, 10, 20, 40, 0, 0, time.Local)} }

func (c *rxClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *rxClock) Add(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *rxClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}
