package outboundgroup

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxFoE2ENode is DIRECT with a name. When silent is set it connects to that address (a
// server that accepts and never answers) instead of the destination; with early it
// returns a connection that needs a handshake on its first write, like VLESS.
type rxFoE2ENode struct {
	*outbound.Direct
	name   string
	early  bool
	silent atomic.Value // string
	dials  atomic.Int32
}

func (n *rxFoE2ENode) Name() string { return n.name }
func (n *rxFoE2ENode) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	n.dials.Add(1)
	if addr, _ := n.silent.Load().(string); addr != "" {
		m2 := *m
		if err := m2.SetRemoteAddress(addr); err != nil {
			return nil, err
		}
		m = &m2
	}
	c, err := n.Direct.DialContext(ctx, m)
	if err != nil || !n.early {
		return c, err
	}
	return &rxEarlyConn{Conn: c}, nil
}

type rxEarlyConn struct {
	C.Conn
	written atomic.Bool
}

func (c *rxEarlyConn) NeedHandshake() bool { return !c.written.Load() }
func (c *rxEarlyConn) Write(b []byte) (int, error) {
	c.written.Store(true)
	return c.Conn.Write(b)
}
func (c *rxEarlyConn) WriteBuffer(buffer *buf.Buffer) error {
	c.written.Store(true)
	return c.Conn.WriteBuffer(buffer)
}
func (c *rxEarlyConn) Upstream() any           { return c.Conn }
func (c *rxEarlyConn) ReaderReplaceable() bool { return true }
func (c *rxEarlyConn) WriterReplaceable() bool { return c.written.Load() }

// rxTunnel is tunnel.handleTCPConn's data path: peek, dial, write the peeked bytes when
// the connection needs a handshake, track, relay.
func rxTunnel(proxy C.ProxyAdapter, m *C.Metadata, in net.Conn, sawHandshake *atomic.Bool) error {
	conn := N.NewBufferedConn(in)
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _ = conn.Peek(1)
	_ = conn.SetReadDeadline(time.Time{})

	ctx, cancel := context.WithTimeout(context.Background(), C.DefaultTCPTimeout)
	defer cancel()
	remote, err := proxy.DialContext(ctx, m)
	if err != nil {
		return err
	}
	var peekLen int
	if N.NeedHandshake(remote) {
		sawHandshake.Store(true)
		peek, _ := conn.Peek(conn.Buffered())
		if _, err := remote.Write(peek); err != nil {
			_ = remote.Close()
			return err
		}
		peekLen = len(peek)
		_, _ = conn.Discard(peekLen)
	}
	tracked := statistic.NewTCPTracker(remote, statistic.DefaultManager, m, nil, int64(peekLen), 0, true)
	defer tracked.Close()
	N.Relay(conn, tracked)
	return nil
}

func rxPair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err = net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	server = <-accepted
	require.NotNil(t, server)
	return client, server
}

// rxGet does count HTTPS requests on one connection and returns the bodies.
func rxGet(c net.Conn, count int) ([]string, error) {
	tc := tls.Client(c, &tls.Config{InsecureSkipVerify: true, ServerName: "example.com"})
	_ = tc.SetDeadline(time.Now().Add(3 * time.Second))
	if err := tc.Handshake(); err != nil {
		return nil, err
	}
	br := bufio.NewReader(tc)
	var bodies []string
	for i := 0; i < count; i++ {
		req, _ := http.NewRequest(http.MethodGet, "https://example.com/", nil)
		if err := req.Write(tc); err != nil {
			return bodies, err
		}
		resp, err := http.ReadResponse(br, req)
		if err != nil {
			return bodies, err
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return bodies, err
		}
		bodies = append(bodies, string(body))
	}
	return bodies, nil
}

// A node that accepts and never answers, through real DIRECT dials, a TLS server and
// tunnel's relay path: fails without failover, works with it.
func TestRXFailoverE2E(t *testing.T) {
	health := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer health.Close()
	url := health.URL + "/generate_204"
	site := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello"))
	}))
	defer site.Close()
	hole := rxServe(t, rxBlackhole)

	for _, tc := range []struct {
		name            string
		failover, early bool
	}{
		{"failover off", false, false},
		{"failover on", true, false},
		{"failover on, early conn", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			na := &rxFoE2ENode{Direct: outbound.NewDirect(), name: "a", early: tc.early}
			nb := &rxFoE2ENode{Direct: outbound.NewDirect(), name: "b", early: tc.early}
			a, b := adapter.NewProxy(na), adapter.NewProxy(nb)
			for _, p := range []C.Proxy{a, b} {
				_, err := p.URLTest(context.Background(), url, nil)
				require.NoError(t, err)
			}
			g, err := NewURLTest(GroupCommonOption{Name: "g", URL: url, TestTimeout: 1000},
				URLTestOption{Failover: tc.failover, FailoverTimeout: 500}, rxNode("COMPATIBLE"),
				[]P.ProxyProvider{rxCompatible(t, "g", url, a, b)})
			require.NoError(t, err)
			first, nFirst, nOther := a, na, nb
			if g.fast(false) == b {
				first, nFirst, nOther = b, nb, na
			}
			nFirst.silent.Store(hole)
			otherBefore := nOther.dials.Load() // the health sample dialed too

			m := &C.Metadata{NetWork: C.TCP}
			require.NoError(t, m.SetRemoteAddress(site.Listener.Addr().String()))
			client, server := rxPair(t)
			defer client.Close()
			var sawHandshake atomic.Bool
			done := make(chan error, 1)
			go func() { done <- rxTunnel(g, m, server, &sawHandshake) }()

			start := time.Now()
			bodies, err := rxGet(client, 2)
			if !tc.failover {
				assert.Error(t, err)
				assert.Equal(t, otherBefore, nOther.dials.Load())
			} else {
				require.NoError(t, err)
				assert.Equal(t, []string{"hello", "hello"}, bodies)
				assert.Less(t, time.Since(start), 2*time.Second)
				assert.Equal(t, otherBefore+1, nOther.dials.Load())
				rxBlamedForTarget(t, g, first, rxTargetKey(m))
				assert.Equal(t, "127.0.0.0/24", rxTargetKey(m))
				assert.Equal(t, first.Name(), g.fast(false).Name(), "one target does not move the group")
			}
			assert.Equal(t, tc.early, sawHandshake.Load(), "NeedHandshake reaches tunnel through the wrapper")
			_ = client.Close()
			select {
			case err := <-done:
				assert.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("relay did not end after the client closed")
			}
			if !tc.failover {
				return
			}
			assert.Equal(t, 0, rxWaiting(g))

			// the next connection to that target goes straight to the other node
			firstBefore, otherBefore := nFirst.dials.Load(), nOther.dials.Load()
			client2, server2 := rxPair(t)
			defer client2.Close()
			done2 := make(chan error, 1)
			go func() { done2 <- rxTunnel(g, m, server2, &sawHandshake) }()
			start = time.Now()
			bodies, err = rxGet(client2, 1)
			require.NoError(t, err)
			assert.Equal(t, []string{"hello"}, bodies)
			assert.Less(t, time.Since(start), 400*time.Millisecond, "no wait for the 500 ms timer")
			assert.Equal(t, firstBefore, nFirst.dials.Load(), "the blamed node is not dialed")
			assert.Equal(t, otherBefore+1, nOther.dials.Load())
			assert.Equal(t, first.Name(), g.fast(false).Name(), "the group's choice stays")
			_ = client2.Close()
			select {
			case err := <-done2:
				assert.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("relay did not end after the client closed")
			}
		})
	}
}
