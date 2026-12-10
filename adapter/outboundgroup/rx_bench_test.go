package outboundgroup

import (
	"context"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// The common path (the first route answers in time): dial, ClientHello, ServerHello,
// close, for upstream's fallback, rx7's url-test failover wrapper and rx8's outer
// coordinator (over plain nodes and over an rx url-test member, the real setup). The
// local TLS-like server and the TCP stack cost the same in every variant; the
// difference is the wrapper's.
//
//	go test -run '^$' -bench BenchmarkRXCommonPath -benchmem ./adapter/outboundgroup/
func BenchmarkRXCommonPath(b *testing.B) {
	ok := rxServeB(b)
	hello := rxClientHello(false, 0)
	reply := make([]byte, len(rxServerHello))
	run := func(b *testing.B, p C.ProxyAdapter) {
		b.ReportAllocs()
		meta := &C.Metadata{NetWork: C.TCP}
		_ = meta.SetRemoteAddress("example.com:443")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m := *meta
			c, err := p.DialContext(context.Background(), &m)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := c.Write(hello); err != nil {
				b.Fatal(err)
			}
			if _, err := c.Read(reply); err != nil {
				b.Fatal(err)
			}
			_ = c.Close()
		}
	}
	fb := func(b *testing.B, opt FallbackOption, members ...C.Proxy) *Fallback {
		f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, TestTimeout: 2000},
			opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: members, version: 1}})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(f.RXRetire)
		return f
	}
	ut := func(b *testing.B, name string, opt URLTestOption, nodes ...C.Proxy) *URLTest {
		g, err := NewURLTest(GroupCommonOption{Name: name, URL: rxTestURL, TestTimeout: 200},
			opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: nodes, version: 1}})
		if err != nil {
			b.Fatal(err)
		}
		return g
	}

	b.Run("upstream-fallback", func(b *testing.B) {
		run(b, fb(b, FallbackOption{}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 100)))
	})
	b.Run("upstream-urltest", func(b *testing.B) {
		run(b, ut(b, "g", URLTestOption{}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 200)))
	})
	b.Run("rx7-urltest-failover", func(b *testing.B) {
		run(b, ut(b, "g", URLTestOption{Failover: true, FailoverTimeout: 1500}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 200)))
	})
	b.Run("rx8-fallback-plain-members", func(b *testing.B) {
		run(b, fb(b, FallbackOption{Failover: true, Degrade: true}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 100)))
	})
	b.Run("rx8-fallback-urltest-member", func(b *testing.B) {
		inner := ut(b, "m1", URLTestOption{Failover: true, FailoverTimeout: 1500}, rxLeaf("l1", rxTo(ok), 100), rxLeaf("l2", rxTo(ok), 200))
		m1 := &rxGroupMember{rxFakeProxy: rxNode("m1", 100), g: inner}
		run(b, fb(b, FallbackOption{Failover: true, Degrade: true}, m1, rxLeaf("m2", rxTo(ok), 100)))
	})
}

// rxServeB is rxServe for benchmarks.
func rxServeB(b *testing.B) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go rxTLSServer(0)(c)
		}
	}()
	b.Cleanup(func() { _ = l.Close() })
	return l.Addr().String()
}

// TestRXRetainedPerConn reports the heap an established connection keeps (after its
// handshake, while it stays open) and the goroutines it holds, per variant. The local
// server and the TCP stack keep the same in every variant.
func TestRXRetainedPerConn(t *testing.T) {
	if testing.Short() {
		t.Skip("measurement")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if _, err := rxReadRecord(c); err != nil {
					return
				}
				_, _ = c.Write(rxServerHello)
				var b [64]byte
				for {
					if _, err := c.Read(b[:]); err != nil {
						return
					}
				}
			}()
		}
	}()
	ok := ln.Addr().String()
	const n = 400
	measure := func(p C.ProxyAdapter) (heap float64, goroutines float64) {
		hello := rxClientHello(false, 0)
		conns := make([]C.Conn, 0, n)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		g0 := runtime.NumGoroutine()
		for i := 0; i < n; i++ {
			m := &C.Metadata{NetWork: C.TCP}
			_ = m.SetRemoteAddress("example.com:443")
			c, err := p.DialContext(context.Background(), m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Write(hello); err != nil {
				t.Fatal(err)
			}
			reply := make([]byte, len(rxServerHello))
			if _, err := io.ReadFull(c, reply); err != nil {
				t.Fatal(err)
			}
			conns = append(conns, c)
		}
		time.Sleep(200 * time.Millisecond) // short-lived goroutines end
		runtime.GC()
		runtime.ReadMemStats(&after)
		g1 := runtime.NumGoroutine()
		for _, c := range conns {
			_ = c.Close()
		}
		return float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / n, float64(g1-g0) / n
	}
	fb := func(opt FallbackOption, members ...C.Proxy) *Fallback {
		f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, TestTimeout: 2000},
			opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: members, version: 1}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.RXRetire)
		return f
	}
	ut := func(name string, opt URLTestOption, nodes ...C.Proxy) *URLTest {
		g, err := NewURLTest(GroupCommonOption{Name: name, URL: rxTestURL, TestTimeout: 200},
			opt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: nodes, version: 1}})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	for _, v := range []struct {
		name string
		p    func() C.ProxyAdapter
	}{
		{"upstream fallback", func() C.ProxyAdapter {
			return fb(FallbackOption{}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 100))
		}},
		{"rx7 url-test failover", func() C.ProxyAdapter {
			return ut("g", URLTestOption{Failover: true, FailoverTimeout: 1500}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 200))
		}},
		{"rx8 fallback (plain members)", func() C.ProxyAdapter {
			return fb(FallbackOption{Failover: true, Degrade: true}, rxLeaf("a", rxTo(ok), 100), rxLeaf("b", rxTo(ok), 100))
		}},
		{"rx8 fallback (url-test member)", func() C.ProxyAdapter {
			inner := ut("m1", URLTestOption{Failover: true, FailoverTimeout: 1500}, rxLeaf("l1", rxTo(ok), 100), rxLeaf("l2", rxTo(ok), 200))
			return fb(FallbackOption{Failover: true, Degrade: true}, &rxGroupMember{rxFakeProxy: rxNode("m1", 100), g: inner}, rxLeaf("m2", rxTo(ok), 100))
		}},
	} {
		heap, g := measure(v.p())
		t.Logf("%-32s retained %6.0f B/conn, %4.2f goroutines/conn (incl. the server's 1)", v.name, heap, g)
	}
}
