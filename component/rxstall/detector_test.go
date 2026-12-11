package rxstall

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

type feed struct {
	t  *testing.T
	d  *Detector
	at time.Time
}

func newFeed(t *testing.T) *feed { return &feed{t: t, d: New(DefaultParams()), at: t0} }

func (f *feed) step(conns ...Sample) []Event {
	f.at = f.at.Add(time.Second)
	return f.d.Step(f.at, conns)
}

func conn(id string, up, down int64, host string, chains ...string) Sample {
	if chains == nil {
		// flat: one pair (rx8k keys every adjacent pair of a chain; keying_test.go)
		chains = []string{"member", "group"}
	}
	return Sample{ID: id, Up: up, Down: down, Chains: chains, Host: host, Port: "443", Network: "tcp"}
}

func kinds(evs []Event) []EventKind {
	var k []EventKind
	for _, e := range evs {
		k = append(k, e.Kind)
	}
	return k
}

func TestPMTULike(t *testing.T) {
	f := newFeed(t)
	f.step(conn("a", 100, 5000, "x.example.com"))
	assert.Empty(t, f.step(conn("a", 500, 5000, "x.example.com"))) // request, pending from here
	var got []Event
	n := 0
	for ; n < 10 && len(got) == 0; n++ {
		got = f.step(conn("a", 500, 5000, "x.example.com"))
	}
	require.Len(t, got, 1)
	assert.Equal(t, Unanswered, got[0].Kind)
	assert.Equal(t, 4*time.Second, got[0].Wait)
	assert.Equal(t, "example.com", got[0].TargetKey)
	assert.Empty(t, f.step(conn("a", 500, 5000, "x.example.com"))) // once per episode
	cl := f.step()
	require.Equal(t, []EventKind{ClosedUnanswered}, kinds(cl))
	assert.Equal(t, 0, f.d.Live())
}

func TestLongUploadNoEvent(t *testing.T) {
	f := newFeed(t)
	f.step(conn("a", 100, 5000, "x.example.com"))
	up := int64(100)
	for i := 0; i < 10; i++ {
		up += 100000
		assert.Empty(t, f.step(conn("a", up, 5000, "x.example.com")))
	}
	assert.Empty(t, f.step(conn("a", up, 6000, "x.example.com")))
	assert.Empty(t, f.step(conn("a", up, 6000, "x.example.com")))
	assert.Empty(t, f.step())
}

func TestFreshConnectionNoData(t *testing.T) {
	f := newFeed(t)
	f.step(conn("a", 0, 0, "x.example.com"))
	f.step(conn("a", 300, 0, "x.example.com"))
	for i := 0; i < 10; i++ {
		assert.Empty(t, f.step(conn("a", 300, 0, "x.example.com")))
	}
	assert.Empty(t, f.step())
}

func TestFirstSampleBaseline(t *testing.T) {
	f := newFeed(t)
	assert.Empty(t, f.step(conn("a", 900, 900, "x.example.com")))
	for i := 0; i < 10; i++ {
		assert.Empty(t, f.step(conn("a", 900, 900, "x.example.com")))
	}
}

func TestLongPollLearnsSlowHost(t *testing.T) {
	f := newFeed(t)
	h := "push.slow.example"
	f.step(conn("a", 100, 5000, h), conn("b", 100, 5000, h))
	f.step(conn("a", 200, 5000, h))
	var un []Event
	for i := 0; i < 5; i++ {
		un = append(un, f.step(conn("a", 200, 5000, h))...)
	}
	require.Len(t, un, 1)
	assert.False(t, un[0].KnownSlow)
	var late []Event
	for i := 0; i < 25 && len(late) == 0; i++ {
		late = f.step(conn("a", 200, 5000, h))
	}
	late = f.step(conn("a", 200, 7000, h))
	require.Equal(t, []EventKind{LateAnswer}, kinds(late))
	assert.GreaterOrEqual(t, late[0].Wait, 25*time.Second)
	assert.Equal(t, 1, f.d.SlowHosts())
	// next episode on a different connection to the same host
	f.step(conn("b", 100, 5000, h))
	f.step(conn("b", 200, 5000, h))
	var evs []Event
	for i := 0; i < 5; i++ {
		evs = append(evs, f.step(conn("b", 200, 5000, h))...)
	}
	require.Len(t, evs, 1)
	assert.Equal(t, Unanswered, evs[0].Kind)
	assert.True(t, evs[0].KnownSlow)
	assert.Empty(t, f.d.agg, "known-slow is not aggregated")
}

func TestSlowExpiryAndCap(t *testing.T) {
	p := DefaultParams()
	p.MaxSlow = 3
	d := New(p)
	for i, h := range []string{"a", "b", "c", "d"} {
		d.markSlow(h, "443", t0.Add(time.Duration(i)*time.Second))
	}
	assert.Equal(t, 3, d.SlowHosts())
	assert.False(t, d.isSlow("a", "443", t0.Add(5*time.Second)))
	assert.True(t, d.isSlow("d", "443", t0.Add(5*time.Second)))
	d.expireSlow(t0.Add(2 * time.Hour))
	assert.Equal(t, 0, d.SlowHosts())
}

// stall drives a request that gets no answer on the given connections and returns the events.
func stall(f *feed, hosts map[string]string, chains []string) []Event {
	var base, req, idle []Sample
	for id, h := range hosts {
		base = append(base, conn(id, 100, 5000, h, chains...))
		req = append(req, conn(id, 300, 5000, h, chains...))
		idle = append(idle, conn(id, 300, 5000, h, chains...))
	}
	f.step(base...)
	f.step(req...)
	var evs []Event
	for i := 0; i < 5; i++ {
		evs = append(evs, f.step(idle...)...)
	}
	return evs
}

func aggs(evs []Event) (n int, last *AggInfo) {
	for _, e := range evs {
		if e.Kind == Aggregate {
			n++
			last = e.Agg
		}
	}
	return
}

func TestAggregateTwoDomains(t *testing.T) {
	f := newFeed(t)
	evs := stall(f, map[string]string{"a": "x.one.com", "b": "y.two.org"}, nil)
	n, a := aggs(evs)
	require.Equal(t, 1, n)
	assert.Equal(t, "member", a.Member)
	assert.Equal(t, "group", a.Group)
	assert.Equal(t, []string{"one.com", "two.org"}, a.Targets)
	assert.Equal(t, 2, a.Conns)
	// not again until the window has cleared
	more := stall(f, map[string]string{"c": "z.three.net"}, nil)
	n, _ = aggs(more)
	assert.Equal(t, 0, n)
	for i := 0; i < 40; i++ {
		f.step()
	}
	evs = stall(f, map[string]string{"d": "x.one.com", "e": "y.two.org"}, nil)
	n, _ = aggs(evs)
	assert.Equal(t, 1, n)
}

func TestAggregateSameDomainNot(t *testing.T) {
	f := newFeed(t)
	evs := stall(f, map[string]string{"a": "x.one.com", "b": "y.one.com", "c": "one.com"}, nil)
	n, _ := aggs(evs)
	assert.Equal(t, 0, n)
}

func TestAggregateIPs(t *testing.T) {
	f := newFeed(t)
	n, _ := aggs(stall(f, map[string]string{"a": "1.1.1.1", "b": "1.1.1.9", "c": "1.1.1.77"}, nil))
	assert.Equal(t, 0, n, "same /24")
	f = newFeed(t)
	n, a := aggs(stall(f, map[string]string{"a": "1.1.1.1", "b": "2.2.2.2"}, nil))
	assert.Equal(t, 0, n, "two IPs are below the threshold")
	_ = a
	f = newFeed(t)
	n, a = aggs(stall(f, map[string]string{"a": "1.1.1.1", "b": "2.2.2.2", "c": "3.3.3.3"}, nil))
	require.Equal(t, 1, n)
	assert.Equal(t, []string{"1.1.1.0/24", "2.2.2.0/24", "3.3.3.0/24"}, a.Targets)
}

func TestAggregatePerMember(t *testing.T) {
	f := newFeed(t)
	evs := stall(f, map[string]string{"a": "x.one.com"}, []string{"l", "m1", "g"})
	evs = append(evs, stall(f, map[string]string{"b": "y.two.org"}, []string{"l", "m2", "g"})...)
	n, _ := aggs(evs)
	assert.Equal(t, 0, n)
}

func TestAggregateWindowExpiry(t *testing.T) {
	f := newFeed(t)
	stall(f, map[string]string{"a": "x.one.com"}, nil)
	for i := 0; i < 40; i++ {
		f.step()
	}
	n, _ := aggs(stall(f, map[string]string{"b": "y.two.org"}, nil))
	assert.Equal(t, 0, n, "the first event left the window")
}

func TestClosedAfterShortReply(t *testing.T) {
	f := newFeed(t)
	f.step(conn("a", 100, 5000, "x.example.com"))
	f.step(conn("a", 300, 5000, "x.example.com"))
	f.step(conn("a", 300, 5800, "x.example.com"))
	for i := 0; i < 5; i++ {
		f.step(conn("a", 300, 5800, "x.example.com"))
	}
	assert.Equal(t, []EventKind{ClosedAfterShortReply}, kinds(f.step()))
	assert.Empty(t, f.d.agg)
	// a big reply is not short
	f = newFeed(t)
	f.step(conn("a", 100, 5000, "x.example.com"))
	f.step(conn("a", 300, 5000, "x.example.com"))
	f.step(conn("a", 300, 500000, "x.example.com"))
	for i := 0; i < 5; i++ {
		f.step(conn("a", 300, 500000, "x.example.com"))
	}
	assert.Empty(t, f.step())
}

func TestNonTCPIgnored(t *testing.T) {
	f := newFeed(t)
	u := conn("a", 100, 5000, "x.example.com")
	u.Network = "udp"
	f.step(u)
	assert.Equal(t, 0, f.d.Live())
}

func TestStateDropped(t *testing.T) {
	f := newFeed(t)
	for i := 0; i < 100; i++ {
		f.step(conn("a"+string(rune('a'+i%26)), 1, 1, "h.example.com"))
	}
	f.step()
	assert.Equal(t, 0, f.d.Live())
}

func TestTargetKeyParity(t *testing.T) {
	// the same rule and inputs as adapter/outboundgroup rxTargetKey (Host set, else DstIP as Host)
	for _, c := range []struct {
		host, want string
		ip         bool
	}{
		{"www.Example.COM.", "example.com", false},
		{"a.b.example.co.uk", "example.co.uk", false},
		{"example.com", "example.com", false},
		{"localhost", "localhost", false},
		{"com", "com", false},
		{"1.2.3.4", "1.2.3.0/24", true},
		{"::ffff:1.2.3.4", "1.2.3.0/24", true},
		{"2001:db8:1:2:3:4:5:6", "2001:db8:1::/48", true},
		{"fe80::1%eth0", "fe80::/48", true},
		{"", "", false},
	} {
		k, ip := TargetKey(c.host)
		assert.Equal(t, c.want, k, c.host)
		assert.Equal(t, c.ip, ip, c.host)
	}
}

func BenchmarkStep2000(b *testing.B) {
	d := New(DefaultParams())
	conns := make([]Sample, 2000)
	for i := range conns {
		conns[i] = Sample{ID: string(rune('a'+i%26)) + "-id-" + time.Duration(i).String(), Up: 100, Down: 5000, Chains: []string{"l", "m", "g"}, Host: "x.example.com", Port: "443", Network: "tcp"}
	}
	now := t0
	d.Step(now, conns)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now = now.Add(time.Second)
		for j := range conns {
			if j%10 == 0 {
				conns[j].Down += 1000
			}
		}
		d.Step(now, conns)
	}
}
