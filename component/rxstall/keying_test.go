package rxstall

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Codex review: the members of a flat fallback group are the chain's leaves. One stalled
// domain via [node-a, fallback] and another via [node-b, fallback] are one target each
// on two different members: no aggregate.
func TestRXStallFlatGroupMembersDoNotShareAggregate(t *testing.T) {
	f := newFeed(t)
	evs := stall(f, map[string]string{"a": "x.one.com"}, []string{"node-a", "fallback"})
	evs = append(evs, stall(f, map[string]string{"b": "y.two.org"}, []string{"node-b", "fallback"})...)
	n, _ := aggs(evs)
	assert.Equal(t, 0, n)
}

// A nested member (a url-test in a fallback): its nodes' stalls are the url-test's, the
// member of the fallback. The aggregate is of the pair (url-test, fallback), and of the
// fallback as a member of the rule's group; a node within the url-test, with one target
// each, has none.
func TestRXStallNestedMemberAggregates(t *testing.T) {
	f := newFeed(t)
	evs := stall(f, map[string]string{"a": "x.one.com"}, []string{"l1", "ut", "fb", "rule-group"})
	evs = append(evs, stall(f, map[string]string{"b": "y.two.org"}, []string{"l2", "ut", "fb", "rule-group"})...)
	var got []AggInfo
	for _, e := range evs {
		if e.Kind == Aggregate {
			got = append(got, *e.Agg)
		}
	}
	reqs := []AggConn{{ID: "a", Target: "one.com", Leaf: "l1"}, {ID: "b", Target: "two.org", Leaf: "l2"}}
	assert.Equal(t, []AggInfo{
		{Member: "ut", Group: "fb", Conns: 2, Targets: []string{"one.com", "two.org"}, Events: reqs},
		{Member: "fb", Group: "rule-group", Conns: 2, Targets: []string{"one.com", "two.org"}, Events: reqs},
	}, got, "by group, then member; each request with its leaf")
	// the same member under another rule's group: (ut, fb) goes on, it fired already
	more := stall(f, map[string]string{"c": "z.three.net"}, []string{"l1", "ut", "fb", "other-rule-group"})
	got = nil
	for _, e := range more {
		if e.Kind == Aggregate {
			got = append(got, *e.Agg)
		}
	}
	assert.Equal(t, []AggInfo{{Member: "l1", Group: "ut", Conns: 2, Targets: []string{"one.com", "three.net"},
		Events: []AggConn{{ID: "a", Target: "one.com", Leaf: "l1"}, {ID: "c", Target: "three.net", Leaf: "l1"}}}}, got,
		"only node l1 within ut reaches two targets now")
}

// Every adjacent pair of a chain is a key: a fallback inside a fallback gets its own.
func TestRXStallPairs(t *testing.T) {
	assert.Nil(t, pairs(nil))
	assert.Nil(t, pairs([]string{"node"}))
	assert.Equal(t, []Pair{{"n", "fb"}}, pairs([]string{"n", "fb"}))
	assert.Equal(t, []Pair{{"n", "ut"}, {"ut", "fb"}, {"fb", "sel"}}, pairs([]string{"n", "ut", "fb", "sel"}))
}

// Pending: per pair, the targets of connections unanswered right now - reported
// Unanswered and not answered or closed since, the host not known-slow; distinct, sorted.
func TestRXStallPending(t *testing.T) {
	f := newFeed(t)
	assert.Nil(t, f.d.Pending(f.at))
	ch := []string{"node-a", "ut", "fb"}
	stall(f, map[string]string{"a": "x.two.org", "b": "y.one.com", "c": "z.one.com"}, ch)
	assert.Equal(t, map[Pair][]string{{"node-a", "ut"}: {"one.com", "two.org"}, {"ut", "fb"}: {"one.com", "two.org"}}, pendTargets(f.d.Pending(f.at)))
	// b answered late, c closed: one.com is gone only when neither hangs on it
	f.step(conn("a", 300, 5000, "x.two.org", ch...), conn("b", 300, 9000, "y.one.com", ch...), conn("c", 300, 5000, "z.one.com", ch...))
	assert.Equal(t, []string{"one.com", "two.org"}, f.d.Pending(f.at)[Pair{"ut", "fb"}].Targets, "c still hangs on one.com")
	f.step(conn("a", 300, 5000, "x.two.org", ch...), conn("b", 300, 9000, "y.one.com", ch...))
	assert.Equal(t, []string{"two.org"}, f.d.Pending(f.at)[Pair{"ut", "fb"}].Targets)
	// y.one.com answered late: known-slow from then on; a new request to it that hangs is not listed
	f.step(conn("a", 300, 5000, "x.two.org", ch...), conn("b", 600, 9000, "y.one.com", ch...))
	for i := 0; i < 5; i++ {
		f.step(conn("a", 300, 5000, "x.two.org", ch...), conn("b", 600, 9000, "y.one.com", ch...))
	}
	assert.Equal(t, []string{"two.org"}, f.d.Pending(f.at)[Pair{"ut", "fb"}].Targets, "known-slow")
	f.step()
	assert.Nil(t, f.d.Pending(f.at), "all closed")
}

// Only what is unanswered right now: requests answered in time are not listed, nor one
// answered late - here with known-slow learning off (SlowHostTTL 0), so that it is the
// answer, not the host's known-slow mark, that takes it off the list.
func TestRXStallPendingIsCurrent(t *testing.T) {
	p := DefaultParams()
	p.SlowHostTTL = 0
	f := &feed{t: t, d: New(p), at: t0}
	ch := []string{"m", "fb"}
	f.step(conn("a", 100, 5000, "a.one.com", ch...), conn("b", 100, 5000, "b.two.org", ch...))
	f.step(conn("a", 300, 5000, "a.one.com", ch...), conn("b", 300, 5000, "b.two.org", ch...))
	for i := 0; i < 2; i++ { // answered within TU: never unanswered
		f.step(conn("a", 300, 6000, "a.one.com", ch...), conn("b", 300, 6000, "b.two.org", ch...))
	}
	assert.Nil(t, f.d.Pending(f.at), "answered in time")
	f.step(conn("a", 500, 6000, "a.one.com", ch...), conn("b", 500, 6000, "b.two.org", ch...))
	for i := 0; i < 5; i++ {
		f.step(conn("a", 500, 6000, "a.one.com", ch...), conn("b", 500, 6000, "b.two.org", ch...))
	}
	require.Equal(t, []string{"one.com", "two.org"}, f.d.Pending(f.at)[Pair{"m", "fb"}].Targets)
	f.step(conn("a", 500, 9000, "a.one.com", ch...), conn("b", 500, 6000, "b.two.org", ch...))
	assert.False(t, f.d.isSlow("a.one.com", "443", f.at), "no known-slow mark")
	assert.Equal(t, []string{"two.org"}, f.d.Pending(f.at)[Pair{"m", "fb"}].Targets, "a answered late")
}

// The hub: the sink gets what is delivered; Pending reads the published snapshot.
func TestRXStallHub(t *testing.T) {
	defer SetSink(nil)
	defer Publish(nil)
	Deliver(Event{Kind: Aggregate}) // no sink: nothing happens
	var got []Event
	SetSink(func(e Event) { got = append(got, e) })
	Deliver(Event{Kind: Aggregate, Agg: &AggInfo{Member: "m", Group: "g"}})
	require.Len(t, got, 1)
	assert.Equal(t, "m", got[0].Agg.Member)

	p := Pair{"m", "g"}
	Publish(map[Pair]*Waiting{p: {Targets: []string{"a.com", "b.com"}}})
	pend := Pending(p)
	assert.Equal(t, []string{"a.com", "b.com"}, pend)
	pend[0] = "changed"
	assert.Equal(t, []string{"a.com", "b.com"}, Pending(p), "a copy")
	assert.Empty(t, Pending(Pair{"other", "g"}))
	Publish(nil)
	assert.Empty(t, Pending(p))
}

// pendTargets is Pending as targets only, per pair.
func pendTargets(w map[Pair]*Waiting) map[Pair][]string {
	if w == nil {
		return nil
	}
	out := map[Pair][]string{}
	for p, pw := range w {
		out[p] = pw.Targets
	}
	return out
}

// rx8k (closing, §20): Pending also lists each pair's connections unanswered right now,
// by ID, with their target and their download count at the sweep (the closer closes one
// only if it has received nothing since). Not listed: a connection answered in time, an
// idle one, one receiving data, one answered late; a nested chain lists it in each pair.
func TestRXStallPendingConns(t *testing.T) {
	f := newFeed(t)
	flat, nested := []string{"m1", "fb"}, []string{"l1", "m2", "fb"}
	base := []Sample{
		conn("a", 100, 5000, "x.one.com", flat...),   // unanswered
		conn("b", 100, 6000, "y.two.org", flat...),   // unanswered
		conn("c", 100, 5000, "z.three.net", flat...), // idle: no request
		conn("d", 100, 5000, "w.four.com", flat...),  // receiving data
		conn("e", 100, 5000, "v.five.org", nested...),
		conn("g", 100, 5000, "u.six.net", flat...), // answered late
	}
	f.step(base...)
	down := int64(5000)
	at := func(up int64) []Sample {
		down += 1000
		return []Sample{
			conn("a", 100+up, 5000, "x.one.com", flat...), conn("b", 100+up, 6000, "y.two.org", flat...),
			conn("c", 100, 5000, "z.three.net", flat...), conn("d", 100+up, down, "w.four.com", flat...),
			conn("e", 100+up, 5000, "v.five.org", nested...), conn("g", 100+up, 5000, "u.six.net", flat...),
		}
	}
	for i := 0; i < 6; i++ {
		f.step(at(200)...)
	}
	w := f.d.Pending(f.at)
	assert.Equal(t, []string{"one.com", "six.net", "two.org"}, w[Pair{"m1", "fb"}].Targets)
	assert.Equal(t, []Conn{{ID: "a", Target: "one.com", Leaf: "m1", Down: 5000}, {ID: "b", Target: "two.org", Leaf: "m1", Down: 6000}, {ID: "g", Target: "six.net", Leaf: "m1", Down: 5000}},
		w[Pair{"m1", "fb"}].Conns, "by ID; c idle and d receiving data are not listed")
	assert.Equal(t, []Conn{{ID: "e", Target: "five.org", Leaf: "l1", Down: 5000}}, w[Pair{"l1", "m2"}].Conns)
	assert.Equal(t, []Conn{{ID: "e", Target: "five.org", Leaf: "l1", Down: 5000}}, w[Pair{"m2", "fb"}].Conns, "the leaf: the chain's first")
	// g answered late: off the list
	samples := at(200)
	samples[5].Down = 7000
	f.step(samples...)
	w = f.d.Pending(f.at)
	assert.Equal(t, []Conn{{ID: "a", Target: "one.com", Leaf: "m1", Down: 5000}, {ID: "b", Target: "two.org", Leaf: "m1", Down: 6000}}, w[Pair{"m1", "fb"}].Conns)
}

// The hub's closer: CloseUnanswered closes the connections of the published snapshot of
// one pair (none of another's), passing each one's download count at the sweep; those
// the closer does not close (closed already, or received data since) do not count. No
// closer (shadow, off), no snapshot: nothing closed. Twice: the second finds them gone.
func TestRXStallHubClose(t *testing.T) {
	defer SetCloser(nil)
	defer Publish(nil)
	p, q := Pair{"m1", "fb"}, Pair{"m2", "fb"}
	open := map[string]int64{"a": 5000, "b": 6000, "c": 7000, "d": 100, "e": 9000}
	var closed []string
	closer := func(id string, down int64) bool {
		if d, ok := open[id]; !ok || d != down {
			return false
		}
		delete(open, id)
		closed = append(closed, id)
		return true
	}
	Publish(map[Pair]*Waiting{
		p: {Targets: []string{"one.com", "three.net", "two.org"}, Conns: []Conn{
			{ID: "a", Target: "one.com", Down: 5000}, {ID: "b", Target: "two.org", Down: 6000},
			{ID: "c", Target: "one.com", Down: 7000}, {ID: "d", Target: "three.net", Down: 50}, // d: received data since
			{ID: "gone", Target: "three.net", Down: 1},
		}},
		q: {Targets: []string{"four.com"}, Conns: []Conn{{ID: "e", Target: "four.com", Down: 9000}}},
	})
	n, ts := CloseUnanswered(p)
	assert.Zero(t, n, "no closer")
	assert.Nil(t, ts)
	SetCloser(closer)
	n, ts = CloseUnanswered(Pair{"m3", "fb"})
	assert.Zero(t, n, "no such pair")
	n, ts = CloseUnanswered(p)
	assert.Equal(t, 3, n)
	assert.Equal(t, []string{"one.com", "two.org"}, ts, "distinct, sorted, of those closed")
	assert.Equal(t, []string{"a", "b", "c"}, closed)
	n, _ = CloseUnanswered(p)
	assert.Zero(t, n, "twice: harmless")
	assert.Contains(t, open, "e", "the other pair's")
	assert.Contains(t, open, "d")
	Publish(nil)
	n, _ = CloseUnanswered(q)
	assert.Zero(t, n, "no snapshot")
}

// The sampler takes the snapshot every sweep: 2000 connections, none unanswered (the
// usual case: no allocation) and 20 unanswered.
func BenchmarkPending2000(b *testing.B) {
	for _, hanging := range []int{0, 20} {
		b.Run(map[int]string{0: "none", 20: "20 unanswered"}[hanging], func(b *testing.B) {
			d := New(DefaultParams())
			conns := make([]Sample, 2000)
			for i := range conns {
				conns[i] = Sample{ID: string(rune('a'+i%26)) + "-" + time.Duration(i).String(), Up: 100, Down: 5000,
					Chains: []string{"l", "m", "g"}, Host: time.Duration(i%50).String() + ".example.com", Port: "443", Network: "tcp"}
			}
			now := t0
			d.Step(now, conns)
			for i := 0; i < hanging; i++ {
				conns[i].Up += 300
			}
			for i := 0; i < 6; i++ {
				now = now.Add(time.Second)
				d.Step(now, conns)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				d.Pending(now)
			}
		})
	}
}
