package rxstall

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k lab one-node-bad, proxy-freeze: one node inside a url-test member is bad, the
// url-test has moved on to a healthy node, yet requests still hanging on connections
// through the old node aggregated as the member's. The receiver judges a url-test member
// by its current node: an aggregate carries each request's leaf, Through keeps those of
// one leaf (by the detector's own thresholds), PendingVia lists one leaf's targets.

// Through: the requests through one leaf alone, counted again: two domains (or three
// address prefixes) or nothing.
func TestRXStallAggregateThrough(t *testing.T) {
	f := newFeed(t)
	ut := func(leaf string) []string { return []string{leaf, "ut", "fb"} }
	evs := stall(f, map[string]string{"a": "x.one.com"}, ut("old"))
	evs = append(evs, stall(f, map[string]string{"b": "y.two.org"}, ut("old"))...)
	evs = append(evs, stall(f, map[string]string{"c": "z.three.net"}, ut("cur"))...)
	var agg *AggInfo
	for _, e := range evs {
		if e.Kind == Aggregate && e.Agg.Member == "ut" && e.Agg.Group == "fb" {
			require.Nil(t, agg, "one aggregate of (ut, fb)")
			agg = e.Agg
		}
	}
	require.NotNil(t, agg, "two domains through old: (ut, fb) aggregates")
	assert.Equal(t, []string{"one.com", "two.org"}, agg.Targets, "fired at the second domain, before c")
	assert.Nil(t, agg.Through("cur", DefaultParams()), "none through cur in it")
	old := agg.Through("old", DefaultParams())
	require.NotNil(t, old)
	assert.Equal(t, AggInfo{Member: "ut", Group: "fb", Conns: 2, Targets: []string{"one.com", "two.org"}, Events: agg.Events}, *old)

	mixed := &AggInfo{Member: "ut", Group: "fb", Conns: 3, Targets: []string{"one.com", "three.net", "two.org"}, Events: []AggConn{
		{ID: "a", Target: "one.com", Leaf: "old"}, {ID: "b", Target: "two.org", Leaf: "cur"}, {ID: "c", Target: "three.net", Leaf: "cur"},
		{ID: "d", Target: "three.net", Leaf: "cur"},
	}}
	cur := mixed.Through("cur", DefaultParams())
	require.NotNil(t, cur)
	assert.Equal(t, 3, cur.Conns)
	assert.Equal(t, []string{"three.net", "two.org"}, cur.Targets, "old's one.com left out")
	assert.Nil(t, mixed.Through("old", DefaultParams()), "one domain through old")
	assert.Nil(t, mixed.Through("other", DefaultParams()))
	assert.Nil(t, (&AggInfo{Member: "ut", Group: "fb", Conns: 2, Targets: []string{"a.com", "b.com"}}).Through("cur", DefaultParams()),
		"no requests, no aggregate")

	ips := &AggInfo{Member: "ut", Group: "fb", Events: []AggConn{
		{ID: "a", Target: "10.0.1.0/24", Leaf: "cur", IP: true}, {ID: "b", Target: "10.0.2.0/24", Leaf: "cur", IP: true},
		{ID: "c", Target: "10.0.3.0/24", Leaf: "old", IP: true}, {ID: "d", Target: "one.com", Leaf: "cur"},
	}}
	assert.Nil(t, ips.Through("cur", DefaultParams()), "two prefixes and one domain: short of both thresholds")
	ips.Events = append(ips.Events, AggConn{ID: "e", Target: "10.0.4.0/24", Leaf: "cur", IP: true})
	assert.Equal(t, []string{"10.0.1.0/24", "10.0.2.0/24", "10.0.4.0/24", "one.com"}, ips.Through("cur", DefaultParams()).Targets)
}

// PendingVia: the published targets of one pair through one leaf; "" through any (as
// Pending).
func TestRXStallPendingVia(t *testing.T) {
	defer Publish(nil)
	f := newFeed(t)
	stall(f, map[string]string{"a": "x.one.com", "b": "y.two.org", "c": "z.three.net"}, nil) // flat [member, group]
	p := Pair{"member", "group"}
	f2 := newFeed(t)
	ut := map[string][]string{"a": {"old", "ut", "fb"}, "b": {"old", "ut", "fb"}, "c": {"cur", "ut", "fb"}, "d": {"cur", "ut", "fb"}}
	hosts := map[string]string{"a": "x.one.com", "b": "y.two.org", "c": "z.three.net", "d": "w.three.net"}
	var base, req []Sample
	for _, id := range []string{"a", "b", "c", "d"} {
		base = append(base, conn(id, 100, 5000, hosts[id], ut[id]...))
		req = append(req, conn(id, 300, 5000, hosts[id], ut[id]...))
	}
	f2.step(base...)
	for i := 0; i < 6; i++ {
		f2.step(req...)
	}
	w := f2.d.Pending(f2.at)
	for k, v := range f.d.Pending(f.at) {
		w[k] = v
	}
	Publish(w)
	q := Pair{"ut", "fb"}
	assert.Equal(t, []string{"one.com", "three.net", "two.org"}, PendingVia(q, ""))
	assert.Equal(t, Pending(q), PendingVia(q, ""))
	assert.Equal(t, []string{"one.com", "two.org"}, PendingVia(q, "old"))
	assert.Equal(t, []string{"three.net"}, PendingVia(q, "cur"), "two connections, one target")
	assert.Nil(t, PendingVia(q, "other"))
	assert.Equal(t, []string{"one.com", "three.net", "two.org"}, PendingVia(p, "member"), "flat: the member is the leaf")
	assert.Nil(t, PendingVia(Pair{"x", "fb"}, "old"))
	got := PendingVia(q, "old")
	got[0] = "changed"
	assert.Equal(t, []string{"one.com", "two.org"}, PendingVia(q, "old"), "a copy")
}
