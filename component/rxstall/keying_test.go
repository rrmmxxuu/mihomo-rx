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
	assert.Equal(t, []AggInfo{
		{Member: "ut", Group: "fb", Conns: 2, Targets: []string{"one.com", "two.org"}},
		{Member: "fb", Group: "rule-group", Conns: 2, Targets: []string{"one.com", "two.org"}},
	}, got, "by group, then member")
	// the same member under another rule's group: (ut, fb) goes on, it fired already
	more := stall(f, map[string]string{"c": "z.three.net"}, []string{"l1", "ut", "fb", "other-rule-group"})
	got = nil
	for _, e := range more {
		if e.Kind == Aggregate {
			got = append(got, *e.Agg)
		}
	}
	assert.Equal(t, []AggInfo{{Member: "l1", Group: "ut", Conns: 2, Targets: []string{"one.com", "three.net"}}}, got,
		"only node l1 within ut reaches two targets now")
}

// Every adjacent pair of a chain is a key: a fallback inside a fallback gets its own.
func TestRXStallPairs(t *testing.T) {
	assert.Nil(t, pairs(nil))
	assert.Nil(t, pairs([]string{"node"}))
	assert.Equal(t, []Pair{{"n", "fb"}}, pairs([]string{"n", "fb"}))
	assert.Equal(t, []Pair{{"n", "ut"}, {"ut", "fb"}, {"fb", "sel"}}, pairs([]string{"n", "ut", "fb", "sel"}))
}

// Window is a copy of the aggregate windows: the unanswered requests per pair.
func TestRXStallWindow(t *testing.T) {
	f := newFeed(t)
	assert.Nil(t, f.d.Window())
	stall(f, map[string]string{"a": "x.one.com"}, []string{"node-a", "fb"})
	w := f.d.Window()
	require.Len(t, w, 1)
	st := w[Pair{"node-a", "fb"}]
	require.Len(t, st, 1)
	assert.Equal(t, "one.com", st[0].Target)
	assert.Equal(t, t0.Add(6*time.Second), st[0].At, "base, request, 4 s unanswered")
	st[0].Target = "changed"
	assert.Equal(t, "one.com", f.d.Window()[Pair{"node-a", "fb"}][0].Target, "a copy")
	for i := 0; i < 40; i++ {
		f.step()
	}
	assert.Nil(t, f.d.Window(), "expired with the window")
}

// The hub: the sink gets what is delivered; Stalls reads the published window.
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
	Publish(map[Pair][]Stall{p: {{At: t0, Target: "a.com"}, {At: t0.Add(time.Second), Target: "b.com"}}})
	assert.Len(t, Stalls(p, t0), 2, "since is inclusive")
	assert.Equal(t, []Stall{{At: t0.Add(time.Second), Target: "b.com"}}, Stalls(p, t0.Add(time.Millisecond)))
	assert.Empty(t, Stalls(Pair{"other", "g"}, t0))
	Publish(nil)
	assert.Empty(t, Stalls(p, t0))
}
