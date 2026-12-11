// Package rxstall is the shadow stall detector (rx8h, layer 2). It is pure: it sees only
// the per-second byte counters of live connections and returns events; the caller logs.
// The same code runs in the core and in the offline replay, so tuning offline tunes the core.
package rxstall

import (
	"container/list"
	"net/netip"
	"sort"
	"strings"
	"time"

	"golang.org/x/net/publicsuffix"
)

type Params struct {
	TU          time.Duration // request unanswered for this long after the upload stopped
	SlowHostTTL time.Duration // a host with a late answer is known-slow for this long
	Window      time.Duration // aggregate window
	AggDomains  int           // distinct registrable domains that trigger an aggregate
	AggIPs      int           // distinct IP prefixes that trigger an aggregate
	ShortReply  int64         // a reply below this many bytes is "short"
	MaxSlow     int           // bound on the known-slow table
}

func DefaultParams() Params {
	return Params{
		TU:          4 * time.Second,
		SlowHostTTL: time.Hour,
		Window:      30 * time.Second,
		AggDomains:  2,
		AggIPs:      3,
		ShortReply:  16 << 10,
		MaxSlow:     4096,
	}
}

type Sample struct {
	ID       string
	Up, Down int64
	Start    time.Time
	Chains   []string // [leaf, inner group, ..., outer group]
	Host     string   // the host, or the destination IP when there is none
	Port     string
	Network  string // "tcp"; anything else is ignored
}

type EventKind int

const (
	Unanswered EventKind = iota
	LateAnswer
	ClosedUnanswered
	ClosedAfterShortReply
	Aggregate
	numKinds
)

var kindNames = [numKinds]string{"unanswered", "late-answer", "closed-unanswered", "closed-after-short-reply", "aggregate"}

func (k EventKind) String() string {
	if k < 0 || k >= numKinds {
		return "unknown"
	}
	return kindNames[k]
}

// Kinds lists every event kind, in String order.
func Kinds() []EventKind {
	return []EventKind{Unanswered, LateAnswer, ClosedUnanswered, ClosedAfterShortReply, Aggregate}
}

// Pair is an aggregate's key: a member and the group it is a member of, adjacent in a
// chain ([leaf, inner group, ..., outer group]). Every adjacent pair of a connection's
// chain is a key: a member of a flat group is the leaf, of a nested one the inner group,
// and only the consumer knows which groups matter (rx8k: the rx fallbacks).
type Pair struct{ Member, Group string }

type AggInfo struct {
	Member  string
	Group   string
	Conns   int       // distinct connections in the window
	Targets []string  // distinct target keys, sorted
	Events  []AggConn // the window's unanswered requests, oldest first
}

// AggConn is one unanswered request of an aggregate's window: its connection, its target
// key (an address prefix when IP) and its leaf, the node it went through (the chain's
// first element).
type AggConn struct {
	ID, Target, Leaf string
	IP               bool
}

// Through is the aggregate of a's requests through node leaf alone, by the thresholds of
// p: nil when they fall short (rx8k: a url-test member is judged by its current node).
func (a *AggInfo) Through(leaf string, p Params) *AggInfo {
	var cs []AggConn
	for _, c := range a.Events {
		if c.Leaf == leaf {
			cs = append(cs, c)
		}
	}
	return countAgg(Pair{a.Member, a.Group}, cs, p)
}

// countAgg is the aggregate of pair m's requests cs, by the thresholds of p: two domains
// or three address prefixes; nil short of them.
func countAgg(m Pair, cs []AggConn, p Params) *AggInfo {
	doms, ips, conns := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, c := range cs {
		conns[c.ID] = true
		if c.IP {
			ips[c.Target] = true
		} else {
			doms[c.Target] = true
		}
	}
	if len(doms) < p.AggDomains && len(ips) < p.AggIPs {
		return nil
	}
	ts := make([]string, 0, len(doms)+len(ips))
	for t := range doms {
		ts = append(ts, t)
	}
	for t := range ips {
		ts = append(ts, t)
	}
	sort.Strings(ts)
	return &AggInfo{Member: m.Member, Group: m.Group, Conns: len(conns), Targets: ts, Events: cs}
}

type Event struct {
	Kind      EventKind
	At        time.Time
	ConnID    string
	Host      string
	Port      string
	TargetKey string
	Chains    []string
	Wait      time.Duration
	KnownSlow bool
	Agg       *AggInfo
}

type connState struct {
	prevUp, prevDown int64
	lastUp, lastDown time.Time
	sawDown          bool // received data at an earlier sweep: past the handshake
	pending          bool
	emitted          bool // Unanswered already emitted for this episode
	pendingSince     time.Time
	hasReq           bool  // a request was sent after the handshake
	replyBytes       int64 // down since that request
	closedReported   bool
	gen              uint64
	chains           []string
	host, port       string
}

type aggEv struct {
	at time.Time
	c  AggConn
}

type slowEnt struct {
	key    string
	expiry time.Time
}

// Detector is not safe for concurrent use.
type Detector struct {
	p     Params
	gen   uint64
	conns map[string]*connState
	slow  map[string]*list.Element // value *slowEnt, list ordered by expiry
	order *list.List
	agg   map[Pair][]aggEv
	fired map[Pair]time.Time // when the pair last aggregated
	marks [][2]string        // host, port of this sweep's late answers
}

// Builtin reports a built-in policy (not a proxy) as the leaf of a chain: its connections
// are not sampled, live or in a replay.
func Builtin(leaf string) bool {
	switch leaf {
	case "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return true
	}
	return false
}

func New(p Params) *Detector {
	return &Detector{
		p:     p,
		conns: map[string]*connState{},
		slow:  map[string]*list.Element{},
		order: list.New(),
		agg:   map[Pair][]aggEv{},
		fired: map[Pair]time.Time{},
	}
}

// Live is the number of connections currently tracked.
func (d *Detector) Live() int { return len(d.conns) }

// SlowHosts is the number of known-slow marks currently held.
func (d *Detector) SlowHosts() int { return len(d.slow) }

func slowKey(host, port string) string { return strings.ToLower(host) + ":" + port }

func (d *Detector) markSlow(host, port string, now time.Time) {
	k := slowKey(host, port)
	exp := now.Add(d.p.SlowHostTTL)
	if el, ok := d.slow[k]; ok {
		el.Value.(*slowEnt).expiry = exp
		d.order.MoveToBack(el)
		return
	}
	d.slow[k] = d.order.PushBack(&slowEnt{k, exp})
	for d.p.MaxSlow > 0 && d.order.Len() > d.p.MaxSlow {
		d.dropSlow(d.order.Front())
	}
}

func (d *Detector) dropSlow(el *list.Element) {
	delete(d.slow, el.Value.(*slowEnt).key)
	d.order.Remove(el)
}

func (d *Detector) isSlow(host, port string, now time.Time) bool {
	el, ok := d.slow[slowKey(host, port)]
	return ok && now.Before(el.Value.(*slowEnt).expiry)
}

func (d *Detector) expireSlow(now time.Time) {
	for el := d.order.Front(); el != nil; el = d.order.Front() {
		if now.Before(el.Value.(*slowEnt).expiry) {
			return
		}
		d.dropSlow(el)
	}
}

func pairs(chains []string) []Pair {
	if len(chains) < 2 {
		return nil
	}
	out := make([]Pair, 0, len(chains)-1)
	for i := 0; i+1 < len(chains); i++ {
		out = append(out, Pair{chains[i], chains[i+1]})
	}
	return out
}

// Waiting is one pair's part of Pending.
type Waiting struct {
	Targets []string // distinct target keys, sorted
	Conns   []Conn   // by ID
}

// Conn is a connection unanswered right now: its target key, its leaf (the chain's first
// element: rx8k judges a url-test member by its current node's) and its download count
// at the sweep (rx8k: a degrade closes it only if it has received nothing since).
type Conn struct {
	ID, Target, Leaf string
	Down             int64
}

// Pending lists per pair the connections unanswered right now, and their distinct target
// keys: reported Unanswered, no answer since, still open, the host not known-slow at now;
// nil when there are none.
func (d *Detector) Pending(now time.Time) map[Pair]*Waiting {
	var w map[Pair]*Waiting
	for id, st := range d.conns {
		if !st.pending || !st.emitted { // first: most connections, and cheap
			continue
		}
		key, _ := TargetKey(st.host)
		if key == "" || d.isSlow(st.host, st.port, now) {
			continue
		}
		if w == nil {
			w = map[Pair]*Waiting{}
		}
		for _, p := range pairs(st.chains) {
			pw := w[p]
			if pw == nil {
				pw = &Waiting{}
				w[p] = pw
			}
			if i := sort.SearchStrings(pw.Targets, key); i == len(pw.Targets) || pw.Targets[i] != key {
				pw.Targets = append(pw.Targets[:i], append([]string{key}, pw.Targets[i:]...)...)
			}
			pw.Conns = append(pw.Conns, Conn{ID: id, Target: key, Leaf: st.chains[0], Down: st.prevDown})
		}
	}
	for _, pw := range w {
		sort.Slice(pw.Conns, func(i, j int) bool { return pw.Conns[i].ID < pw.Conns[j].ID })
	}
	return w
}

// Step feeds one sweep: every live connection at time now. A connection missing from the
// sweep is closed. Events come out in a deterministic order.
func (d *Detector) Step(now time.Time, conns []Sample) []Event {
	var evs []Event
	d.gen++
	d.expireSlow(now)
	d.expireAgg(now)
	d.marks = d.marks[:0]
	for i := range conns {
		s := &conns[i]
		if s.Network != "" && s.Network != "tcp" {
			continue
		}
		st := d.conns[s.ID]
		if st == nil {
			st = &connState{prevUp: s.Up, prevDown: s.Down, lastUp: now, lastDown: now, sawDown: s.Down > 0}
			d.conns[s.ID] = st
		} else {
			evs = d.update(evs, now, s, st)
		}
		st.gen = d.gen
		st.chains, st.host, st.port = s.Chains, s.Host, s.Port
	}
	var gone []string
	for id, st := range d.conns {
		if st.gen != d.gen {
			gone = append(gone, id)
		}
	}
	sort.Strings(gone)
	for _, id := range gone {
		evs = d.closed(evs, now, id, d.conns[id])
		delete(d.conns, id)
	}
	// late answers teach known-slow from the next sweep on: every connection of this
	// sweep is classified against the same state, whatever the sample order
	for _, k := range d.marks {
		d.markSlow(k[0], k[1], now)
	}
	return d.aggregate(evs, now)
}

func (d *Detector) event(k EventKind, now time.Time, id string, st *connState, s *Sample) Event {
	e := Event{Kind: k, At: now, ConnID: id, Host: st.host, Port: st.port, Chains: st.chains}
	if s != nil {
		e.Host, e.Port, e.Chains = s.Host, s.Port, s.Chains
	}
	e.TargetKey, _ = TargetKey(e.Host)
	return e
}

func (d *Detector) update(evs []Event, now time.Time, s *Sample, st *connState) []Event {
	upGrew, downGrew := s.Up > st.prevUp, s.Down > st.prevDown
	if upGrew {
		st.lastUp = now
		if st.sawDown {
			st.hasReq, st.replyBytes = true, 0
			if !st.pending && !downGrew {
				st.pending, st.emitted, st.pendingSince = true, false, now
			}
		}
	}
	if downGrew {
		st.lastDown = now
		if st.hasReq {
			st.replyBytes += s.Down - st.prevDown
		}
		if st.pending {
			if st.emitted {
				e := d.event(LateAnswer, now, s.ID, st, s)
				e.Wait = now.Sub(st.pendingSince)
				e.KnownSlow = d.isSlow(s.Host, s.Port, now)
				evs = append(evs, e)
				d.marks = append(d.marks, [2]string{s.Host, s.Port})
			}
			st.pending, st.emitted = false, false
		}
		st.sawDown = true
	}
	st.prevUp, st.prevDown = s.Up, s.Down
	if st.pending && !st.emitted && now.Sub(st.lastUp) >= d.p.TU {
		st.emitted = true
		e := d.event(Unanswered, now, s.ID, st, s)
		e.Wait = now.Sub(st.pendingSince)
		e.KnownSlow = d.isSlow(s.Host, s.Port, now)
		evs = append(evs, e)
		if !e.KnownSlow && e.TargetKey != "" {
			_, ip := TargetKey(e.Host)
			for _, m := range pairs(e.Chains) {
				d.agg[m] = append(d.agg[m], aggEv{now, AggConn{ID: s.ID, Target: e.TargetKey, Leaf: e.Chains[0], IP: ip}})
			}
		}
	}
	return evs
}

func (d *Detector) closed(evs []Event, now time.Time, id string, st *connState) []Event {
	if st.pending && now.Sub(st.lastUp) >= d.p.TU {
		e := d.event(ClosedUnanswered, now, id, st, nil)
		e.Wait = now.Sub(st.pendingSince)
		e.KnownSlow = d.isSlow(st.host, st.port, now)
		return append(evs, e)
	}
	last := st.lastUp
	if st.lastDown.After(last) {
		last = st.lastDown
	}
	if !st.pending && st.hasReq && st.replyBytes > 0 && st.replyBytes < d.p.ShortReply && now.Sub(last) >= d.p.TU {
		e := d.event(ClosedAfterShortReply, now, id, st, nil)
		e.Wait = now.Sub(last)
		return append(evs, e)
	}
	return evs
}

// expireAgg drops window events older than the window, and with an emptied window the
// pair's fire, before a sweep adds its own. A pair fires again a window after it fired
// (aggregate), on the events since: a stall that goes on keeps aggregating.
func (d *Detector) expireAgg(now time.Time) {
	for m, evl := range d.agg {
		i := 0
		for i < len(evl) && now.Sub(evl[i].at) >= d.p.Window {
			i++
		}
		if i == len(evl) {
			delete(d.agg, m)
			delete(d.fired, m)
		} else if i > 0 {
			d.agg[m] = evl[i:]
		}
	}
}

func (d *Detector) aggregate(evs []Event, now time.Time) []Event {
	members := make([]Pair, 0, len(d.agg))
	for m := range d.agg {
		members = append(members, m)
	}
	sort.Slice(members, func(i, j int) bool {
		if members[i].Group != members[j].Group {
			return members[i].Group < members[j].Group
		}
		return members[i].Member < members[j].Member
	})
	for _, m := range members {
		evl := d.agg[m]
		i := 0
		for i < len(evl) && now.Sub(evl[i].at) >= d.p.Window {
			i++
		}
		evl = evl[i:]
		if len(evl) == 0 {
			delete(d.agg, m)
			delete(d.fired, m)
			continue
		}
		d.agg[m] = evl
		if at, ok := d.fired[m]; ok && now.Sub(at) < d.p.Window {
			continue
		}
		cs := make([]AggConn, len(evl))
		for i, a := range evl {
			cs[i] = a.c
		}
		if a := countAgg(m, cs, d.p); a != nil {
			d.fired[m] = now
			evs = append(evs, Event{Kind: Aggregate, At: now, Agg: a})
		}
	}
	return evs
}

// TargetKey is the per-target key, the same rule as adapter/outboundgroup rxTargetKey: the
// registrable domain of a host, else the IPv4 /24 or IPv6 /48 of an address. ip says the
// key is an address prefix. It cannot import that package (cycle); a table test pins parity.
func TargetKey(host string) (key string, ip bool) {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return "", false
	}
	if a, err := netip.ParseAddr(host); err == nil {
		return prefixKey(a), true
	}
	if d, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return d, false
	}
	return host, false
}

func prefixKey(a netip.Addr) string {
	a = a.Unmap().WithZone("")
	bits := 48
	if a.Is4() {
		bits = 24
	}
	p, err := a.Prefix(bits)
	if err != nil {
		return a.String()
	}
	return p.String()
}
