package outboundgroup

// mihomo-rx (rx8): one coordinator per TCP connection through a fallback group with
// failover: true. It owns the connection's relay plan (rx_fallback.go: plan) of up to
// four attempts in cost order:
//
//	a0 first member's node      starts at 0
//	a1 its other node           T0 = clamp(2 x median delay of a0's node, 1.0 s, 1.5 s)
//	a2 second member            T0 + 1 s
//	a3 third member             T0 + 2 s
//
// An attempt that fails outright (refused, reset, dial error), answers with something
// else than a ServerHello, or is proven bad on another connection moves the next one
// up to now. One absolute deadline, first dial + 5 s (never past the caller's),
// bounds every dial, replay and first read; the winner leaves it.
//
// DialContext returns once one attempt connected (the dial-phase relay). If the
// client's first bytes are a replayable TLS ClientHello (rx_tls.go), every attempt that
// connects gets it, and the first valid reply (a ServerHello and more of the server's
// flight, rx_tls.go) wins; the others are closed by the coordinator or, arriving late,
// by their own goroutine. A bare ServerHello is provisional (§15): nothing reaches the
// client yet, and when nothing follows within its stall budget, clamp(2 x the time the
// ServerHello took, 300 ms, 1 s) after the last byte, the attempt failed as one with no
// reply (rxAtTimedOut) and the plan goes on. Other first
// bytes keep the route that connected first. Until the winner is fixed, the client's
// reads wait and its writes after the ClientHello are held; the winner's first bytes
// are delivered once, in order, and only then can sing's copy unwrap the connection.
//
// Goroutines: each attempt that starts gets one, which dials. The first route that
// connects is served by the caller's own goroutines (the write completing the
// ClientHello replays it and reads the reply inline), so a connection whose first
// route answers in time costs one short-lived goroutine, as rx7's dial did. Timers:
// one time.AfterFunc for the next slot or the deadline.
//
// Locks: c.mu guards the state. No I/O, close or group callback runs under it, except
// SetDeadline and AppendToChains on the winner (no I/O; their order matters). Lock
// order: c.mu before the groups' waiting registries (wmu, rxFb.mu), never after.
//
// Evidence (§4.3, §12.5) comes in two strengths. Same node: never evidence. A cancelled
// attempt or an unfinished replay proves nothing.
//
//   - A cue: the attempt failed outright, or it had its own budget (<= T0) in full
//     without a valid reply while the winner, started no earlier, answered within that
//     budget of its own start. A member whose attempts all gave cues gets a member cue
//     (rx_degrade.go: memberCue), which may start a verification - the verification,
//     not the cue, decides. Cues come as fast as rx8 first gave its proofs.
//   - A proof: the attempt failed outright, or it gave no valid reply up to the plan's
//     deadline D while the winner answered as above. Only a proof blames: between two
//     nodes of one url-test member it goes to that group (charge, as in rx7); across
//     members, every member whose attempts were all proven gets a member proof
//     (per-target avoidance, and a cue). A loser that merely lost the race - it answers
//     after the winner, still before D - is blamed by nobody: under jitter, budgets of
//     at most 1.5 s are no measure of a path whose replies take 1.5-4 s (lab, global
//     slowdown: the url-tests behind a fallback churned on such proofs).
//
// So a loser still dialing or reading at the commit stays on as a witness up to D
// (rxWitnesses): the cues are handed out once every witness's budget is over (or it
// ended), the proofs and the relay's log line once the last witness ended. A group in
// its widespread cooldown takes no proofs at all (rx_degrade.go). All attempts failing
// blames nobody.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const rxReplyReadSize = 16 << 10 // pooled; only the bytes read are kept

// A provisional ServerHello's stall budget (§15): how long the read waits after its last
// byte for more of the flight, 2 x the time the ServerHello took (from the replay),
// within these bounds.
const (
	rxStallMin = 300 * time.Millisecond
	rxStallMax = 1000 * time.Millisecond
)

func rxStallBudget(took time.Duration) time.Duration {
	t := 2 * took
	if t < rxStallMin {
		t = rxStallMin
	}
	if t > rxStallMax {
		t = rxStallMax
	}
	return t
}

type rxRelayPhase uint8

const (
	rxRlDialing rxRelayPhase = iota // no route connected yet: DialContext waits
	rxRlIdle                        // a route connected; the client's first bytes are undecided
	rxRlArmed                       // a replayable ClientHello: racing for the first valid reply
	rxRlPass                        // the winner is fixed
	rxRlFailed                      // every attempt failed
)

type rxAtState uint8

const (
	rxAtDialing rxAtState = iota
	rxAtConnected
	rxAtReplaying
	rxAtReading
	rxAtWon       // chosen
	rxAtInvalid   // answered, not with a ServerHello
	rxAtFailed    // outright failure
	rxAtTimedOut  // the plan's deadline passed
	rxAtCancelled // stopped by the coordinator
	rxAtWitness   // lost, but kept until its own budget ends to prove or clear its node
	rxAtPolicy    // its member answered with a policy (REJECT...): the plan ends there
)

func (s rxAtState) live() bool { return s <= rxAtReading }

type rxAttempt struct {
	c      *rxRelayConn
	s      *rxFb // the group, until the connection releases it
	idx    int
	cand   rxCand
	ctx    context.Context
	cancel context.CancelFunc

	// guarded by c.mu
	budget     time.Duration
	start      time.Time
	end        time.Time
	state      rxAtState
	connected  bool
	conn       C.Conn
	connClosed bool
	err        error
	reply      []byte // the bytes it answered with, whole or in part
	replyErr   error  // the error read together with (or right after) reply
	registered bool
	witEnd     time.Time     // a witness: when it ends at the latest (the plan's deadline)
	inline     bool          // served by the caller's own goroutine (the route that connected first)
	stallFor   time.Duration // a provisional ServerHello (§15): its stall budget, once set
	lastByte   time.Time     // a provisional ServerHello: when its last byte came
	stalled    bool          // nothing came after its ServerHello within stallFor
}

// rxWaiter: the attempt waits for its node's first answer.
func (a *rxAttempt) rxWaitTarget() string { return a.c.target }
func (a *rxAttempt) provenBad()           { a.c.onProvenBad(a) }

func (a *rxAttempt) unregister() {
	if a.cand.inner != nil {
		a.cand.inner.rx.removeWaiter(a.cand.leaf, a)
	}
	if a.s != nil {
		a.s.removeWaiting(a.cand.member.Name(), a)
	}
}

type rxCommitMode uint8

const (
	rxCommitValid    rxCommitMode = iota // a ServerHello won the race
	rxCommitDirect                       // nothing to replay: the route that connected first
	rxCommitFallback                     // no valid reply anywhere: the first that answered
	rxCommitPolicy                       // a member's policy answer (REJECT...) is the group's
)

// rxRec is an attempt as it stood when the winner was fixed, for the proofs.
type rxRec struct {
	idx       int
	cand      rxCand
	budget    time.Duration
	start     time.Time
	end       time.Time
	state     rxAtState
	connected bool
	err       error
	silent    bool // no valid reply within its own budget (the cue rule)
	stalled   bool // nothing after its ServerHello within its stall budget (§15)
}

// rxWitnesses holds the evidence of a race won while losers were still dialing or
// reading their first reply. Such a loser, whose node the winner could prove bad, keeps
// running up to the plan's deadline D: no answer by then, or an outright failure,
// proves it; an answer, or a dial that completes, clears it (it only lost the race). Its
// cue is due when its own budget ends (silent until then, as rx8 first had it); the cues
// are handed out at earlyAt, when the last witness's budget is over, the proofs when the
// last witness is done.
type rxWitnesses struct {
	recs     []rxRec
	w        rxRec
	commitAt time.Time
	n        int
	earlyAt  time.Time
	early    bool // the cues were handed out
}

// rxLate holds the proofs of a direct commit until the winner's first byte.
type rxLate struct {
	recs     []rxRec
	w        rxRec
	commitAt time.Time
}

type rxRelayConn struct {
	s        *rxFb  // the group: dropped once the blame is done (holds)
	name     string // the group's, for logs
	step     time.Duration
	meta     C.Metadata
	target   string
	gen      uint64
	plan     []rxCand
	t0       time.Duration
	base     context.Context // the caller's values, without its deadline
	start    time.Time
	deadline time.Time

	mu        sync.Mutex
	wmu       sync.Mutex    // orders every write to the winner (unsent first); taken before mu
	changed   chan struct{} // closed and replaced on every change waiters care about
	phase     rxRelayPhase
	attempts  []*rxAttempt
	ended     []*rxAttempt // to unregister outside the lock
	timer     *time.Timer
	cur       *rxAttempt // the route that connected first
	winner    *rxAttempt
	hello     []byte // the client's first bytes; the ClientHello block once armed
	extra     []byte // client bytes after the ClientHello block, for the winner
	wrote     bool
	unsent    []byte // client bytes accepted before the commit, not yet on the winner
	flushing  bool   // unsent is being written
	flushErr  error  // writing unsent failed: the client's byte stream is broken
	flushLeft int    // bytes of unsent that the failed flush did not write
	pending   []byte // the winner's first bytes, not read yet
	readErr   error  // the error read with them, for the client's read after them
	failErr   error
	late      *rxLate
	wit       *rxWitnesses
	reported  []*URLTest // url-tests told about a failed dial of this connection
	holds     int        // after the commit: work that still needs the group (post, late, witnesses)
	closed    bool
	readDL    time.Time
	writeDL   time.Time
	writeShut bool
	chains    []C.ProxyAdapter
	onRoute   []func(C.Connection)
}

var _ C.Conn = (*rxRelayConn)(nil)

// dialRelay runs the plan until a route connects or the plan fails.
func (s *rxFb) dialRelay(ctx context.Context, metadata *C.Metadata, plan []rxCand, target string, gen uint64) (C.Conn, error) {
	now := time.Now()
	c := &rxRelayConn{
		s:       s,
		name:    s.f.Name(),
		step:    s.timing.step,
		meta:    *metadata,
		target:  target,
		gen:     gen,
		plan:    plan,
		t0:      s.budget(plan[0]),
		base:    rxDetached{ctx},
		start:   now,
		changed: make(chan struct{}),
	}
	c.deadline = now.Add(s.timing.deadline)
	if dl, ok := ctx.Deadline(); ok && dl.Before(c.deadline) {
		c.deadline = dl
	}
	c.mu.Lock()
	c.startLocked(now)
	c.timer = time.AfterFunc(c.nextEventLocked(now), c.onTimer)
	ch := c.changed
	c.mu.Unlock()
	for {
		select {
		case <-ch:
		case <-ctx.Done():
			_ = c.Close()
			return nil, ctx.Err()
		}
		c.mu.Lock()
		switch c.phase {
		case rxRlDialing:
			ch = c.changed
			c.mu.Unlock()
			continue
		case rxRlFailed:
			err := c.failErr
			c.mu.Unlock()
			_ = c.Close()
			return nil, err
		}
		c.mu.Unlock()
		c.AppendToChains(s.f)
		return c, nil
	}
}

func (c *rxRelayConn) bumpLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// unlock releases c.mu, then unregisters the attempts that ended and runs post.
func (c *rxRelayConn) unlock(post func()) {
	ended := c.ended
	c.ended = nil
	c.mu.Unlock()
	for _, a := range ended {
		a.unregister()
	}
	if post != nil {
		post()
	}
}

func (c *rxRelayConn) endLocked(a *rxAttempt) {
	if a.registered {
		a.registered = false
		c.ended = append(c.ended, a)
	}
}

// slot is when attempt i starts at the latest, counted from the first dial.
func (c *rxRelayConn) slot(i int) time.Duration {
	if i == 0 {
		return 0
	}
	return c.t0 + time.Duration(i-1)*c.step
}

func (c *rxRelayConn) racingLocked() bool {
	return c.phase == rxRlDialing || c.phase == rxRlArmed
}

// startLocked starts the next attempt of the plan (the one cursor: every way of
// advancing goes through it, so no attempt starts twice).
func (c *rxRelayConn) startLocked(now time.Time) bool {
	idx := len(c.attempts)
	if idx >= len(c.plan) || c.closed {
		return false
	}
	a := &rxAttempt{c: c, s: c.s, idx: idx, cand: c.plan[idx], start: now, state: rxAtDialing}
	if idx == 0 {
		a.budget = c.t0
	}
	a.ctx, a.cancel = context.WithDeadline(C.WithRXCoordinated(c.base), c.deadline)
	c.attempts = append(c.attempts, a)
	go c.run(a)
	return true
}

func (c *rxRelayConn) startDueLocked(now time.Time) {
	for len(c.attempts) < len(c.plan) && now.Sub(c.start) >= c.slot(len(c.attempts)) {
		c.startLocked(now)
	}
}

// nextEventLocked is the time until the next slot (while racing) or the deadline.
func (c *rxRelayConn) nextEventLocked(now time.Time) time.Duration {
	at := c.deadline
	if c.racingLocked() && len(c.attempts) < len(c.plan) {
		if slot := c.start.Add(c.slot(len(c.attempts))); slot.Before(at) {
			at = slot
		}
	}
	if d := at.Sub(now); d > 0 {
		return d
	}
	return 0
}

func (c *rxRelayConn) onTimer() {
	c.mu.Lock()
	if c.closed || c.phase >= rxRlPass {
		c.mu.Unlock()
		return
	}
	now := time.Now()
	if !now.Before(c.deadline) {
		c.unlock(c.expireLocked(now))
		return
	}
	if c.racingLocked() {
		c.startDueLocked(now)
	}
	c.timer.Reset(c.nextEventLocked(now))
	c.mu.Unlock()
}

// expireLocked: the plan's deadline passed without a winner.
func (c *rxRelayConn) expireLocked(now time.Time) func() {
	if c.phase == rxRlIdle { // the client has sent nothing to race with: keep what connected
		return c.commitLocked(c.cur, rxCommitDirect, now)
	}
	var closes []io.Closer
	for _, a := range c.attempts {
		if a.state.live() {
			a.state, a.end = rxAtTimedOut, now
			c.endLocked(a)
			if a.conn != nil && !a.connClosed {
				a.connClosed = true
				closes = append(closes, a.conn)
			}
		}
	}
	post := c.exhaustLocked(now)
	return func() {
		for _, cl := range closes {
			_ = cl.Close()
		}
		post()
	}
}

// laterLiveLocked reports whether an attempt started after a is still running: a's
// replacement is already on its way.
func (c *rxRelayConn) laterLiveLocked(a *rxAttempt) bool {
	for _, b := range c.attempts[a.idx+1:] {
		if b.state.live() {
			return true
		}
	}
	return false
}

func (c *rxRelayConn) liveLocked() bool {
	for _, a := range c.attempts {
		if a.state.live() {
			return true
		}
	}
	return false
}

// endedLocked follows an attempt that ended without winning: the next one starts now,
// and with nothing left running the plan is over.
func (c *rxRelayConn) endedLocked(a *rxAttempt, now time.Time) func() {
	c.endLocked(a)
	var closeConn C.Conn
	// the first attempt's answer stays open: the client gets it if nothing wins (§12.3)
	if !(a.idx == 0 && a.state == rxAtInvalid) && a.conn != nil && !a.connClosed {
		a.connClosed = true
		closeConn = a.conn
	}
	var dialFailed func()
	if a.state == rxAtFailed && !a.connected {
		cand, idx, err, s := a.cand, a.idx, a.err, a.s
		inner := cand.inner != nil && !rxReported(&c.reported, cand.inner)
		dialFailed = func() { s.dialFailed(cand, idx, err, inner) }
	}
	if c.racingLocked() && !c.laterLiveLocked(a) {
		c.startLocked(now)
	}
	var exhausted func()
	if c.racingLocked() && !c.liveLocked() && len(c.attempts) >= len(c.plan) {
		exhausted = c.exhaustLocked(now)
	} else if c.timer != nil && c.racingLocked() {
		c.timer.Reset(c.nextEventLocked(now))
	}
	c.bumpLocked()
	return func() {
		if closeConn != nil {
			_ = closeConn.Close()
		}
		if dialFailed != nil {
			dialFailed()
		}
		if exhausted != nil {
			exhausted()
		}
	}
}

// exhaustLocked ends a plan without a valid reply. The client gets what the first
// attempt got (§12.3): its answer (an alert, say, or the part of a reply that came
// before its route closed), then its error; with no answer at all, its error, in one
// that stops the tunnel's own retry.
func (c *rxRelayConn) exhaustLocked(now time.Time) func() {
	for _, a := range c.attempts {
		if a.state == rxAtPolicy { // the group's answer after the routes before it failed
			return c.commitLocked(a, rxCommitPolicy, now)
		}
	}
	// what to log, taken before a commit keeps only its winner and, done, lets go of the
	// winner's candidate
	rec0, n := c.recLocked(c.attempts[0]), len(c.attempts)
	if a0 := c.attempts[0]; len(a0.reply) > 0 && a0.conn != nil {
		post := c.commitLocked(a0, rxCommitFallback, now)
		return func() {
			post()
			c.logFailed(rec0, n, now, "its answer is passed on")
		}
	}
	first := c.attempts[0].err
	if first == nil {
		first = fmt.Errorf("no reply in %dms", now.Sub(c.start).Milliseconds())
	}
	c.phase = rxRlFailed
	c.failErr = fmt.Errorf("%w: %w", C.ErrRXPlanExhausted, first)
	c.hello, c.extra = nil, nil
	if c.timer != nil {
		c.timer.Stop()
	}
	var cancels []context.CancelFunc
	var closes []io.Closer
	for _, a := range c.attempts {
		cancels = append(cancels, a.cancel)
		if a.conn != nil && !a.connClosed {
			a.connClosed = true
			closes = append(closes, a.conn)
		}
	}
	c.bumpLocked()
	return func() {
		for _, cancel := range cancels {
			cancel()
		}
		for _, cl := range closes {
			_ = cl.Close()
		}
		c.logFailed(rec0, n, now, "destination problem")
	}
}

// logFailed logs a plan that ended without a valid reply; first and n (the attempts)
// are taken when it ended.
func (c *rxRelayConn) logFailed(first rxRec, n int, now time.Time, what string) {
	if n == 0 || c.closedByCaller() {
		return
	}
	log.Infoln("[SmartLite] %s: %s %s (%s), %d attempt(s) failed too: %s, no penalty",
		c.name, first.cand, rxDescribe(first, now), c.meta.RemoteAddress(), n-1, what)
}

func (c *rxRelayConn) closedByCaller() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *rxRelayConn) recLocked(a *rxAttempt) rxRec {
	return rxRec{idx: a.idx, cand: a.cand, budget: a.budget, start: a.start, end: a.end,
		state: a.state, connected: a.connected, err: a.err, stalled: a.stalled}
}

// rxDescribe says why an attempt did not win.
func rxDescribe(r rxRec, at time.Time) string {
	switch r.state {
	case rxAtFailed:
		if !r.connected {
			return fmt.Sprintf("dial failed (%v)", r.err)
		}
		return fmt.Sprintf("closed before reply (%v)", r.err)
	case rxAtInvalid:
		return "answered without a handshake"
	case rxAtTimedOut:
		if r.stalled {
			return fmt.Sprintf("stalled after its ServerHello (%v)", r.err)
		}
		fallthrough
	default:
		return fmt.Sprintf("no reply in %dms", at.Sub(r.start).Milliseconds())
	}
}

// run is an attempt's goroutine: dial, then (unless it is the route the caller's own
// goroutines serve) replay the ClientHello and read the first reply.
func (c *rxRelayConn) run(a *rxAttempt) {
	if a.cand.inner != nil {
		a.cand.inner.rx.addWaiter(a.cand.leaf, a)
	}
	degraded := !a.s.addWaiting(a.cand.member, a)
	var budget time.Duration
	if a.idx != 0 {
		budget = a.s.budget(a.cand)
	}
	c.mu.Lock()
	if a.idx != 0 {
		a.budget = budget
	}
	if !a.state.live() {
		c.mu.Unlock()
		a.unregister()
		a.cancel()
		return
	}
	a.registered = true
	c.mu.Unlock()
	if degraded { // degraded since the plan was made: the next attempt starts now
		c.onProvenBad(a)
	}

	m := c.meta // each attempt dials with its own copy
	conn, err := a.cand.leaf.DialContext(a.ctx, &m)
	if err == nil && a.cand.inner != nil {
		conn.AppendToChains(a.cand.inner)
	}

	c.mu.Lock()
	if a.state == rxAtWitness { // lost meanwhile: the dial's outcome is the evidence
		if err == nil {
			a.conn, a.connected = conn, true
		}
		c.mu.Unlock()
		c.witnessDone(a, err != nil, err)
		return
	}
	if a.state != rxAtDialing { // cancelled, timed out or closed meanwhile
		c.unlock(nil)
		if conn != nil {
			_ = conn.Close()
		}
		return
	}
	now := time.Now()
	if err != nil {
		a.err, a.end = err, now
		a.state = rxAtFailed
		if errors.Is(a.ctx.Err(), context.DeadlineExceeded) {
			a.state = rxAtTimedOut
		}
		c.unlock(c.endedLocked(a, now))
		return
	}
	a.conn, a.connected, a.state = conn, true, rxAtConnected
	if rxConnIsPolicy(a.cand.member, conn) {
		c.unlock(c.policyLocked(a, now))
		return
	}
	if c.phase == rxRlDialing {
		c.cur, c.phase = a, rxRlIdle
		c.bumpLocked()
		c.unlock(nil)
		return // served by the caller's goroutines from now on
	}
	for c.phase == rxRlIdle && a.state == rxAtConnected {
		ch := c.changed
		c.mu.Unlock()
		<-ch
		c.mu.Lock()
	}
	armed := c.phase == rxRlArmed && a.state == rxAtConnected
	c.unlock(nil)
	if armed {
		c.service(a, false)
	}
}

// policyLocked: a's member answered with a policy (REJECT, an opaque member reaching it
// at dial time). That is where the group's answer ends: no attempt after a, and a is
// the answer unless an earlier attempt still wins. It is never replayed to, never
// blamed and blames nobody.
func (c *rxRelayConn) policyLocked(a *rxAttempt, now time.Time) func() {
	a.state, a.end = rxAtPolicy, now
	c.endLocked(a)
	if len(c.plan) > a.idx+1 {
		c.plan = c.plan[:a.idx+1]
	}
	var cancels []context.CancelFunc
	var closes []io.Closer
	curGone := false
	for _, b := range c.attempts[a.idx+1:] {
		cancels = append(cancels, b.cancel)
		if b.state.live() {
			b.state, b.end = rxAtCancelled, now
			c.endLocked(b)
		}
		if b.conn != nil && !b.connClosed {
			b.connClosed = true
			closes = append(closes, b.conn)
		}
		curGone = curGone || b == c.cur
	}
	stop := func() {
		for _, cancel := range cancels {
			cancel()
		}
		for _, cl := range closes {
			_ = cl.Close()
		}
	}
	if !curGone && c.liveLocked() { // an earlier attempt may still win
		c.bumpLocked()
		return stop
	}
	post := c.commitLocked(a, rxCommitPolicy, now)
	return func() {
		stop()
		post()
	}
}

// service replays the ClientHello on a and reads its first reply; inline when the
// caller's own goroutine does it.
func (c *rxRelayConn) service(a *rxAttempt, inline bool) {
	c.mu.Lock()
	if a.state != rxAtConnected || c.phase != rxRlArmed {
		c.mu.Unlock()
		return
	}
	a.state, a.inline = rxAtReplaying, inline
	hello, conn, dl := c.hello, a.conn, c.deadline
	c.mu.Unlock()

	_ = conn.SetWriteDeadline(dl)
	sent := time.Now()
	_, err := conn.Write(hello)
	var reply []byte
	verdict := rxReplyMore
	if err == nil {
		c.mu.Lock()
		if a.state != rxAtReplaying {
			c.mu.Unlock()
			return
		}
		// set before the state shows Reading, so a commit's witness deadline comes after
		_ = conn.SetReadDeadline(dl)
		a.state = rxAtReading
		c.mu.Unlock()
		reply, verdict, err = rxReadReply(conn, nil, func() { c.onHello(a, conn, sent, dl) })
	}

	c.mu.Lock()
	if a.state == rxAtWitness { // lost meanwhile: an answer clears it, none proves it
		// a read cut short by a deadline before the witness's end (the hand-off's, or a
		// stall budget's that ran out while the commit set the witness's) goes on in a
		// goroutine of its own: only nothing up to witEnd proves it. EOF and every other
		// error are final (a pooled transport such as Snell may reuse the connection once
		// it saw EOF, so no read may be pending on it then)
		if verdict.pending() && rxIsTimeout(err) && time.Now().Before(a.witEnd) {
			c.mu.Unlock()
			go c.witnessRead(a, reply)
			return
		}
		c.mu.Unlock()
		c.witnessDone(a, verdict.pending(), err)
		return
	}
	if a.state != rxAtReplaying && a.state != rxAtReading {
		c.mu.Unlock()
		return // lost or closed meanwhile; whoever ended it closes the connection
	}
	now := time.Now()
	var post func()
	switch {
	case verdict == rxReplyValid && c.phase == rxRlArmed:
		a.reply, a.replyErr = reply, err
		post = c.commitLocked(a, rxCommitValid, now)
	case !verdict.pending():
		a.state, a.reply, a.replyErr, a.end = rxAtInvalid, reply, err, now
		post = c.endedLocked(a, now)
	case verdict == rxReplyHello && rxIsTimeout(err): // a stall (§15): as no reply, none of it passed on
		a.err = fmt.Errorf("nothing for %dms: %w", now.Sub(a.lastByte).Milliseconds(), err)
		a.end, a.state, a.stalled = now, rxAtTimedOut, true
		post = c.endedLocked(a, now)
	default: // no whole reply: a failure; the part that came is kept for §12.3
		a.err, a.end, a.state, a.reply = err, now, rxAtFailed, reply
		if rxIsTimeout(err) {
			a.state = rxAtTimedOut
		}
		post = c.endedLocked(a, now)
	}
	c.unlock(post)
}

// witnessRead reads on the reply of a witness whose read the commit cut short on the
// client's goroutine, up to the witness's end.
func (c *rxRelayConn) witnessRead(a *rxAttempt, have []byte) {
	c.mu.Lock()
	conn, end := a.conn, a.witEnd
	c.mu.Unlock()
	_ = conn.SetReadDeadline(end)
	_, verdict, err := rxReadReply(conn, have, nil)
	c.witnessDone(a, verdict.pending(), err)
}

// onHello: a's reply is a provisional ServerHello so far (§15). Its read now ends at the
// stall budget after this last byte, within the plan's deadline dl. A witness reads on to
// the deadline its commit gave it.
func (c *rxRelayConn) onHello(a *rxAttempt, conn C.Conn, sent, dl time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a.state != rxAtReading {
		return
	}
	now := time.Now()
	if a.stallFor == 0 {
		a.stallFor = rxStallBudget(now.Sub(sent))
	}
	a.lastByte = now
	at := now.Add(a.stallFor)
	if at.After(dl) {
		at = dl
	}
	_ = conn.SetReadDeadline(at)
}

// rxReadReply reads, after the bytes in have, until the first reply can be judged
// (rxJudgeReply) or the connection ends (its deadline is the plan's). It keeps exactly
// the bytes read, and the error that ended the reading, which the client gets after the
// bytes. onHello (if set) runs after each read that leaves a provisional ServerHello.
//
// The buffer full: a provisional ServerHello whose record goes on past it wins once one
// more byte of that record comes (an EOF, a stall or an error instead is a failure, in
// the same read as the bytes that filled it or the next); anything else is invalid (no
// reply this big can be judged).
func rxReadReply(conn net.Conn, have0 []byte, onHello func()) ([]byte, rxReplyVerdict, error) {
	b := buf.NewSize(rxReplyReadSize)
	defer b.Release()
	p := b.FreeBytes()
	have := copy(p, have0)
	verdict, tail := rxReplyMore, false
	if have > 0 {
		verdict, tail = rxJudgeReplyTail(p[:have])
	}
	var err error
	var more []byte // the byte past the full buffer that decides it
	for verdict.pending() && err == nil {
		if have == len(p) {
			if verdict != rxReplyHello || !tail {
				verdict = rxReplyInvalid
				break
			}
			var x [1]byte
			var n int
			for n == 0 && err == nil {
				n, err = conn.Read(x[:])
			}
			if n > 0 {
				verdict, more = rxReplyValid, x[:n]
			}
			break
		}
		var n int
		n, err = conn.Read(p[have:])
		have += n
		if n > 0 {
			verdict, tail = rxJudgeReplyTail(p[:have])
			if verdict == rxReplyHello && onHello != nil {
				onHello()
			}
		}
	}
	if have == 0 {
		return nil, verdict, err
	}
	return append(append(make([]byte, 0, have+len(more)), p[:have]...), more...), verdict, err
}

// commitLocked fixes the winner. The winner leaves the plan's deadline for the caller's
// and gets the chains of the callers above; the rest are cancelled and closed by post.
func (c *rxRelayConn) commitLocked(w *rxAttempt, mode rxCommitMode, now time.Time) func() {
	var recs []rxRec
	if (mode == rxCommitValid || mode == rxCommitDirect) && len(c.attempts) > 1 {
		recs = make([]rxRec, len(c.attempts))
		for i, a := range c.attempts {
			recs[i] = c.recLocked(a)
			switch a.state {
			case rxAtDialing, rxAtReading: // its budget over without a reply: a cue
				recs[i].silent = a.budget > 0 && now.Sub(a.start) >= a.budget
			case rxAtTimedOut:
				recs[i].silent = true
			}
		}
	}
	if w.state.live() {
		w.state = rxAtWon
		w.end = now
	}
	c.endLocked(w)
	c.winner, c.cur, c.phase = w, w, rxRlPass // no first route left pointing at a closed loser
	c.pending, c.readErr = w.reply, w.replyErr
	if c.readErr == nil && (w.state == rxAtFailed || w.state == rxAtTimedOut) {
		c.readErr = w.err // a first attempt that failed after part of a reply (§12.3)
	}
	w.reply, w.replyErr = nil, nil
	// client bytes accepted so far that the winner has not got: all of them for a route
	// fixed without a race (it never saw the kept ClientHello prefix), the bytes after
	// the ClientHello for a race winner. They go out first, once, in order (flushUnsent).
	var unsent []byte
	if mode == rxCommitDirect || mode == rxCommitPolicy { // never saw the kept bytes
		unsent = append(c.hello, c.extra...)
	} else {
		unsent = c.extra
	}
	if len(unsent) > 0 {
		c.unsent = unsent
	}
	c.hello, c.extra = nil, nil
	if c.timer != nil {
		c.timer.Stop()
	}
	var cancels []context.CancelFunc
	var closes []io.Closer
	var witnesses []*rxAttempt
	var dialStops []func() // witnesses still dialing: their dial stops at the plan's deadline
	var dialStopIn []time.Duration
	var earlyAt time.Time // when the last witness's budget is over: the cues are due
	for _, a := range c.attempts {
		if a != w && mode == rxCommitValid && recs != nil && rxWitnessable(a, w, now) {
			a.state, a.witEnd = rxAtWitness, c.deadline
			c.endLocked(a)
			switch {
			case a.conn != nil && a.inline: // the client's goroutine reads: cut it short, hand it off
				_ = a.conn.SetReadDeadline(now)
			case a.conn != nil: // reading its reply: stop at the plan's deadline
				_ = a.conn.SetReadDeadline(a.witEnd)
			default:
				dialStops = append(dialStops, a.cancel)
				dialStopIn = append(dialStopIn, a.witEnd.Sub(now))
			}
			if end := a.start.Add(a.budget); end.After(earlyAt) {
				earlyAt = end
			}
			witnesses = append(witnesses, a)
			continue
		}
		cancels = append(cancels, a.cancel)
		if a == w {
			continue
		}
		if a.state.live() {
			a.state, a.end = rxAtCancelled, now
			c.endLocked(a)
		}
		if a.conn != nil && !a.connClosed {
			a.connClosed = true
			closes = append(closes, a.conn)
		}
	}
	// an established connection keeps only its winner: losers are closed (or witnesses
	// that end by themselves) and the plan is used up
	c.attempts, c.plan = []*rxAttempt{w}, nil
	conn := w.conn
	// clear the plan's deadlines with the two setters: a wrapped connection
	// (deadline.Conn, which outbound.NewConn puts around most proxy connections) keeps
	// its read deadline in its own pipe, which SetDeadline passes by
	_ = conn.SetReadDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Time{})
	if !c.readDL.IsZero() {
		_ = conn.SetReadDeadline(c.readDL)
	}
	if !c.writeDL.IsZero() {
		_ = conn.SetWriteDeadline(c.writeDL)
	}
	for _, ad := range c.chains {
		conn.AppendToChains(ad)
	}
	routes := c.onRoute
	c.onRoute = nil
	shut := c.writeShut
	var wRec rxRec
	if recs != nil {
		wRec = recs[w.idx]
		if mode == rxCommitDirect {
			c.late = &rxLate{recs: recs, w: wRec, commitAt: now}
		}
		if len(witnesses) > 0 {
			c.wit = &rxWitnesses{recs: recs, w: wRec, commitAt: now, n: len(witnesses), earlyAt: earlyAt}
		}
	}
	// the group is needed until this post, the late proofs and the witnesses are done
	c.holds = 1
	if c.late != nil {
		c.holds++
	}
	if c.wit != nil {
		c.holds++
	}
	c.bumpLocked()
	return func() {
		for _, cancel := range cancels {
			cancel()
		}
		for _, cl := range closes {
			_ = cl.Close()
		}
		for _, fn := range routes {
			fn(c)
		}
		_ = c.flushUnsent() // its error is kept for the client's next write
		if shut {
			c.wmu.Lock()
			if ok, _ := rxCloseWrite(conn); !ok {
				_ = conn.Close()
			}
			c.wmu.Unlock()
		}
		if mode == rxCommitValid || mode == rxCommitDirect {
			c.s.carried(w.cand.member)
			c.s.f.onDialSuccess()
		}
		for i, stop := range dialStops {
			time.AfterFunc(dialStopIn[i], stop)
		}
		switch {
		case mode != rxCommitValid || recs == nil:
		case len(witnesses) == 0:
			c.cue(recs, wRec, now)
			c.settle(recs, wRec, now, now, true)
		default: // the witnesses' cues when their budgets are over (or, all done, earlier)
			if d := earlyAt.Sub(time.Now()); d > 0 {
				time.AfterFunc(d, c.cueWitnessed)
			} else {
				c.cueWitnessed()
			}
		}
		c.drop()
	}
}

// drop ends one piece of work that needed the group after the commit. With none left,
// the connection lets go of the group, the callers' adapters and the plan's nodes: a
// long-lived connection must not keep a reloaded configuration (and its providers)
// alive. It keeps its winner's connection only.
func (c *rxRelayConn) drop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.holds--; c.holds > 0 {
		return
	}
	c.s, c.chains, c.reported, c.plan = nil, nil, nil, nil
	if w := c.winner; w != nil {
		c.attempts = []*rxAttempt{w}
		w.s, w.cand = nil, rxCand{}
	}
}

// rxWitnessable reports whether loser a, at the commit of w, could still be proven bad
// by w if it gives no reply up to the plan's deadline: dialing or reading its reply, w
// started no earlier and answered within a's budget, a different node.
func rxWitnessable(a, w *rxAttempt, now time.Time) bool {
	if a.state != rxAtDialing && a.state != rxAtReading {
		return false
	}
	if a.budget <= 0 || w.start.Before(a.start) || now.Sub(w.start) > a.budget {
		return false
	}
	return a.cand.leaf != w.cand.leaf && a.cand.leaf.Name() != w.cand.leaf.Name()
}

// witnessDone records how a witness ended: proven (exhausted its budget, or failed
// outright) or cleared (answered, or its dial completed). The last one settles.
func (c *rxRelayConn) witnessDone(a *rxAttempt, proven bool, err error) {
	c.mu.Lock()
	if a.state != rxAtWitness {
		c.mu.Unlock()
		return
	}
	now := time.Now()
	a.end, a.err = now, err
	a.state = rxAtCancelled
	if proven {
		a.state = rxAtFailed
		if !now.Before(a.witEnd) {
			a.state = rxAtTimedOut
		}
	}
	var closeConn io.Closer
	if a.conn != nil && !a.connClosed {
		a.connClosed = true
		closeConn = a.conn
	}
	wit := c.wit
	var settle func()
	if wit != nil {
		r := &wit.recs[a.idx]
		r.state, r.end, r.err, r.connected = a.state, a.end, err, a.connected
		// a cue when nothing came within its budget: an answer after it only lost the race
		r.silent = proven || !now.Before(a.start.Add(a.budget))
		if wit.n--; wit.n == 0 {
			c.wit = nil
			var cues func()
			if !wit.early {
				wit.early = true
				recs := append([]rxRec(nil), wit.recs...)
				cues = func() { c.cue(recs, wit.w, wit.commitAt) }
			}
			settle = func() {
				if cues != nil {
					cues()
				}
				c.settle(wit.recs, wit.w, wit.commitAt, wit.commitAt, true)
				c.drop()
			}
		}
	}
	c.unlock(nil)
	a.cancel()
	if closeConn != nil {
		_ = closeConn.Close()
	}
	if settle != nil {
		settle()
	}
}

// cueWitnessed hands out the cues of a race won while witnesses ran: when the last
// witness's budget is over, a witness still running counts as silent.
func (c *rxRelayConn) cueWitnessed() {
	c.mu.Lock()
	wit := c.wit
	if wit == nil || wit.early { // all done meanwhile: the last one gave the cues
		c.mu.Unlock()
		return
	}
	wit.early = true
	recs := append([]rxRec(nil), wit.recs...)
	for i := range recs {
		if r := &recs[i]; r.state == rxAtDialing || r.state == rxAtReading { // a witness still at it
			r.silent = true
		}
	}
	c.mu.Unlock()
	c.cue(recs, wit.w, wit.commitAt)
}

// cue hands out the member cues of a fixed winner (see the file comment): a member whose
// attempts all gave cues may be verified. It blames nobody.
func (c *rxRelayConn) cue(recs []rxRec, w rxRec, tw time.Time) {
	c.mu.Lock()
	s := c.s
	c.mu.Unlock()
	if s == nil || c.target == "" || !s.genIs(c.gen) {
		return
	}
	for _, m := range rxMembersProven(recs, w, rxCued(recs, w, tw)) {
		s.memberCue(m, c.target, w.cand.member)
	}
}

// settle hands out the proofs of a fixed winner and logs a relay. hello: the winner's
// ServerHello won the race (the target speaks TLS), so the connection's host:port may
// serve the target handshake (§17); a direct commit's first bytes may be anything.
func (c *rxRelayConn) settle(recs []rxRec, w rxRec, commitAt, tw time.Time, hello bool) {
	proven := rxProven(recs, w, tw)
	c.mu.Lock()
	s := c.s
	c.mu.Unlock()
	if s == nil {
		return
	}
	if w.idx != 0 {
		first := recs[0]
		note := ""
		if len(proven) == 0 {
			note = ", no penalty"
		}
		log.Infoln("[SmartLite] %s: %s %s (%s), retried via %s: ok%s",
			s.f.Name(), first.cand, rxDescribe(first, commitAt), c.meta.RemoteAddress(), w.cand, note)
	}
	if len(proven) == 0 || c.target == "" || !s.genIs(c.gen) {
		return
	}
	cool, cg := s.coolingGen()
	if cool { // a widespread problem: nobody is blamed (the cues still go)
		log.Debugln("[SmartLite] %s: %d attempt(s) failed for %s, not blamed: widespread problem",
			s.f.Name(), len(proven), c.target)
		return
	}
	// node proofs within the winner's url-test member go to that group (void if a
	// cooldown starts before the inner group takes them)
	valid := func() bool { return s.coolGen.Load() == cg }
	for _, r := range proven {
		if r.cand.inner != nil && r.cand.inner == w.cand.inner {
			r.cand.inner.rx.chargeIf(r.cand.inner, r.cand.leaf, c.target, valid)
		}
	}
	// member proofs: every other member whose attempts were all proven bad
	addr := ""
	if hello {
		addr = rxShakeAddr(&c.meta)
	}
	for _, m := range rxMembersProven(recs, w, proven) {
		s.memberProof(m, c.target, addr, w.cand.member)
	}
}

// rxMembersProven returns the members other than the winner's whose attempts in recs are
// all in proven, in plan order.
func rxMembersProven(recs []rxRec, w rxRec, proven []rxRec) []C.Proxy {
	if len(proven) == 0 {
		return nil
	}
	var out []C.Proxy
	for i, r := range recs {
		m := r.cand.member
		if m == w.cand.member || rxSeenMember(recs[:i], m) {
			continue
		}
		all := true
		for _, q := range recs {
			if q.cand.member == m && !rxInRecs(proven, q.idx) {
				all = false
				break
			}
		}
		if all {
			out = append(out, m)
		}
	}
	return out
}

func rxSeenMember(recs []rxRec, m C.Proxy) bool {
	for _, r := range recs {
		if r.cand.member == m {
			return true
		}
	}
	return false
}

func rxInRecs(recs []rxRec, idx int) bool {
	for _, r := range recs {
		if r.idx == idx {
			return true
		}
	}
	return false
}

// rxFair reports whether winner w, which answered at tw, can speak for loser r (on
// another node): started no earlier, answered within r's budget of its own start.
func rxFair(r, w rxRec, tw time.Time) bool {
	return r.budget > 0 && !w.start.Before(r.start) && tw.Sub(w.start) <= r.budget
}

// rxSameNode reports whether r is w or dialed w's node: the same node is no control for
// itself.
func rxSameNode(r, w rxRec) bool {
	return r.idx == w.idx || r.cand.leaf == w.cand.leaf || r.cand.leaf.Name() == w.cand.leaf.Name()
}

// rxCued returns the attempts that give a cue against their node (see the file
// comment): failed outright, or silent for their whole budget while w answered fairly.
func rxCued(recs []rxRec, w rxRec, tw time.Time) []rxRec {
	var out []rxRec
	for _, r := range recs {
		if !rxSameNode(r, w) && (r.state == rxAtFailed || (r.silent && rxFair(r, w, tw))) {
			out = append(out, r)
		}
	}
	return out
}

// rxProven returns the attempts the winner w proves bad (see the file comment): failed
// outright, or no reply up to the plan's deadline (timed out) while w answered fairly. A
// loser cancelled at the commit, or a witness that answered later, only lost the race.
func rxProven(recs []rxRec, w rxRec, tw time.Time) []rxRec {
	var out []rxRec
	for _, r := range recs {
		if !rxSameNode(r, w) && (r.state == rxAtFailed || (r.state == rxAtTimedOut && rxFair(r, w, tw))) {
			out = append(out, r)
		}
	}
	return out
}

// onProvenBad: a's node or member was proven bad elsewhere; unless its replacement is
// already running, the next attempt starts now.
func (c *rxRelayConn) onProvenBad(a *rxAttempt) {
	c.mu.Lock()
	if !a.state.live() || !c.racingLocked() || c.laterLiveLocked(a) {
		c.mu.Unlock()
		return
	}
	now := time.Now()
	c.startLocked(now)
	c.timer.Reset(c.nextEventLocked(now))
	c.bumpLocked()
	c.mu.Unlock()
}

// waitLocked waits (lock held, released meanwhile) for a change or the caller's deadline
// of the direction.
func (c *rxRelayConn) waitLocked(read bool) error {
	dl := c.writeDL
	if read {
		dl = c.readDL
	}
	ch := c.changed
	if dl.IsZero() {
		c.mu.Unlock()
		<-ch
		c.mu.Lock()
		return nil
	}
	d := time.Until(dl)
	if d <= 0 {
		return os.ErrDeadlineExceeded
	}
	t := time.NewTimer(d)
	c.mu.Unlock()
	select {
	case <-ch:
		t.Stop()
		c.mu.Lock()
		return nil
	case <-t.C:
		c.mu.Lock()
		return os.ErrDeadlineExceeded
	}
}

// rxNoRetryError is a write error of a relayed connection: the plan is used and client
// bytes may be on a route already, so the tunnel's generic retry must not dial again and
// resend them (C.ErrRXNoRetry). It keeps the cause, and its timeout answer.
type rxNoRetryError struct{ err error }

func (e *rxNoRetryError) Error() string   { return e.err.Error() }
func (e *rxNoRetryError) Unwrap() []error { return []error{C.ErrRXNoRetry, e.err} }
func (e *rxNoRetryError) Timeout() bool {
	var ne net.Error
	return errors.As(e.err, &ne) && ne.Timeout()
}
func (e *rxNoRetryError) Temporary() bool { return false }

func rxNoRetry(err error) error {
	if err == nil || errors.Is(err, C.ErrRXNoRetry) {
		return err
	}
	return &rxNoRetryError{err}
}

// rxWrittenOf is how much of b, the tail of the bytes a failed flush had to write,
// reached the route.
func rxWrittenOf(b []byte, left int) int {
	n := len(b) - left
	if n < 0 {
		return 0
	}
	return n
}

// Write implements net.Conn. Its errors stop the tunnel's retry (rxNoRetry); the count
// is what reached the route.
func (c *rxRelayConn) Write(b []byte) (int, error) {
	n, err := c.write(b)
	return n, rxNoRetry(err)
}

func (c *rxRelayConn) write(b []byte) (int, error) {
	c.mu.Lock()
	for {
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		switch c.phase {
		case rxRlPass:
			c.mu.Unlock()
			return c.writeWinner(b)
		case rxRlFailed:
			err := c.failErr
			c.mu.Unlock()
			return 0, err
		case rxRlIdle:
			return c.firstWriteLocked(b)
		}
		// armed: bytes after the ClientHello wait for the winner
		if err := c.waitLocked(false); err != nil {
			c.mu.Unlock()
			return 0, err
		}
	}
}

// firstWriteLocked takes the client's first bytes (c.mu held, released on return).
func (c *rxRelayConn) firstWriteLocked(b []byte) (int, error) {
	c.wrote = true
	now := time.Now()
	if len(b) == 0 { // tunnel's handshake write without data
		if len(c.hello) > 0 {
			c.mu.Unlock()
			return 0, nil
		}
		c.unlock(c.commitLocked(c.cur, rxCommitDirect, now)) // nothing to replay
		return c.writeWinner(b)
	}
	var kind rxHelloKind
	var n, need int
	if len(c.hello) == 0 {
		kind, n, need, _ = rxClassifyHello(b)
		switch kind {
		case rxHelloReplay:
			c.hello = append(make([]byte, 0, n), b[:n]...)
			if len(b) > n {
				c.extra = append([]byte(nil), b[n:]...)
			}
		case rxHelloMore:
			size := need
			if size < len(b) {
				size = len(b)
			}
			c.hello = append(make([]byte, 0, size), b...)
			c.mu.Unlock()
			return len(b), nil
		default:
			c.unlock(c.commitLocked(c.cur, rxCommitDirect, now))
			return c.writeWinner(b)
		}
	} else {
		appended := false
		if len(c.hello)+len(b) > rxFailoverBufCap {
			kind = rxHelloNo // too much to keep: pass through as upstream
		} else {
			c.hello = append(c.hello, b...)
			appended = true
			kind, n, _, _ = rxClassifyHello(c.hello)
		}
		switch kind {
		case rxHelloReplay:
			if len(c.hello) > n {
				c.extra = append([]byte(nil), c.hello[n:]...)
				c.hello = c.hello[:n:n]
			}
		case rxHelloMore:
			c.mu.Unlock()
			return len(b), nil
		default:
			// the kept bytes (with b when it fit) become the winner's unsent bytes and
			// go first, in order
			c.unlock(c.commitLocked(c.cur, rxCommitDirect, now))
			if !appended {
				return c.writeWinner(b)
			}
			if err := c.flushUnsent(); err != nil {
				return c.writtenOf(b), err
			}
			return len(b), nil
		}
	}

	// a replayable ClientHello: race
	c.phase = rxRlArmed
	c.startDueLocked(now)
	c.timer.Reset(c.nextEventLocked(now))
	cur := c.cur
	c.bumpLocked() // routes that connected meanwhile wait in run: they replay now
	c.mu.Unlock()
	c.service(cur, true) // the first route is served here: no goroutine of its own

	c.mu.Lock()
	for {
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		switch c.phase {
		case rxRlPass:
			c.mu.Unlock()
			// the bytes after the ClientHello are the winner's unsent bytes: written by
			// the commit, or by this flush if it has not come to them yet
			if err := c.flushUnsent(); err != nil {
				return c.writtenOf(b), err
			}
			return len(b), nil
		case rxRlFailed:
			err := c.failErr
			c.mu.Unlock()
			return 0, err
		}
		if err := c.waitLocked(false); err != nil {
			c.mu.Unlock()
			return 0, err
		}
	}
}

// Read implements net.Conn.
func (c *rxRelayConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	for {
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		switch c.phase {
		case rxRlPass:
			if len(c.pending) > 0 {
				n := copy(p, c.pending)
				c.pending = c.pending[n:]
				if len(c.pending) == 0 {
					c.pending = nil
				}
				c.mu.Unlock()
				return n, nil
			}
			if err := c.readErr; err != nil { // read with the reply: it comes after it, once
				c.readErr = nil
				c.mu.Unlock()
				return 0, err
			}
			conn, late := c.winner.conn, c.late
			c.mu.Unlock()
			n, err := conn.Read(p)
			if late != nil && n > 0 {
				c.settleLate(late)
			}
			return n, err
		case rxRlFailed:
			err := c.failErr
			c.mu.Unlock()
			return 0, err
		case rxRlIdle:
			if !c.wrote { // a read before any write: the server speaks first
				c.unlock(c.commitLocked(c.cur, rxCommitDirect, time.Now()))
				c.mu.Lock()
				continue
			}
		}
		if err := c.waitLocked(true); err != nil {
			c.mu.Unlock()
			return 0, err
		}
	}
}

// settleLate gives the proofs of a direct commit once the winner sent its first byte.
func (c *rxRelayConn) settleLate(late *rxLate) {
	c.mu.Lock()
	if c.late != late {
		c.mu.Unlock()
		return
	}
	c.late = nil
	c.mu.Unlock()
	tw := time.Now()
	c.cue(late.recs, late.w, tw)
	c.settle(late.recs, late.w, late.commitAt, tw, false)
	c.drop()
}

// passConn returns the winner once the coordinator only passes data through.
func (c *rxRelayConn) passConn() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == rxRlPass && !c.closed && len(c.pending) == 0 && c.readErr == nil && c.late == nil &&
		len(c.unsent) == 0 && !c.flushing && c.flushErr == nil {
		return c.winner.conn
	}
	return nil
}

func (c *rxRelayConn) current() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentLocked()
}

func (c *rxRelayConn) currentLocked() C.Conn {
	if c.winner != nil {
		return c.winner.conn
	}
	if c.cur != nil {
		return c.cur.conn
	}
	return nil
}

// ReadBuffer implements N.ExtendedReader.
func (c *rxRelayConn) ReadBuffer(buffer *buf.Buffer) error {
	if conn := c.passConn(); conn != nil {
		return conn.ReadBuffer(buffer)
	}
	n, err := c.Read(buffer.FreeBytes())
	buffer.Truncate(n)
	if n > 0 && err == io.EOF {
		return nil
	}
	return err
}

// WriteBuffer implements N.ExtendedWriter, with rx7's headroom check: the caller sized
// buffer for the route current when its copy started, the winner may need more.
func (c *rxRelayConn) WriteBuffer(buffer *buf.Buffer) error {
	if conn := c.passConn(); conn != nil {
		if buffer.Start() >= N.CalculateFrontHeadroom(conn) && buffer.FreeLen() >= N.CalculateRearHeadroom(conn) {
			return conn.WriteBuffer(buffer)
		}
		defer buffer.Release()
		_, err := conn.Write(buffer.Bytes())
		return err
	}
	defer buffer.Release()
	_, err := c.Write(buffer.Bytes())
	return err
}

// Close implements net.Conn; it ends the plan and every route.
func (c *rxRelayConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	now := time.Now()
	var cancels []context.CancelFunc
	var closes []io.Closer
	for _, a := range c.attempts {
		if a.state == rxAtWitness {
			// the race is over: a witness's evidence does not depend on the client, so
			// it runs up to the plan's deadline at the latest and closes itself
			continue
		}
		cancels = append(cancels, a.cancel)
		if a.state.live() {
			a.state, a.end = rxAtCancelled, now
		}
		c.endLocked(a)
		if a.conn != nil && !a.connClosed {
			a.connClosed = true
			closes = append(closes, a.conn)
		}
	}
	if c.timer != nil {
		c.timer.Stop()
	}
	lateDropped := c.late != nil // its proofs are not given out: its hold ends here
	c.hello, c.extra, c.pending, c.late, c.onRoute, c.unsent = nil, nil, nil, nil, nil, nil
	c.bumpLocked()
	c.unlock(func() {
		for _, cancel := range cancels {
			cancel()
		}
		for _, cl := range closes {
			_ = cl.Close()
		}
		if lateDropped {
			c.drop()
		}
	})
	return nil
}

// CloseWrite half-closes the winner; before there is one, at the commit.
//
// While the client's first bytes are undecided (idle) no more can come, so the route
// that connected first is fixed now, with what was kept. While a race runs the
// half-close waits for the winner. Either way it follows the client's bytes.
func (c *rxRelayConn) CloseWrite() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	switch c.phase {
	case rxRlPass:
	case rxRlIdle:
		c.writeShut = true
		c.unlock(c.commitLocked(c.cur, rxCommitDirect, time.Now())) // flushes, then half-closes
		return c.writeErr()
	default:
		c.writeShut = true
		c.mu.Unlock()
		return nil
	}
	conn := c.winner.conn
	c.mu.Unlock()
	c.wmu.Lock()
	err := c.flushUnsentW()
	ok := false
	if err == nil {
		ok, err = rxCloseWrite(conn)
	}
	c.wmu.Unlock()
	if ok || err != nil {
		return err
	}
	return c.Close() // what N.Relay does for a connection without half-close
}

// flushUnsent writes the client bytes the winner has not got yet, once, before any
// later write.
func (c *rxRelayConn) flushUnsent() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.flushUnsentW()
}

// flushUnsentW is flushUnsent with c.wmu held.
func (c *rxRelayConn) flushUnsentW() error {
	c.mu.Lock()
	if c.flushErr != nil || len(c.unsent) == 0 || c.winner == nil {
		err := c.flushErr
		c.mu.Unlock()
		return err
	}
	data, conn := c.unsent, c.winner.conn
	c.unsent, c.flushing = nil, true
	c.mu.Unlock()
	n, err := conn.Write(data)
	c.mu.Lock()
	c.flushing = false
	if err != nil {
		c.flushErr, c.flushLeft = err, len(data)-n
	}
	c.mu.Unlock()
	return err
}

// writtenOf is how much of b, the last bytes of the unsent ones, reached the route
// before the flush failed.
func (c *rxRelayConn) writtenOf(b []byte) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return rxWrittenOf(b, c.flushLeft)
}

// writeErr is the error of a failed flush, if any.
func (c *rxRelayConn) writeErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.flushErr
}

// writeWinner writes b to the winner after the unsent bytes.
func (c *rxRelayConn) writeWinner(b []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.flushUnsentW(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	conn := c.winner.conn
	c.mu.Unlock()
	return conn.Write(b)
}

func (c *rxRelayConn) setDeadline(read, write bool, t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if read {
		c.readDL = t
	}
	if write {
		c.writeDL = t
	}
	if c.phase != rxRlPass || c.closed {
		c.bumpLocked() // waiters look at the new deadline
		return nil
	}
	conn := c.winner.conn
	switch {
	case read && write:
		// both setters: deadline.Conn (around most proxy connections) keeps the read
		// deadline in its own pipe, which SetDeadline passes by
		if err := conn.SetReadDeadline(t); err != nil {
			return err
		}
		return conn.SetWriteDeadline(t)
	case read:
		return conn.SetReadDeadline(t)
	default:
		return conn.SetWriteDeadline(t)
	}
}

func (c *rxRelayConn) SetDeadline(t time.Time) error      { return c.setDeadline(true, true, t) }
func (c *rxRelayConn) SetReadDeadline(t time.Time) error  { return c.setDeadline(true, false, t) }
func (c *rxRelayConn) SetWriteDeadline(t time.Time) error { return c.setDeadline(false, true, t) }

func (c *rxRelayConn) LocalAddr() net.Addr  { return c.current().LocalAddr() }
func (c *rxRelayConn) RemoteAddr() net.Addr { return c.current().RemoteAddr() }

// Chains implements C.Connection: the winner's, or before it is fixed the route that
// connected first with the callers' entries.
func (c *rxRelayConn) Chains() C.Chain {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn := c.currentLocked()
	if c.phase == rxRlPass {
		return conn.Chains()
	}
	chain := append(C.Chain(nil), conn.Chains()...)
	for _, a := range c.chains {
		chain = append(chain, a.Name())
	}
	return chain
}

// ProviderChains implements C.Connection.
func (c *rxRelayConn) ProviderChains() C.Chain {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn := c.currentLocked()
	if c.phase == rxRlPass {
		return conn.ProviderChains()
	}
	chain := append(C.Chain(nil), conn.ProviderChains()...)
	for _, a := range c.chains {
		chain = append(chain, a.ProxyInfo().ProviderName)
	}
	return chain
}

// RemoteDestination implements C.Connection.
func (c *rxRelayConn) RemoteDestination() string { return c.current().RemoteDestination() }

// AppendToChains implements C.Connection; the winner gets the entries when it is fixed.
func (c *rxRelayConn) AppendToChains(a C.ProxyAdapter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == rxRlPass {
		c.winner.conn.AppendToChains(a)
		return
	}
	c.chains = append(c.chains, a)
}

// RXOnRoute registers fn to run once the route is fixed (at once if it is): the
// connection tracker refreshes its chains and remote destination then.
func (c *rxRelayConn) RXOnRoute(fn func(C.Connection)) {
	c.mu.Lock()
	if c.phase != rxRlPass {
		if !c.closed {
			c.onRoute = append(c.onRoute, fn)
		}
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	fn(c)
}

// NeedHandshake is true until the route is fixed, so the tunnel writes the client's
// first bytes at once (inside its dial step); after that it is the winner's.
func (c *rxRelayConn) NeedHandshake() bool {
	c.mu.Lock()
	if c.phase != rxRlPass {
		c.mu.Unlock()
		return true
	}
	conn := c.winner.conn
	c.mu.Unlock()
	return N.NeedHandshake(conn)
}

// Upstream, ReaderReplaceable and WriterReplaceable let sing's copy unwrap the relay
// once it only passes data through.
func (c *rxRelayConn) Upstream() any                   { return c.current() }
func (c *rxRelayConn) ReaderReplaceable() bool         { return c.passConn() != nil }
func (c *rxRelayConn) WriterReplaceable() bool         { return c.passConn() != nil }
func (c *rxRelayConn) ReaderPossiblyReplaceable() bool { return c.passConn() == nil }
func (c *rxRelayConn) WriterPossiblyReplaceable() bool { return c.passConn() == nil }
