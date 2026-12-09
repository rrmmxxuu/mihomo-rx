package outboundgroup

// mihomo-rx: per-connection failover for url-test groups.
//
//	failover: true          retry a broken connection through another member
//	failover-timeout: 3000  cap in ms of the "no reply" timeout
//
//  1. A failed dial (TCP or UDP) is retried once through the best other member.
//  2. A TCP connection whose first write is a TLS ClientHello is watched until the
//     first byte comes back; the client's bytes are kept meanwhile (64 KiB at most,
//     more disarms the watch). If no byte arrives within T = clamp(2 x the node's
//     median delay, 1.5 s, failover-timeout), or the connection fails before any
//     byte, the kept bytes are replayed on a connection through the best other
//     member. The first connection stays open until the replay is sent and wins if
//     it answers meanwhile. At most one retry per connection; after the first byte
//     the wrapper only passes data through and lets sing's copy unwrap it.
//  3. The first member is blamed only with proof: the other member answered (its
//     first byte; within T when the first member was retried for being silent or
//     closing). Then it is marked suspect and charged a real failure, which adds
//     fail-penalty to its score for 10 minutes, and other connections still waiting
//     on it retry at once. When the other member fails too, nobody is blamed.
//
// Health checks (a URL test of the group itself) and a pinned member are not retried.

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

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/network"
)

const (
	rxDefaultFailoverTimeout = 3000 * time.Millisecond
	rxMinFailoverTimeout     = 500 * time.Millisecond
	rxMaxFailoverTimeout     = 30 * time.Second
	rxReplyTimeoutFloor      = 1500 * time.Millisecond
	rxFailoverBufCap         = 64 << 10
	rxRealFailWindow         = 10 * time.Minute
	rxRealFailDedup          = 5 * time.Second // one incident, however many connections saw it
	rxMaxRealFails           = rxMaxScoreWindow
)

var errRXNoAlternative = errors.New("no other member")

func rxFailoverTimeoutOption(ms int) time.Duration {
	if ms <= 0 {
		return rxDefaultFailoverTimeout
	}
	d := time.Duration(ms) * time.Millisecond
	if d < rxMinFailoverTimeout {
		d = rxMinFailoverTimeout
	}
	if d > rxMaxFailoverTimeout {
		d = rxMaxFailoverTimeout
	}
	return d
}

// --- group side -----------------------------------------------------------------

// realFailsLocked counts the real failures charged to p in the last 10 minutes.
func (r *rxURLTest) realFailsLocked(p C.Proxy, now time.Time) int64 {
	var n int64
	for _, t := range r.realFails[p] {
		if now.Sub(t) <= rxRealFailWindow {
			n++
		}
	}
	return n
}

func (r *rxURLTest) pruneRealFailsLocked(proxies []C.Proxy, now time.Time) {
	for p, fails := range r.realFails {
		if !rxIsMember(p, proxies) {
			delete(r.realFails, p)
			continue
		}
		i := 0
		for i < len(fails) && now.Sub(fails[i]) > rxRealFailWindow {
			i++
		}
		switch {
		case i == len(fails):
			delete(r.realFails, p)
		case i > 0:
			r.realFails[p] = append([]time.Time(nil), fails[i:]...)
		}
	}
}

// charge blames p for a failure another member proved: selection leaves p at once
// (suspect until its next own sample) and its score carries the failure for 10 minutes.
// Connections still waiting for p's first byte retry now.
func (r *rxURLTest) charge(u *URLTest, p C.Proxy) {
	now := time.Now()
	r.mu.Lock()
	r.suspect[p] = now
	if r.committed == p {
		r.committed = nil
	}
	fails := r.realFails[p]
	if n := len(fails); n == 0 || now.Sub(fails[n-1]) >= rxRealFailDedup {
		fails = append(fails, now)
		if len(fails) > rxMaxRealFails {
			fails = append([]time.Time(nil), fails[len(fails)-rxMaxRealFails:]...)
		}
		r.realFails[p] = fails
	}
	r.mu.Unlock()
	u.fastSingle.Reset()

	r.wmu.Lock()
	waiting := make([]*rxFailoverConn, 0, len(r.waiting[p]))
	for c := range r.waiting[p] {
		waiting = append(waiting, c)
	}
	r.wmu.Unlock()
	for _, c := range waiting {
		c.provenBad()
	}
	if len(waiting) > 0 {
		log.Infoln("[rx] %s: %s proven bad, %d waiting connection(s) retry now", u.Name(), p.Name(), len(waiting))
	}
}

// replyTimeout is T for a connection through p.
func (r *rxURLTest) replyTimeout(p C.Proxy, testUrl string) time.Duration {
	hist := rxHistory(p, testUrl)
	window := r.scoreWindow
	if window <= 0 {
		window = rxMaxScoreWindow
	}
	if len(hist) > window {
		hist = hist[len(hist)-window:]
	}
	delays := make([]int64, 0, len(hist))
	for _, h := range hist {
		if h.Delay != 0 {
			delays = append(delays, int64(h.Delay))
		}
	}
	if len(delays) == 0 {
		return r.failoverTimeout
	}
	t := 2 * time.Duration(rxMedian(delays)) * time.Millisecond
	if t < rxReplyTimeoutFloor {
		t = rxReplyTimeoutFloor
	}
	if t > r.failoverTimeout {
		t = r.failoverTimeout
	}
	return t
}

// pickAlt returns the best alive member other than failed (non-suspects first), or nil.
func (r *rxURLTest) pickAlt(u *URLTest, failed C.Proxy, udp bool) C.Proxy {
	var proxies []C.Proxy
	for _, p := range u.GetProxies(false) {
		if p == failed || p.Name() == failed.Name() || (udp && !p.SupportUDP()) {
			continue
		}
		proxies = append(proxies, p)
	}
	if len(proxies) == 0 {
		return nil
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	alt, _ := r.bestLocked(u.testUrl, proxies, func(p C.Proxy) bool { return r.isSuspectLocked(p, u.testUrl, now) })
	if alt == nil {
		alt, _ = r.bestLocked(u.testUrl, proxies, nil)
	}
	return alt
}

// rxFailoverAllowed: not for health checks (they measure the member itself, and recheck
// covers them), not for a pinned member, and only with another member to go to.
func (u *URLTest) rxFailoverAllowed(ctx context.Context, proxy C.Proxy) bool {
	r := u.rx
	if r == nil || !r.failover || proxy == nil || C.URLTestTraceFrom(ctx) != nil {
		return false
	}
	r.mu.Lock()
	pinned := r.pinned == proxy
	r.mu.Unlock()
	return !pinned && len(u.GetProxies(false)) > 1
}

// rxFailoverDial runs at the end of URLTest.DialContext with the upstream result.
func (u *URLTest) rxFailoverDial(ctx context.Context, metadata *C.Metadata, proxy C.Proxy, c C.Conn, err error) (C.Conn, error) {
	if !u.rxFailoverAllowed(ctx, proxy) {
		return c, err
	}
	if err == nil {
		return newRXFailoverConn(ctx, u, proxy, metadata, c, rxFoIdle, nil, ""), nil
	}
	if ctx.Err() != nil {
		return c, err
	}
	alt := u.rx.pickAlt(u, proxy, false)
	if alt == nil {
		return c, err
	}
	reason := fmt.Sprintf("dial failed (%v)", err)
	ac, aerr := alt.DialContext(ctx, metadata)
	if aerr != nil {
		if ctx.Err() == nil {
			log.Infoln("[rx] %s: %s %s (%s), %s failed too: destination problem, no penalty",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
		}
		return c, err
	}
	ac.AppendToChains(u)
	// blame proxy once alt has answered
	return newRXFailoverConn(ctx, u, proxy, metadata, ac, rxFoAlt, alt, reason), nil
}

// rxFailoverListen runs at the end of URLTest.ListenPacketContext: UDP gets dial retry
// only, and a working listen through the other member is the proof.
func (u *URLTest) rxFailoverListen(ctx context.Context, metadata *C.Metadata, proxy C.Proxy, pc C.PacketConn, err error) (C.PacketConn, error) {
	if err == nil || ctx.Err() != nil || !u.rxFailoverAllowed(ctx, proxy) {
		return pc, err
	}
	alt := u.rx.pickAlt(u, proxy, true)
	if alt == nil {
		return pc, err
	}
	reason := fmt.Sprintf("udp dial failed (%v)", err)
	apc, aerr := alt.ListenPacketContext(ctx, metadata)
	if aerr != nil {
		if ctx.Err() == nil {
			log.Infoln("[rx] %s: %s %s (%s), %s failed too: destination problem, no penalty",
				u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
		}
		return pc, err
	}
	apc.AppendToChains(u)
	log.Infoln("[rx] %s: %s %s (%s), retried via %s: ok", u.Name(), proxy.Name(), reason, metadata.RemoteAddress(), alt.Name())
	u.rx.charge(u, proxy)
	return apc, nil
}

// rxDetached keeps a context's values but not its deadline or cancellation (go1.20 has
// no context.WithoutCancel): the dial context of a connection ends long before a retry.
type rxDetached struct{ parent context.Context }

func (d rxDetached) Deadline() (time.Time, bool) { return time.Time{}, false }
func (d rxDetached) Done() <-chan struct{}       { return nil }
func (d rxDetached) Err() error                  { return nil }
func (d rxDetached) Value(key any) any           { return d.parent.Value(key) }

func rxIsClientHello(b []byte) bool {
	// TLS record: handshake (0x16), version 3.x, then handshake type ClientHello (1)
	return len(b) >= 6 && b[0] == 0x16 && b[1] == 0x03 && b[2] <= 0x04 && b[5] == 0x01
}

func rxDeadlinePassed(dl time.Time) bool {
	return !dl.IsZero() && !time.Now().Before(dl)
}

// rxCloseWrite half-closes conn if it can; ok is false when it cannot.
func rxCloseWrite(conn C.Conn) (ok bool, err error) {
	if wc, isWC := common.Cast[network.WriteCloser](conn); isWC {
		return true, wc.CloseWrite()
	}
	return false, nil
}

// --- connection side ------------------------------------------------------------

type rxFoPhase uint8

const (
	rxFoIdle   rxFoPhase = iota // nothing written yet
	rxFoArmed                   // a ClientHello went out: keeping client bytes, timer running
	rxFoSwitch                  // retrying through another member
	rxFoAlt                     // on the other member, waiting for its first byte (the proof)
	rxFoPass                    // plain pass-through, final
)

// rxSwitch is one retry through another member.
type rxSwitch struct {
	done     chan struct{} // closed when the retry is over, whatever the outcome
	finished bool
	aborted  bool // the first member answered meanwhile
	cancel   context.CancelFunc
	conn     C.Conn // the new connection once dialed, so Close can stop its replay
}

type rxFailoverConn struct {
	u       *URLTest
	primary C.Proxy
	meta    C.Metadata    // copy of the dial metadata, for the retry
	timeout time.Duration // T of primary

	mu        sync.Mutex
	base      context.Context // the dial context's values; nil once no retry can happen
	conn      C.Conn
	gen       uint32 // bumped when conn is replaced
	phase     rxFoPhase
	buf       []byte
	timer     *time.Timer
	sw        *rxSwitch
	closed    bool
	alt       C.Proxy
	reason    string        // why primary was left
	altSince  time.Time     // when alt got the client's bytes
	proofIn   time.Duration // alt must answer within this to blame primary; 0 = any time
	readDL    time.Time
	writeDL   time.Time
	dlChanged chan struct{} // closed and replaced when a deadline changes
	writeShut bool
	chains    []C.ProxyAdapter // appended by callers after the dial
}

var _ C.Conn = (*rxFailoverConn)(nil)

func newRXFailoverConn(ctx context.Context, u *URLTest, primary C.Proxy, metadata *C.Metadata, conn C.Conn, phase rxFoPhase, alt C.Proxy, reason string) *rxFailoverConn {
	c := &rxFailoverConn{
		u:         u,
		primary:   primary,
		meta:      *metadata,
		timeout:   u.rx.replyTimeout(primary, u.testUrl),
		base:      rxDetached{ctx},
		conn:      conn,
		phase:     phase,
		alt:       alt,
		reason:    reason,
		dlChanged: make(chan struct{}),
	}
	if phase == rxFoAlt {
		c.base = nil
		c.altSince = time.Now()
	}
	return c
}

func (c *rxFailoverConn) current() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

// passConn returns the final connection once the wrapper only passes data through.
func (c *rxFailoverConn) passConn() C.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == rxFoPass && !c.closed {
		return c.conn
	}
	return nil
}

func (c *rxFailoverConn) dest() string { return c.meta.RemoteAddress() }

func (c *rxFailoverConn) armLocked(b []byte) {
	c.phase = rxFoArmed
	c.buf = append(make([]byte, 0, len(b)), b...)
	c.timer = time.AfterFunc(c.timeout, c.onTimeout)
	r := c.u.rx
	r.wmu.Lock()
	set := r.waiting[c.primary]
	if set == nil {
		set = map[*rxFailoverConn]struct{}{}
		r.waiting[c.primary] = set
	}
	set[c] = struct{}{}
	r.wmu.Unlock()
}

// leaveArmedLocked stops the timer and the registration; safe to call in any phase.
func (c *rxFailoverConn) leaveArmedLocked() {
	if c.timer == nil {
		return
	}
	c.timer.Stop()
	c.timer = nil
	r := c.u.rx
	r.wmu.Lock()
	if set := r.waiting[c.primary]; set != nil {
		delete(set, c)
		if len(set) == 0 {
			delete(r.waiting, c.primary)
		}
	}
	r.wmu.Unlock()
}

func (c *rxFailoverConn) passLocked() {
	c.leaveArmedLocked()
	c.phase = rxFoPass
	c.buf = nil
	c.base = nil
}

func (c *rxFailoverConn) onTimeout() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.phase == rxFoArmed {
		c.startSwitchLocked(fmt.Sprintf("no reply in %dms", c.timeout.Milliseconds()), c.timeout)
	}
}

// provenBad: another connection proved primary bad; retry now if still waiting.
func (c *rxFailoverConn) provenBad() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.phase == rxFoArmed {
		c.startSwitchLocked("no reply yet, proven bad on another connection", c.timeout)
	}
}

func (c *rxFailoverConn) startSwitchLocked(reason string, proofIn time.Duration) {
	c.leaveArmedLocked()
	base := c.base
	if base == nil { // cannot happen while armed; never dial with a nil context
		base = context.Background()
	}
	ctx, cancel := context.WithTimeout(base, C.DefaultTCPTimeout)
	sw := &rxSwitch{done: make(chan struct{}), cancel: cancel}
	c.sw, c.phase, c.reason, c.proofIn = sw, rxFoSwitch, reason, proofIn
	data := c.buf
	c.buf, c.base = nil, nil
	go c.runSwitch(ctx, sw, c.conn, data)
}

func (c *rxFailoverConn) finishSwitchLocked(sw *rxSwitch) {
	if !sw.finished {
		sw.finished = true
		close(sw.done)
	}
}

// runSwitch dials the other member and replays data; the first connection is closed
// only once the replay went out.
func (c *rxFailoverConn) runSwitch(ctx context.Context, sw *rxSwitch, old C.Conn, data []byte) {
	defer sw.cancel()
	alt := c.u.rx.pickAlt(c.u, c.primary, false)
	var nc C.Conn
	err := errRXNoAlternative
	if alt != nil {
		m := c.meta
		nc, err = alt.DialContext(ctx, &m)
		if err == nil {
			c.mu.Lock()
			live := !c.closed && !sw.aborted
			if live {
				sw.conn = nc
			}
			c.mu.Unlock()
			if !live {
				_ = nc.Close()
				return
			}
			if _, err = nc.Write(data); err != nil {
				_ = nc.Close()
				nc = nil
			}
		}
	}

	c.mu.Lock()
	if c.closed || sw.aborted || c.sw != sw {
		c.mu.Unlock()
		if nc != nil {
			_ = nc.Close()
		}
		return
	}
	if nc == nil { // keep the first connection, like upstream
		c.phase = rxFoPass
		c.finishSwitchLocked(sw)
		reason := c.reason
		c.mu.Unlock()
		if alt == nil {
			log.Debugln("[rx] %s: %s %s (%s), no other member to retry", c.u.Name(), c.primary.Name(), reason, c.dest())
		} else {
			log.Infoln("[rx] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name(), err)
		}
		return
	}
	nc.AppendToChains(c.u)
	for _, a := range c.chains {
		nc.AppendToChains(a)
	}
	if !c.readDL.IsZero() {
		_ = nc.SetReadDeadline(c.readDL)
	}
	if !c.writeDL.IsZero() {
		_ = nc.SetWriteDeadline(c.writeDL)
	}
	c.conn, c.gen, c.phase = nc, c.gen+1, rxFoAlt
	c.alt, c.altSince = alt, time.Now()
	shut := c.writeShut
	c.finishSwitchLocked(sw)
	c.mu.Unlock()

	_ = old.Close()
	if shut {
		if ok, _ := rxCloseWrite(nc); !ok {
			_ = c.Close()
		}
	}
}

// gotData records the first byte read from the connection of generation gen. False
// means the bytes came from a connection already replaced and must be dropped.
func (c *rxFailoverConn) gotData(gen uint32) bool {
	c.mu.Lock()
	if gen != c.gen {
		c.mu.Unlock()
		return false
	}
	switch c.phase {
	case rxFoIdle, rxFoArmed:
		c.passLocked()
	case rxFoSwitch: // the first member answered while the other was being dialed: keep it
		sw := c.sw
		sw.aborted = true
		sw.cancel()
		pending := sw.conn
		c.finishSwitchLocked(sw)
		c.passLocked()
		reason := c.reason
		c.mu.Unlock()
		if pending != nil {
			_ = pending.Close()
		}
		log.Debugln("[rx] %s: %s %s (%s) but answered before the retry was ready, kept",
			c.u.Name(), c.primary.Name(), reason, c.dest())
		return true
	case rxFoAlt:
		inTime := c.proofIn == 0 || time.Since(c.altSince) <= c.proofIn
		alt, reason := c.alt, c.reason
		c.passLocked()
		c.mu.Unlock()
		if inTime {
			log.Infoln("[rx] %s: %s %s (%s), retried via %s: ok", c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name())
			c.u.rx.charge(c.u, c.primary)
		} else {
			log.Infoln("[rx] %s: %s %s (%s), %s answered late: slow destination, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name())
		}
		return true
	}
	c.mu.Unlock()
	return true
}

// wait blocks until sw is over, the deadline of the direction passes, or Close.
func (c *rxFailoverConn) wait(sw *rxSwitch, read bool) error {
	for {
		c.mu.Lock()
		if sw.finished {
			c.mu.Unlock()
			return nil
		}
		dl := c.writeDL
		if read {
			dl = c.readDL
		}
		changed := c.dlChanged
		c.mu.Unlock()

		var expired <-chan time.Time
		var timer *time.Timer
		if !dl.IsZero() {
			d := time.Until(dl)
			if d <= 0 {
				return os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(d)
			expired = timer.C
		}
		select {
		case <-sw.done:
			if timer != nil {
				timer.Stop()
			}
			return nil
		case <-expired:
			return os.ErrDeadlineExceeded
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

// failed handles an error of the connection of generation gen before its first byte.
// retry reports that the caller should try again on the current connection; otherwise
// it returns err (or the deadline error of the wait).
func (c *rxFailoverConn) failed(gen uint32, err error, read bool) (retry bool, _ error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false, err
	}
	if gen != c.gen {
		c.mu.Unlock()
		return true, nil
	}
	dl := c.writeDL
	if read {
		dl = c.readDL
	}
	var sw *rxSwitch
	switch c.phase {
	case rxFoArmed:
		if rxDeadlinePassed(dl) { // the caller's own deadline, not the node's fault
			c.mu.Unlock()
			return false, err
		}
		what := "write failed"
		if read {
			what = "closed before reply"
		}
		c.startSwitchLocked(fmt.Sprintf("%s (%v)", what, err), c.timeout)
		sw = c.sw
	case rxFoSwitch:
		sw = c.sw
	case rxFoAlt:
		if read && !rxDeadlinePassed(dl) {
			alt, reason := c.alt, c.reason
			c.passLocked()
			c.mu.Unlock()
			log.Infoln("[rx] %s: %s %s (%s), %s failed too (%v): destination problem, no penalty",
				c.u.Name(), c.primary.Name(), reason, c.dest(), alt.Name(), err)
			return false, err
		}
		c.mu.Unlock()
		return false, err
	default:
		c.mu.Unlock()
		return false, err
	}
	c.mu.Unlock()

	if werr := c.wait(sw, read); werr != nil {
		return false, werr
	}
	c.mu.Lock()
	swapped := c.gen != gen && !c.closed
	c.mu.Unlock()
	if swapped {
		return true, nil
	}
	return false, err
}

// Read implements net.Conn.
func (c *rxFailoverConn) Read(p []byte) (int, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		conn, gen, phase := c.conn, c.gen, c.phase
		c.mu.Unlock()

		n, err := conn.Read(p)
		if phase == rxFoPass {
			return n, err
		}
		if n > 0 {
			if c.gotData(gen) {
				return n, err
			}
			continue // stale bytes of a replaced connection
		}
		if err == nil {
			return 0, nil
		}
		retry, err := c.failed(gen, err, true)
		if !retry {
			return 0, err
		}
	}
}

// Write implements net.Conn.
func (c *rxFailoverConn) Write(b []byte) (int, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		switch c.phase {
		case rxFoSwitch: // the bytes must follow the replay
			sw := c.sw
			c.mu.Unlock()
			if err := c.wait(sw, false); err != nil {
				return 0, err
			}
			continue
		case rxFoIdle:
			if len(b) > 0 { // an empty write (tunnel's handshake without data) decides nothing
				if rxIsClientHello(b) {
					c.armLocked(b)
				} else {
					c.passLocked()
				}
			}
		case rxFoArmed:
			if len(c.buf)+len(b) > rxFailoverBufCap {
				c.passLocked() // too much to keep: behave like upstream
			} else {
				c.buf = append(c.buf, b...)
			}
		}
		conn, gen, kept := c.conn, c.gen, c.phase == rxFoArmed
		c.mu.Unlock()

		n, err := conn.Write(b)
		if err == nil || !kept {
			return n, err
		}
		// b is in the replay: a successful retry delivers it
		retry, ferr := c.failed(gen, err, false)
		if retry {
			return len(b), nil
		}
		return n, ferr
	}
}

// ReadBuffer implements N.ExtendedReader.
func (c *rxFailoverConn) ReadBuffer(buffer *buf.Buffer) error {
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

// WriteBuffer implements N.ExtendedWriter.
func (c *rxFailoverConn) WriteBuffer(buffer *buf.Buffer) error {
	if conn := c.passConn(); conn != nil {
		return conn.WriteBuffer(buffer)
	}
	defer buffer.Release()
	_, err := c.Write(buffer.Bytes())
	return err
}

// Close implements net.Conn; it also ends a retry in progress.
func (c *rxFailoverConn) Close() error {
	c.mu.Lock()
	var pending C.Conn
	if !c.closed {
		c.closed = true
		c.leaveArmedLocked()
		if sw := c.sw; sw != nil && !sw.finished {
			sw.cancel()
			pending = sw.conn
			c.finishSwitchLocked(sw)
		}
		c.buf, c.base = nil, nil
	}
	conn := c.conn
	c.mu.Unlock()
	if pending != nil {
		_ = pending.Close()
	}
	return conn.Close()
}

// CloseWrite half-closes the current connection and, after a retry, the new one.
func (c *rxFailoverConn) CloseWrite() error {
	c.mu.Lock()
	c.writeShut = true
	conn := c.conn
	c.mu.Unlock()
	if ok, err := rxCloseWrite(conn); ok {
		return err
	}
	return c.Close() // what N.Relay does for a connection without half-close
}

func (c *rxFailoverConn) setDeadlineLocked(read, write bool, t time.Time) error {
	if read {
		c.readDL = t
	}
	if write {
		c.writeDL = t
	}
	if c.phase != rxFoPass {
		close(c.dlChanged)
		c.dlChanged = make(chan struct{})
	}
	switch {
	case read && write:
		return c.conn.SetDeadline(t)
	case read:
		return c.conn.SetReadDeadline(t)
	default:
		return c.conn.SetWriteDeadline(t)
	}
}

func (c *rxFailoverConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(true, true, t)
}

func (c *rxFailoverConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(true, false, t)
}

func (c *rxFailoverConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setDeadlineLocked(false, true, t)
}

func (c *rxFailoverConn) LocalAddr() net.Addr  { return c.current().LocalAddr() }
func (c *rxFailoverConn) RemoteAddr() net.Addr { return c.current().RemoteAddr() }

// Chains implements C.Connection.
func (c *rxFailoverConn) Chains() C.Chain { return c.current().Chains() }

// ProviderChains implements C.Connection.
func (c *rxFailoverConn) ProviderChains() C.Chain { return c.current().ProviderChains() }

// RemoteDestination implements C.Connection.
func (c *rxFailoverConn) RemoteDestination() string { return c.current().RemoteDestination() }

// AppendToChains implements C.Connection; a retry's connection gets the same entries.
func (c *rxFailoverConn) AppendToChains(a C.ProxyAdapter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.chains = append(c.chains, a)
	c.conn.AppendToChains(a)
}

// NeedHandshake forwards the current connection's EarlyConn state, so tunnel still
// writes the client's first bytes inside its dial retry loop.
func (c *rxFailoverConn) NeedHandshake() bool { return N.NeedHandshake(c.current()) }

// Upstream, ReaderReplaceable and WriterReplaceable let sing's copy unwrap the wrapper,
// but only once it passes data through; until then the *PossiblyReplaceable methods
// make the copy look again after every chunk.
func (c *rxFailoverConn) Upstream() any                   { return c.current() }
func (c *rxFailoverConn) ReaderReplaceable() bool         { return c.passConn() != nil }
func (c *rxFailoverConn) WriterReplaceable() bool         { return c.passConn() != nil }
func (c *rxFailoverConn) ReaderPossiblyReplaceable() bool { return c.passConn() == nil }
func (c *rxFailoverConn) WriterPossiblyReplaceable() bool { return c.passConn() == nil }
