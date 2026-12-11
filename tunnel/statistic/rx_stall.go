package statistic

// mihomo-rx (rx8h): stall detector. Once a second it reads the byte counters the trackers
// already keep (no change to Read/Write) and feeds them to component/rxstall, the same code
// the offline replay runs on recorded traces. rx8k: in act mode (the default) it also
// delivers aggregates to rxstall's sink (adapter/outboundgroup), publishes the
// connections unanswered at each sweep, and is the hub's closer: a degrade closes its
// member's connections unanswered right now.

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// SMARTLITE_STALL, read once: act (default; any other value), shadow (log only), off.
const (
	rxStallAct    = "act"
	rxStallShadow = "shadow"
	rxStallOff    = "off"
)

var rxStallMode = rxStallEnvMode()

func rxStallEnvMode() string { return rxStallParseMode(os.Getenv("SMARTLITE_STALL")) }

func rxStallParseMode(v string) string {
	switch v = strings.ToLower(strings.TrimSpace(v)); v {
	case rxStallShadow, rxStallOff:
		return v
	}
	return rxStallAct
}

const (
	rxStallInterval = time.Second
	rxStallMaxLines = 30 // Info lines per minute; the rest are only counted
)

// rxStallStart runs the detector on m until stop is called. It returns a no-op when off.
// Only DefaultManager starts one (manager.go).
func rxStallStart(m *Manager, mode string, interval time.Duration, out rxStallLog) (stop func()) {
	out.Info("[SmartLite] stall detector: " + mode)
	if mode == rxStallOff {
		return func() {}
	}
	s := &rxStallSampler{m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: out, act: mode == rxStallAct}}
	if s.log.act {
		rxstall.SetCloser(m.rxStallClose)
	}
	done := make(chan struct{})
	var once sync.Once
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case now := <-t.C:
				s.sweep(now)
			case <-done:
				return
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(done)
			if s.log.act {
				rxstall.SetCloser(nil)
			}
		})
	}
}

// rxStallClose closes tracker id unless it has received data since the sweep that found
// it unanswered (down: its download count then); taken out of m first, so that of two
// callers only one closes it.
func (m *Manager) rxStallClose(id string, down int64) bool {
	c := m.Get(id)
	if c == nil {
		return false
	}
	if info := c.Info(); info == nil || info.DownloadTotal.Load() != down {
		return false
	}
	if _, ok := m.connections.LoadAndDelete(id); !ok {
		return false
	}
	_ = c.Close()
	return true
}

type rxStallLog struct {
	Info, Debug func(string)
}

var rxStallDefaultLog = rxStallLog{
	Info:  func(s string) { log.Infoln("%s", s) },
	Debug: func(s string) { log.Debugln("%s", s) },
}

type rxStallSampler struct {
	m       *Manager
	det     *rxstall.Detector
	log     rxStallLimiter
	samples []rxstall.Sample
	pub     bool // the last published snapshot was not empty
}

func (s *rxStallSampler) sweep(now time.Time) {
	// no closed connection's data stays reachable from the reused buffer, and a burst's
	// oversized buffer is let go once the sweeps are small again
	full := s.samples[:cap(s.samples)]
	for i := range full {
		full[i] = rxstall.Sample{}
	}
	if cap(s.samples) > 256 && cap(s.samples) > 4*len(s.samples) {
		s.samples = nil
	}
	s.samples = s.samples[:0]
	s.m.Range(func(c Tracker) bool {
		info := c.Info()
		if info == nil {
			return true
		}
		info.rxMu.RLock()
		md := info.Metadata
		if md == nil || md.NetWork != C.TCP {
			info.rxMu.RUnlock()
			return true
		}
		host, port := md.Host, strconv.FormatUint(uint64(md.DstPort), 10)
		if host == "" && md.DstIP.IsValid() {
			host = md.DstIP.String()
		}
		chains := append([]string(nil), info.Chain...)
		info.rxMu.RUnlock()
		if len(chains) > 0 && rxstall.Builtin(chains[0]) { // not proxied
			return true
		}
		s.samples = append(s.samples, rxstall.Sample{
			ID: c.ID(), Up: info.UploadTotal.Load(), Down: info.DownloadTotal.Load(),
			Start: info.Start, Chains: chains, Host: host, Port: port, Network: "tcp",
		})
		return true
	})
	evs := s.det.Step(now, s.samples)
	act := s.log.act
	if act { // the snapshot first: what the sink starts may read it (idle: no call)
		if w := s.det.Pending(now); w != nil || s.pub {
			rxstall.Publish(w)
			s.pub = w != nil
		}
	}
	for _, e := range evs {
		s.log.emit(now, e)
		if act && e.Kind == rxstall.Aggregate {
			rxstall.Deliver(e)
		}
	}
	s.log.tick(now)
}

// rxStallLimiter writes per-connection events at most rxStallMaxLines a minute at Info;
// known-slow ones and observations go to Debug unlimited.
type rxStallLimiter struct {
	out        rxStallLog
	act        bool // act mode: the sampler delivers aggregates and publishes what is unanswered
	winStart   time.Time
	n          int
	suppressed int
}

// An aggregate is Info in shadow mode; in act mode Debug, the receiver logs what it does.
func (l *rxStallLimiter) emit(now time.Time, e rxstall.Event) {
	if e.Kind == rxstall.Aggregate {
		msg := fmt.Sprintf("[SmartLite] stall: aggregate %s in %s: %d connections to %d targets unanswered",
			e.Agg.Member, e.Agg.Group, e.Agg.Conns, len(e.Agg.Targets))
		if l.act {
			l.out.Debug(msg + " (act)")
		} else {
			l.out.Info(msg + " (shadow)")
		}
		return
	}
	msg := fmt.Sprintf("[SmartLite] stall: %s %s:%s chain=%s wait=%s", e.Kind, e.Host, e.Port, strings.Join(e.Chains, "/"), e.Wait.Round(time.Second))
	if e.KnownSlow || e.Kind == rxstall.ClosedAfterShortReply {
		if e.KnownSlow {
			msg += " known-slow"
		}
		l.out.Debug(msg)
		return
	}
	l.tick(now)
	if l.winStart.IsZero() {
		l.winStart = now
	}
	if l.n >= rxStallMaxLines {
		l.suppressed++
		return
	}
	l.n++
	l.out.Info(msg)
}

// tick closes a minute's window: its suppressed count is reported once the minute is over,
// on the next sweep, whether or not another event comes.
func (l *rxStallLimiter) tick(now time.Time) {
	if l.winStart.IsZero() || now.Sub(l.winStart) < time.Minute {
		return
	}
	if l.suppressed > 0 {
		l.out.Info(fmt.Sprintf("[SmartLite] stall: suppressed %d events", l.suppressed))
	}
	l.winStart, l.n, l.suppressed = time.Time{}, 0, 0
}
