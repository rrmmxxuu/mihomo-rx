package outboundgroup

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxOutage is the 2026-12-10 evening as the router logs show it: 甲骨文 dead 20:48-20:59
// with single passing tests at 20:51:30, 20:53:31 and 20:56:28; 低倍率 dead 20:51-20:56;
// 优化线路 fine throughout.
type rxOutage struct {
	day time.Time
}

func (o rxOutage) at(hms string) time.Time {
	t, err := time.ParseInLocation("15:04:05", hms, time.Local)
	if err != nil {
		panic(err)
	}
	return time.Date(o.day.Year(), o.day.Month(), o.day.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.Local)
}

func (o rxOutage) between(t time.Time, from, to string) bool {
	return !t.Before(o.at(from)) && t.Before(o.at(to))
}

// alive reports whether a member answers at virtual time t. A single pass lasts one
// regression interval, so exactly one round sees it.
func (o rxOutage) alive(member string, t time.Time) bool {
	switch member {
	case "甲骨文":
		for _, pass := range []string{"20:51:30", "20:53:31", "20:56:28"} {
			if !t.Before(o.at(pass)) && t.Before(o.at(pass).Add(15*time.Second)) {
				return true
			}
		}
		return !o.between(t, "20:48:00", "20:59:00")
	case "低倍率":
		return !o.between(t, "20:51:00", "20:56:00")
	default:
		return true
	}
}

// §9.10: the scripted replay of the outage on a compressed virtual clock (5 s of virtual
// time per step, a client connection per step to a rotating site, a regression round
// every 15 s). The relay itself runs on real time with the test schedule.
func TestRXOutageReplay20261210(t *testing.T) {
	ok, hole := rxServe(t, rxTLSServer(0)), rxServe(t, rxBlackhole)
	clk := newRXClock()
	o := rxOutage{day: clk.Now()}
	memberOf := map[string]string{"甲骨文-1": "甲骨文", "甲骨文-2": "甲骨文", "低倍率": "低倍率", "优化线路": "优化线路"}
	node := func(name string, delay uint16) *rxNode2 {
		return rxLeaf(name, func(ctx context.Context, m *C.Metadata) (net.Conn, error) {
			if o.alive(memberOf[name], clk.Now()) {
				return rxTo(ok)(ctx, m)
			}
			return rxTo(hole)(ctx, m)
		}, delay)
	}
	l1, l2 := node("甲骨文-1", 90), node("甲骨文-2", 110)
	_, oracle := rxInner(t, "甲骨文", l1, l2)
	cheap, opt := node("低倍率", 100), node("优化线路", 100)

	e := newRXDeg(t, rxDegOpt, oracle, cheap, opt).gate() // the production degrade (§13)
	e.s.now = clk.Now
	e.s.probe = func(ctx context.Context, p C.Proxy, _ time.Duration) (uint16, error) {
		if o.alive(memberOf[p.Name()], clk.Now()) {
			return 150, nil
		}
		return 0, fmt.Errorf("%s: timeout", p.Name())
	}
	// the target handshake (§17) as the probe: a member is up or blackholed, wholly (the
	// harness's TLS server answers a canned ServerHello no crypto/tls client accepts)
	var shakes atomic.Int32
	e.s.handshake = func(_ context.Context, p C.Proxy, _ string, _ time.Duration) error {
		shakes.Add(1)
		if o.alive(memberOf[p.Name()], clk.Now()) {
			return nil
		}
		return fmt.Errorf("%s: timeout", p.Name())
	}
	e.s.verifyDone = nil
	logs := rxCaptureLogs(t)

	sites := []string{"www.youtube.com", "github.com", "www.google.com", "x.com", "api.openai.com", "www.reddit.com", "claude.ai"}
	type sample struct {
		at      time.Time
		using   string
		carrier string
		failed  bool
	}
	var samples []sample
	var switches []string
	using := e.f.Now()
	start, end := o.at("20:40:00"), o.at("21:05:00")
	clk.Set(start)
	step := 5 * time.Second
	for i := 0; !clk.Now().After(end); i++ {
		now := clk.Now()
		if i%3 == 0 && i > 0 {
			e.s.regressRound()
		}
		host := sites[i%len(sites)]
		var carrier string
		failed := false
		c, err := e.f.DialContext(context.Background(), rxMetaHost(t, host))
		if err != nil {
			failed = true
		} else {
			if _, err := rxExchangeTLS(t, c, rxClientHello(false, 0), 0, 2*time.Second); err != nil {
				failed = true
			} else {
				carrier = memberOf[c.Chains()[0]]
			}
			_ = c.Close()
		}
		// verifications run in the background: let them settle before the next step
		require.Eventually(t, func() bool {
			e.s.mu.Lock()
			defer e.s.mu.Unlock()
			for _, m := range e.s.members {
				// a confirm waits for the clock (the next connection or round starts it)
				if m.verifying && (m.confirm == nil || m.confirm.running) {
					return false
				}
			}
			return true
		}, 3*time.Second, time.Millisecond)
		if u := e.f.Now(); u != using {
			switches = append(switches, fmt.Sprintf("%s %s -> %s", now.Format("15:04:05"), using, u))
			using = u
		}
		samples = append(samples, sample{at: now, using: using, carrier: carrier, failed: failed})
		clk.Add(step)
	}

	// --- the numbers of §9.10 ---
	failures, optUse := 0, 0
	var firstRescue, stopOracle time.Duration = -1, -1
	for _, s := range samples {
		if s.failed {
			failures++
		}
		if s.carrier == "优化线路" {
			optUse++
		}
		if firstRescue < 0 && !s.at.Before(o.at("20:48:00")) && s.carrier != "" && s.carrier != "甲骨文" {
			firstRescue = s.at.Sub(o.at("20:48:00"))
		}
		if stopOracle < 0 && !s.at.Before(o.at("20:48:00")) && s.using != "甲骨文" {
			stopOracle = s.at.Sub(o.at("20:48:00"))
		}
	}
	t.Logf("connections %d, failed %d, first rescued %v after the outage, group off 甲骨文 %v after it, 优化线路 carried %d",
		len(samples), failures, firstRescue, stopOracle, optUse)
	t.Logf("switches:\n  %s", strings.Join(switches, "\n  "))
	t.Logf("target handshakes %d", shakes.Load())

	assert.Equal(t, 0, failures, "no connection fails")
	assert.Equal(t, time.Duration(0), firstRescue, "the first connection after the outage is rescued")
	assert.LessOrEqual(t, stopOracle, 30*time.Second, "the group leaves 甲骨文 within a few connections")
	require.Len(t, switches, 4, "甲骨文 -> 低倍率 -> 优化线路 -> 低倍率 -> 甲骨文")
	want := []string{"甲骨文 -> 低倍率", "低倍率 -> 优化线路", "优化线路 -> 低倍率", "低倍率 -> 甲骨文"}
	for i, sw := range switches {
		assert.Contains(t, sw, want[i])
	}

	// no switch to a member that is down, and every return after sustained recovery
	for _, s := range samples {
		if s.using != "" && s.at.Sub(start) > 0 {
			if !o.alive(s.using, s.at) {
				// staying on a member only while its failure is being detected
				assert.Less(t, s.at.Sub(o.at(map[string]string{"甲骨文": "20:48:00", "低倍率": "20:51:00"}[s.using])), 30*time.Second,
					"%s still used at %s", s.using, s.at.Format("15:04:05"))
			}
		}
	}
	back := func(sw string) time.Time {
		ts, _ := time.ParseInLocation("15:04:05", strings.Fields(sw)[0], time.Local)
		return o.at(ts.Format("15:04:05"))
	}
	cheapBack, oracleBack := back(switches[2]), back(switches[3])
	assert.False(t, cheapBack.Before(o.at("20:57:00")), "低倍率 back only after 5 good rounds from 20:56")
	assert.True(t, cheapBack.Before(o.at("20:57:30")), "低倍率 back promptly: %s", cheapBack.Format("15:04:05"))
	assert.False(t, oracleBack.Before(o.at("21:00:00")), "甲骨文 back only after 5 good rounds from 20:59 (single passes do not count)")
	assert.True(t, oracleBack.Before(o.at("21:00:30")), "甲骨文 back promptly: %s", oracleBack.Format("15:04:05"))
	logs.wait(t, "fb: 甲骨文 degraded (")
	logs.wait(t, "fb: 低倍率 degraded (")
	logs.wait(t, "fb: 低倍率 recovered (")
	logs.wait(t, "fb: 甲骨文 recovered (")
}
