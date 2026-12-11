package outboundgroup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// rxPattern builds a node from "SFS..." (oldest first): S = 100 ms, F = failed.
func rxPattern(name, pattern string, delay uint16) *rxFakeProxy {
	ds := make([]uint16, len(pattern))
	for i, c := range pattern {
		if c == 'S' {
			ds[i] = delay
		}
	}
	return rxNode(name, ds...)
}

func TestRXForgiveCounting(t *testing.T) {
	r := newRXURLTest(URLTestOption{ScoreWindow: 10, FailPenalty: 1000}, 0)
	for _, c := range []struct {
		pattern string
		fails   int64
	}{
		{"FFFFSSSS", 0},
		{"SFSSFSFS", 3},
		{"SSSFSSSF", 1},
		{"FFSS", 2},
		{"FFFFFSS", 5},
		{"FFFFFSSS", 0},
		{"SSSS", 0},
		{"SSSFFSSS", 0},
		{"SSFSSFSSS", 0}, // newest run of 3 completes before any failure
		{"SSSSFSSF", 2},
		{"FFFFFFFFFS", 9}, // one success is no run
	} {
		got := r.baseScore(rxPattern("p", c.pattern, 100), rxTestURL)
		assert.Equal(t, 100+c.fails*1000, got, c.pattern)
	}
	// the window still applies: the run must lie inside it
	r3 := newRXURLTest(URLTestOption{ScoreWindow: 3, FailPenalty: 1000}, 0)
	assert.Equal(t, int64(100+1000), r3.baseScore(rxPattern("p", "SSSFSFS", 100), rxTestURL)) // window: S F S
}

func TestRXForgiveRouterBurst(t *testing.T) {
	flaky := func(name string) *rxFakeProxy {
		return rxNode(name, 250, 0, 250, 0, 250, 0, 250, 250, 0, 250)
	}
	c1, c2 := flaky("c1"), flaky("c2")
	tn := rxPattern("T", "FFFFFS", 90)
	g := rxGroup(t, URLTestOption{Tolerance: 50, ScoreWindow: 10, FailPenalty: 1000}, c1, c2, tn)
	// T has one success, then two: not yet a run
	assert.NotEqual(t, "T", g.fast(false).Name())
	tn.add(90)
	g.fastSingle.Reset()
	assert.NotEqual(t, "T", g.fast(false).Name())
	tn.add(90) // third in a row: the burst is forgiven
	g.fastSingle.Reset()
	assert.Equal(t, "T", g.fast(false).Name())
	assert.Equal(t, int64(90), g.rx.score(tn, rxTestURL))
	// the flaky nodes still pay for every failure
	assert.Equal(t, int64(250+4000), g.rx.score(c1, rxTestURL))
}

func TestRXForgiveFlakyNodeKeepsItsPenalty(t *testing.T) {
	r := newRXURLTest(URLTestOption{ScoreWindow: 10, FailPenalty: 1000}, 0)
	p := rxPattern("p", "SFSSFSFS", 100)
	assert.Equal(t, int64(3100), r.score(p, rxTestURL))
	// failing every other test never completes a run
	q := rxPattern("q", "SFSFSFSFSF", 100)
	assert.Equal(t, int64(5100), r.score(q, rxTestURL))
}

func TestRXForgiveRealFailures(t *testing.T) {
	r := newRXURLTest(URLTestOption{ScoreWindow: 10, FailPenalty: 1000}, 0)
	now := time.Now()
	// 8 samples, one a minute, the last at now-1m; the run S S S starts at now-3m
	p := rxPattern("p", "FFFFFSSS", 100)
	r.realFails[p] = []time.Time{now.Add(-6 * time.Minute), now.Add(-4 * time.Minute)}
	assert.Equal(t, int64(100), r.score(p, rxTestURL), "charges before the run are forgiven")
	r.realFails[p] = []time.Time{now.Add(-4 * time.Minute), now.Add(-2 * time.Minute), now.Add(-30 * time.Second)}
	assert.Equal(t, int64(100+2000), r.score(p, rxTestURL), "charges after the run's start count")
	// no forgiving run: nothing is forgiven
	q := rxPattern("q", "SFSFSS", 100)
	r.realFails[q] = []time.Time{now.Add(-9 * time.Minute)}
	assert.Equal(t, int64(100+3000), r.score(q, rxTestURL), "2 failed samples + 1 charge")
}

func TestRXForgiveNoScoreWindow(t *testing.T) {
	r := newRXURLTest(URLTestOption{Failover: true}, 0)
	p := rxPattern("p", "FFFFSSSS", 100)
	assert.Equal(t, int64(100), r.score(p, rxTestURL)) // upstream: the last delay
	r.realFails[p] = []time.Time{time.Now().Add(-5 * time.Minute)}
	assert.Equal(t, int64(100+1000), r.score(p, rxTestURL), "real failures count as before")
	f := rxPattern("f", "SSSSF", 100)
	assert.Equal(t, int64(0xffff), r.score(f, rxTestURL))
}
