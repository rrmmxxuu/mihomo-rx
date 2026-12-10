package outboundgroup

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxGateProvider is a provider whose health check is observable: it counts how many
// run at once and can be held until released.
type rxGateProvider struct {
	*rxFakeProvider
	in, max atomic.Int32
	runs    atomic.Int32
	entered chan struct{}
	release chan struct{}
	hold    time.Duration
}

func (p *rxGateProvider) HealthCheck() {
	n := p.in.Add(1)
	p.runs.Add(1)
	for {
		m := p.max.Load()
		if n <= m || p.max.CompareAndSwap(m, n) {
			break
		}
	}
	if p.entered != nil {
		select {
		case p.entered <- struct{}{}:
		default:
		}
	}
	if p.release != nil {
		<-p.release
	}
	time.Sleep(p.hold)
	p.in.Add(-1)
}

func rxGroupBaseOf(p P.ProxyProvider, maxFailed int) *GroupBase {
	return NewGroupBase(GroupBaseOption{Name: "g", Type: C.Fallback, MaxFailedTimes: maxFailed,
		Providers: []P.ProxyProvider{p}})
}

// rxFailedTimesFree reads failedTimes without waiting for a lock held elsewhere: ok is
// false when the counter's lock stayed busy for the whole wait.
func rxFailedTimesFree(gb *GroupBase, want int, wait time.Duration) (n int, ok bool) {
	deadline := time.Now().Add(wait)
	for {
		if gb.failedTestMux.TryLock() {
			n = gb.failedTimes
			gb.failedTestMux.Unlock()
			if n == want || time.Now().After(deadline) {
				return n, true
			}
		} else if time.Now().After(deadline) {
			return -1, false
		}
		time.Sleep(time.Millisecond)
	}
}

// Review 2, item 12: the relay reports dial results of one group from many goroutines
// at once. The counters are only written under their lock (upstream's onDialSuccess
// and healthCheck wrote failedTimes without it).
func TestRXGroupBaseCountersRace(t *testing.T) {
	p := &rxGateProvider{rxFakeProvider: &rxFakeProvider{version: 1}, hold: time.Millisecond}
	gb := rxGroupBaseOf(p, 3)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				gb.onDialFailed(C.Vmess, errors.New("dial tcp: i/o timeout"), gb.healthCheck)
			}
		}()
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				gb.onDialSuccess()
			}
		}()
		go func() {
			defer wg.Done()
			for k := 0; k < 5; k++ {
				gb.healthCheck()
			}
		}()
	}
	wg.Wait()
	// onDialFailed counts on its own goroutines: let them finish under the detector
	time.Sleep(100 * time.Millisecond)
	_, ok := rxFailedTimesFree(gb, 0, time.Second)
	assert.True(t, ok)
}

// The health check a failure streak starts is a network round: it runs outside the
// counter's lock, so other dial results are counted (and the relay's commits are not
// held) meanwhile; a second trigger during the round does not start another one.
func TestRXGroupBaseHealthCheckOutsideLock(t *testing.T) {
	p := &rxGateProvider{rxFakeProvider: &rxFakeProvider{version: 1},
		entered: make(chan struct{}, 1), release: make(chan struct{})}
	gb := rxGroupBaseOf(p, 2)
	fail := func() { gb.onDialFailed(C.Vmess, errors.New("dial tcp: i/o timeout"), gb.healthCheck) }
	fail()
	n, ok := rxFailedTimesFree(gb, 1, time.Second)
	require.True(t, ok)
	require.Equal(t, 1, n)
	fail() // the second failure reaches maxFailedTimes: the health check starts
	select {
	case <-p.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the health check did not start")
	}
	fail() // counted while the round runs, and its trigger finds the round under way
	n, ok = rxFailedTimesFree(gb, 3, time.Second)
	assert.True(t, ok, "the counter's lock is held across the health check")
	assert.Equal(t, 3, n)

	done := make(chan struct{})
	go func() { gb.onDialSuccess(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("onDialSuccess waits for the health check")
	}

	close(p.release)
	n, ok = rxFailedTimesFree(gb, 0, 2*time.Second)
	assert.True(t, ok)
	assert.Equal(t, 0, n, "a completed round resets the count")
	assert.Equal(t, int32(1), p.runs.Load(), "one round for the streak")
	assert.False(t, gb.failedTesting.Load())
}

// Two health checks started at once claim the round once: the loser returns without
// testing the providers.
func TestRXGroupBaseHealthCheckClaimedOnce(t *testing.T) {
	p := &rxGateProvider{rxFakeProvider: &rxFakeProvider{version: 1}, hold: 2 * time.Millisecond}
	gb := rxGroupBaseOf(p, 3)
	for round := 0; round < 300 && p.max.Load() <= 1; round++ {
		// a spinning barrier: the callers start within nanoseconds of each other
		var start atomic.Bool
		var ready, wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			ready.Add(1)
			go func() {
				defer wg.Done()
				ready.Done()
				for !start.Load() {
				}
				gb.healthCheck()
			}()
		}
		ready.Wait()
		start.Store(true)
		wg.Wait()
	}
	assert.Equal(t, int32(1), p.max.Load(), "provider health checks ran at once")
}
