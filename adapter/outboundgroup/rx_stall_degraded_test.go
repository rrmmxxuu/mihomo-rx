package outboundgroup

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	"github.com/metacubex/mihomo/log"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k lab pmtu-vision r3: degraded early, the degrade closed the 6 connections
// unanswered then, yet failures went on until the fault ended - connections idle or
// answered at the degrade (HTTP/2, keep-alive, opened before it) hung on their next
// request, through the degraded member. While M is degraded in F, every sweep closes the
// connections through (M, F) unanswered since; not after M is back, not in shadow.

// rxMoreLines collects the level and text of the "closed N more" lines.
func rxMoreLines(t *testing.T) func() []string {
	var mu sync.Mutex
	var lines []string
	sub := log.Subscribe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range sub {
			if strings.Contains(ev.Payload, " fb: closed ") && strings.Contains(ev.Payload, " more ") {
				mu.Lock()
				lines = append(lines, ev.Type()+" "+ev.Payload)
				mu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		log.UnSubscribe(sub)
		<-done
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), lines...)
	}
}

// m1 degraded at the verification (its t011.lab and t012.lab closed then): later, its
// idle t023.lab gets a request that goes unanswered - closed at the sweep that finds it
// (TU after the request), one Info line; t021.lab, receiving, and m2's unanswered
// t031.lab are not. Within the minute, the next one is closed with a Debug line; a minute
// on, Info again.
func TestRXStallKeepsClosingWhileDegraded(t *testing.T) {
	e, l, m1, closed := rxStallLabClose(t, false)
	rxStallInstall(t, e)
	require.Equal(t, rxDegraded, e.member(m1).state)
	require.ElementsMatch(t, []string{"t011.lab", "t012.lab"}, closed())
	more := rxMoreLines(t)
	l.open("m1", "t024.lab", "t025.lab")
	l.request("t023.lab", "t021.lab")
	l.steps(4)
	assert.Len(t, closed(), 2, "not unanswered for TU yet")
	l.step()
	assert.ElementsMatch(t, []string{"t011.lab", "t012.lab", "t023.lab"}, closed(),
		"not t021.lab receiving data, not m2's t031.lab")
	require.Eventually(t, func() bool { return len(more()) == 1 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, "info [SmartLite] fb: closed 1 more unanswered connection(s) through m1 while degraded (t023.lab)", more()[0])

	l.request("t024.lab")
	l.steps(5)
	assert.Contains(t, closed(), "t024.lab")
	require.Eventually(t, func() bool { return len(more()) == 2 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, "debug [SmartLite] fb: closed 1 more unanswered connection(s) through m1 while degraded (t024.lab)", more()[1])

	l.steps(60)
	l.request("t025.lab")
	l.steps(5)
	assert.Contains(t, closed(), "t025.lab")
	require.Eventually(t, func() bool { return len(more()) == 3 }, 2*time.Second, 5*time.Millisecond)
	assert.True(t, strings.HasPrefix(more()[2], "info "), more()[2])
	require.Equal(t, rxDegraded, e.member(m1).state, "still degraded throughout")
}

// Negative: back from the degrade, m1's connections unanswered are left alone (they go
// through the aggregate path again, which closes nothing).
func TestRXStallNoCloseAfterReturn(t *testing.T) {
	e, l, m1, closed := rxStallLabClose(t, false)
	rxStallInstall(t, e)
	require.Equal(t, rxDegraded, e.member(m1).state)
	e.recoverNow(m1, 30*time.Second, "m1")
	require.Equal(t, rxGood, e.member(m1).state)
	l.request("t023.lab")
	l.steps(6)
	require.Equal(t, []string{"t023.lab"}, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}))
	assert.ElementsMatch(t, []string{"t011.lab", "t012.lab"}, closed(), "t023.lab left alone")
}

// Negative: not degraded (avoided, a verification pending its confirm), the sweeps close
// nothing. (Shadow: the sampler publishes nothing, so no sweep is handed over -
// tunnel/statistic TestStallSweptActOnly.)
func TestRXStallNoCloseUnlessDegraded(t *testing.T) {
	e, l, m1, closed := rxStallLabClose(t, true)
	rxStallInstall(t, e)
	require.NotNil(t, e.member(m1).confirm)
	l.steps(5)
	require.Len(t, rxstall.Pending(rxstall.Pair{Member: "m1", Group: "fb"}), 2)
	assert.Empty(t, closed(), "suspect, not degraded")
}
