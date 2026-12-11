package rxstall

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k lab pmtu-vision r11: a member that keeps stalling aggregates again one window after
// it fired, not only once its window has emptied (which a continuous stall never does).
// Every 2 s a new request to one of two domains goes unanswered, for 70 s.
func TestRXStallContinuousStallRefires(t *testing.T) {
	d := New(DefaultParams())
	hosts := []string{"x.one.com", "y.two.org"}
	type c struct {
		id, host string
		start    int // second of its request
	}
	var cs []c
	var fires []int
	for sec := 0; sec <= 70; sec++ {
		if sec%2 == 0 {
			cs = append(cs, c{fmt.Sprintf("c%02d", sec), hosts[(sec/2)%2], sec})
		}
		var ss []Sample
		for _, x := range cs {
			up := int64(100)
			if sec > x.start { // the baseline first, then the request: no answer ever
				up = 300
			}
			ss = append(ss, conn(x.id, up, 5000, x.host))
		}
		for _, e := range d.Step(t0.Add(time.Duration(sec)*time.Second), ss) {
			if e.Kind == Aggregate {
				fires = append(fires, sec)
			}
		}
	}
	require.GreaterOrEqual(t, len(fires), 2, "fires at %v", fires)
	t.Logf("fires at %v", fires)
	for i := 1; i < len(fires); i++ {
		assert.Equal(t, 30, fires[i]-fires[i-1], "once a window, not more often: fires at %v", fires)
	}
}

// The re-fire counts only what came after the last fire: one more target within the
// window of a fire is not a new aggregate, nor is a single target after it.
func TestRXStallRefireNeedsNewEvidence(t *testing.T) {
	f := newFeed(t)
	n, _ := aggs(stall(f, map[string]string{"a": "x.one.com", "b": "y.two.org"}, nil))
	require.Equal(t, 1, n)
	// 25 s after the fire one new target, the old two still hanging (they do not report
	// again): three targets in the window, but the fire is less than a window old
	for i := 0; i < 18; i++ {
		n, _ = aggs(f.step(conn("a", 300, 5000, "x.one.com"), conn("b", 300, 5000, "y.two.org")))
		assert.Equal(t, 0, n, "nothing new since the fire")
	}
	n, _ = aggs(stall(f, map[string]string{"a": "x.one.com", "b": "y.two.org", "c": "z.three.net"}, nil))
	assert.Equal(t, 0, n, "within a window of the fire")
	// a window after the fire its events have left the window too: only c's is left
	for i := 0; i < 10; i++ {
		n, _ = aggs(f.step(conn("a", 300, 5000, "x.one.com"), conn("b", 300, 5000, "y.two.org"), conn("c", 300, 5000, "z.three.net")))
		assert.Equal(t, 0, n, "one target since the fire")
	}
}
