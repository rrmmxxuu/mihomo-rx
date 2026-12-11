package rxstall

import (
	"testing"
	"time"
)

func TestRXStallSimultaneousLateAnswerSweepOrder(t *testing.T) {
	const slowHost = "a.example.com"
	const otherHost = "b.example.net"
	run := func(lateFirst bool) int {
		d := New(DefaultParams())
		at := func(seconds int, samples ...Sample) []Event {
			return d.Step(t0.Add(time.Duration(seconds)*time.Second), samples)
		}
		at(0, conn("late", 100, 100, slowHost))
		at(1, conn("late", 200, 100, slowHost))
		at(5, conn("late", 200, 100, slowHost))
		at(35, conn("late", 200, 100, slowHost), conn("new", 100, 100, slowHost), conn("other", 100, 100, otherHost))
		at(36, conn("late", 200, 100, slowHost), conn("new", 200, 100, slowHost), conn("other", 200, 100, otherHost))
		late := conn("late", 200, 200, slowHost)
		pending := conn("new", 200, 100, slowHost)
		if !lateFirst {
			late, pending = pending, late
		}
		n, _ := aggs(at(40, late, pending, conn("other", 200, 100, otherHost)))
		return n
	}
	lateFirst, lateSecond := run(true), run(false)
	if lateFirst != lateSecond {
		t.Fatalf("aggregate changed with sample order: late first = %d, late second = %d", lateFirst, lateSecond)
	}
}

func TestRXStallAggregateRearmsAfterWindowExpiresBetweenSweeps(t *testing.T) {
	d := New(DefaultParams())
	step := func(seconds int, label string, up int64) []Event {
		return d.Step(t0.Add(time.Duration(seconds)*time.Second), []Sample{
			conn(label+"-a", up, 100, "a.example.com"),
			conn(label+"-b", up, 100, "b.example.net"),
		})
	}
	step(0, "old", 100)
	step(1, "old", 200)
	if n, _ := aggs(step(5, "old", 200)); n != 1 {
		t.Fatalf("first burst produced %d aggregates, want 1", n)
	}

	step(29, "new", 100)
	step(30, "new", 200)
	events := step(36, "new", 200)
	if n, _ := aggs(events); n != 1 {
		t.Fatalf("new burst after complete window expiry produced %d aggregates, want 1", n)
	}
}
