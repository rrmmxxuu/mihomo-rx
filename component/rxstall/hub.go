package rxstall

// rx8k (layer 2 acting): tunnel/statistic runs the live detector and adapter/outboundgroup
// acts on its aggregates; statistic cannot import outboundgroup (a cycle), so they meet
// here. The sampler delivers aggregates to the sink and publishes its windows; the sink
// and Stalls are read from other goroutines.

import (
	"sync"
	"time"
)

var hub struct {
	mu     sync.RWMutex
	sink   func(Event)
	window map[Pair][]Stall
}

// SetSink sets the receiver of delivered events (nil: none).
func SetSink(f func(Event)) {
	hub.mu.Lock()
	hub.sink = f
	hub.mu.Unlock()
}

// Deliver hands e to the sink, if one is set.
func Deliver(e Event) {
	hub.mu.RLock()
	f := hub.sink
	hub.mu.RUnlock()
	if f != nil {
		f(e)
	}
}

// Publish replaces the readable windows (Detector.Window, nil: none). The map is kept,
// not copied: the caller hands it over.
func Publish(w map[Pair][]Stall) {
	hub.mu.Lock()
	hub.window = w
	hub.mu.Unlock()
}

// Stalls returns the published unanswered requests of pair p at or after since.
func Stalls(p Pair, since time.Time) []Stall {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	var out []Stall
	for _, s := range hub.window[p] {
		if !s.At.Before(since) {
			out = append(out, s)
		}
	}
	return out
}
