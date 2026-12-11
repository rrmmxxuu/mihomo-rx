package rxstall

// rx8k (layer 2 acting): tunnel/statistic runs the live detector and adapter/outboundgroup
// acts on its aggregates; statistic cannot import outboundgroup (a cycle), so they meet
// here. The sampler delivers aggregates to the sink and publishes the connections
// unanswered at its last sweep; the sink and Pending are read from other goroutines.

import (
	"sync"
)

var hub struct {
	mu      sync.RWMutex
	sink    func(Event)
	pending map[Pair][]string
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

// Publish replaces the readable snapshot (Detector.Pending, nil: none). The map is kept,
// not copied: the caller hands it over.
func Publish(w map[Pair][]string) {
	hub.mu.Lock()
	hub.pending = w
	hub.mu.Unlock()
}

// Pending returns the published targets of pair p unanswered at the last sweep (a copy).
func Pending(p Pair) []string {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return append([]string(nil), hub.pending[p]...)
}
