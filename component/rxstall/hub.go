package rxstall

// rx8k (layer 2 acting): tunnel/statistic runs the live detector and adapter/outboundgroup
// acts on its aggregates; statistic cannot import outboundgroup (a cycle), so they meet
// here. The sampler delivers aggregates to the sink and publishes the connections
// unanswered at its last sweep; the sink and Pending are read from other goroutines. In
// act mode the sampler also sets the closer: a degrade closes its member's connections
// unanswered right now (CloseUnanswered), and so does every sweep after it while the
// member is degraded (SetSwept); a relay's proof against a member for one target closes
// its connections to that target unanswered right now (CloseUnansweredTo, rx8l).

import (
	"sort"
	"sync"
)

var hub struct {
	mu      sync.RWMutex
	sink    func(Event)
	pending map[Pair]*Waiting
	closer  func(id string, down int64) bool
	swept   func(map[Pair]*Waiting)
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
// not copied: the caller hands it over, nobody changes it after. A snapshot that is not
// empty is then handed to the swept function, without the hub's lock.
func Publish(w map[Pair]*Waiting) {
	hub.mu.Lock()
	hub.pending = w
	f := hub.swept
	hub.mu.Unlock()
	if f != nil && w != nil {
		f(w)
	}
}

// SetSwept sets what is told of each published snapshot that is not empty, once it is
// readable (nil: none); it must not change the map.
func SetSwept(f func(map[Pair]*Waiting)) {
	hub.mu.Lock()
	hub.swept = f
	hub.mu.Unlock()
}

// Pending returns the published targets of pair p unanswered at the last sweep (a copy).
func Pending(p Pair) []string { return PendingVia(p, "") }

// PendingVia is Pending of the connections through node leaf alone (their chain's first
// element); "": through any.
func PendingVia(p Pair, leaf string) []string {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	w := hub.pending[p]
	if w == nil {
		return nil
	}
	if leaf == "" {
		return append([]string(nil), w.Targets...)
	}
	var ts []string
	for _, c := range w.Conns {
		if i := sort.SearchStrings(ts, c.Target); c.Leaf == leaf && (i == len(ts) || ts[i] != c.Target) {
			ts = append(ts[:i], append([]string{c.Target}, ts[i:]...)...)
		}
	}
	return ts
}

// SetCloser sets what closes a connection by ID, if its download count is still down; it
// reports whether it closed it (nil: nothing is closed).
func SetCloser(f func(id string, down int64) bool) {
	hub.mu.Lock()
	hub.closer = f
	hub.mu.Unlock()
}

// CloseUnanswered closes the connections of pair p unanswered at the last sweep and still
// without an answer; it returns how many it closed and their distinct targets, sorted.
// The closer is called without the hub's lock. A connection closed already is not
// closed, nor counted, again.
func CloseUnanswered(p Pair) (n int, targets []string) { return closeWhere(p, "") }

// CloseUnansweredTo is CloseUnanswered of the connections to target alone (a target key)
// - rx8l: a relay proved the member bad for that target.
func CloseUnansweredTo(p Pair, target string) int {
	if target == "" {
		return 0
	}
	n, _ := closeWhere(p, target)
	return n
}

// closeWhere closes p's connections unanswered to target ("": any).
func closeWhere(p Pair, target string) (n int, targets []string) {
	hub.mu.RLock()
	f, w := hub.closer, hub.pending[p]
	hub.mu.RUnlock()
	if f == nil || w == nil {
		return 0, nil
	}
	for _, c := range w.Conns {
		if (target != "" && c.Target != target) || !f(c.ID, c.Down) {
			continue
		}
		n++
		if i := sort.SearchStrings(targets, c.Target); i == len(targets) || targets[i] != c.Target {
			targets = append(targets[:i], append([]string{c.Target}, targets[i:]...)...)
		}
	}
	return n, targets
}
