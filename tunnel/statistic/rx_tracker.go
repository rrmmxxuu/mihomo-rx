package statistic

// mihomo-rx (rx8): a fallback relay fixes its route after the tracker exists (the race
// for the first TLS reply runs in the relay). The tracker then refreshes the chains and
// the remote destination it copied at creation, under a lock its JSON encoding takes.

import (
	"encoding/json"

	C "github.com/metacubex/mihomo/constant"
)

// rxRouted is a connection whose route may be fixed after the dial.
type rxRouted interface {
	RXOnRoute(fn func(C.Connection))
}

func (t *TrackerInfo) rxWatchRoute(conn C.Conn) {
	if r, ok := conn.(rxRouted); ok {
		r.RXOnRoute(t.rxRefresh)
	}
}

func (t *TrackerInfo) rxRefresh(c C.Connection) {
	chain, pd, dst := c.Chains(), c.ProviderChains(), c.RemoteDestination()
	t.rxMu.Lock()
	t.Chain, t.ProviderChain = chain, pd
	if t.Metadata != nil {
		t.Metadata.RemoteDst = dst
	}
	t.rxMu.Unlock()
}

// trackerInfoJSON has TrackerInfo's fields without its methods, so the encoding is the
// upstream one.
type trackerInfoJSON TrackerInfo

// MarshalJSON encodes the tracker as upstream does, consistent with a route refresh.
func (t *TrackerInfo) MarshalJSON() ([]byte, error) {
	t.rxMu.RLock()
	defer t.rxMu.RUnlock()
	return json.Marshal((*trackerInfoJSON)(t))
}
