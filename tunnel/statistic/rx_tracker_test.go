package statistic

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"

	"github.com/gofrs/uuid/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxRoutedConn is a connection whose route is fixed later (as the fallback relay's).
type rxRoutedConn struct {
	C.Conn // nil: only the methods below are used
	mu     sync.Mutex
	chain  C.Chain
	dst    string
	fns    []func(C.Connection)
}

func (c *rxRoutedConn) Chains() C.Chain {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append(C.Chain(nil), c.chain...)
}
func (c *rxRoutedConn) ProviderChains() C.Chain { return C.Chain{""} }
func (c *rxRoutedConn) RemoteDestination() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dst
}
func (c *rxRoutedConn) RXOnRoute(fn func(C.Connection)) {
	c.mu.Lock()
	c.fns = append(c.fns, fn)
	c.mu.Unlock()
}
func (c *rxRoutedConn) fix(chain C.Chain, dst string) {
	c.mu.Lock()
	c.chain, c.dst = chain, dst
	fns := c.fns
	c.mu.Unlock()
	for _, fn := range fns {
		fn(c)
	}
}

// upstreamTrackerInfo is TrackerInfo as upstream declares it.
type upstreamTrackerInfo struct {
	UUID          uuid.UUID    `json:"id"`
	Metadata      *C.Metadata  `json:"metadata"`
	UploadTotal   atomic.Int64 `json:"upload"`
	DownloadTotal atomic.Int64 `json:"download"`
	Start         time.Time    `json:"start"`
	Chain         C.Chain      `json:"chains"`
	ProviderChain C.Chain      `json:"providerChains"`
	Rule          string       `json:"rule"`
	RulePayload   string       `json:"rulePayload"`
}

func rxUpstreamJSON(t *testing.T, i *TrackerInfo) string {
	i.rxMu.RLock()
	u := upstreamTrackerInfo{UUID: i.UUID, Metadata: i.Metadata, Start: i.Start, Chain: i.Chain,
		ProviderChain: i.ProviderChain, Rule: i.Rule, RulePayload: i.RulePayload}
	u.UploadTotal.Store(i.UploadTotal.Load())
	u.DownloadTotal.Store(i.DownloadTotal.Load())
	raw, err := json.Marshal(&u)
	i.rxMu.RUnlock()
	require.NoError(t, err)
	return string(raw)
}

func TestRXTrackerRefreshAndJSON(t *testing.T) {
	conn := &rxRoutedConn{chain: C.Chain{"a", "fb"}, dst: "1.1.1.1"}
	meta := &C.Metadata{NetWork: C.TCP, Host: "example.com", DstPort: 443}
	tr := NewTCPTracker(conn, DefaultManager, meta, nil, 3, 4, false)
	defer DefaultManager.Leave(tr)

	raw, err := json.Marshal(tr.Info())
	require.NoError(t, err)
	assert.JSONEq(t, rxUpstreamJSON(t, tr.Info()), string(raw), "the upstream encoding")
	assert.Equal(t, C.Chain{"a", "fb"}, tr.Info().Chain)

	// a concurrent snapshot while the route is fixed (run with -race)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_, _ = json.Marshal(DefaultManager.Snapshot())
		}
	}()
	conn.fix(C.Chain{"b", "fb"}, "2.2.2.2")
	wg.Wait()

	raw, err = json.Marshal(tr.Info())
	require.NoError(t, err)
	assert.JSONEq(t, rxUpstreamJSON(t, tr.Info()), string(raw))
	var v struct {
		Chains   []string `json:"chains"`
		Metadata struct {
			RemoteDst string `json:"remoteDestination"`
		} `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(raw, &v))
	assert.Equal(t, []string{"b", "fb"}, v.Chains)
	assert.Equal(t, "2.2.2.2", v.Metadata.RemoteDst)
}

// A connection without a later route is untouched.
func TestRXTrackerPlainConn(t *testing.T) {
	type plain struct{ C.Conn }
	_, ok := any(&plain{}).(rxRouted)
	assert.False(t, ok)
}
