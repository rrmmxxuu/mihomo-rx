//go:build go1.24

package outboundgroup

import (
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/metacubex/mihomo/adapter"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel"

	"github.com/stretchr/testify/require"
)

// The hand-over copies values: the replaced group and its rx state are released (a
// weak pointer, since group and state point at each other: no finalizer would run).
func TestRXCarryReleasesOldGroup(t *testing.T) {
	r := newRXReload(t)
	var wf weak.Pointer[Fallback]
	var ws weak.Pointer[rxFb]
	func() { // a group without the test env's cleanup, which would hold it to the end
		f, err := NewFallback(GroupCommonOption{Name: "fb", URL: rxTestURL, TestTimeout: 2000},
			rxDegOpt, rxNode("COMPATIBLE"), []P.ProxyProvider{&rxFakeProvider{proxies: rxLabMembers3(), version: 1}})
		require.NoError(t, err)
		s := f.rx.st
		done := make(chan struct{}, 4)
		s.timing, s.noScheduler, s.now, s.probe = rxFast, true, r.clk.Now, r.pr.probe
		s.verifyDone = func() { done <- struct{}{} }
		// the production confirm gate, its real timer: 甲骨文 degraded at its confirm
		r.pr.set("甲骨文", 0, "低倍率", 300, "优化", 300)
		s.cue(f.GetProxies(false)[0], "test cue", nil)
		<-done
		r.clk.Add(rxDegradeConfirm)
		s.confirmDue()
		<-done
		s.mu.Lock()
		require.Equal(t, rxDegraded, s.members["甲骨文"].state)
		s.mu.Unlock()
		// 低倍率 waits for its confirm at the retire: the group's timer is pending
		r.pr.set("低倍率", 0)
		s.cue(f.GetProxies(false)[1], "test cue", nil)
		<-done
		s.mu.Lock()
		require.NotNil(t, s.members["低倍率"].confirm)
		require.NotNil(t, s.confirmStop, "a confirm timer is armed")
		s.mu.Unlock()
		tunnel.UpdateProxies(map[string]C.Proxy{"fb": adapter.NewProxy(f)}, map[string]P.ProxyProvider{})
		wf, ws = weak.Make(f), weak.Make(s)
	}()
	e2 := r.install(r.gen(rxDegOpt, rxLabMembers3()...))
	require.Equal(t, "低倍率", e2.firstMember(), "the state came over")
	for i := 0; i < 50 && (wf.Value() != nil || ws.Value() != nil); i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	require.Nil(t, wf.Value(), "the replaced group is released")
	require.Nil(t, ws.Value(), "its rx state is released")
}
