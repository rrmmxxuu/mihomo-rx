package statistic

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
	C "github.com/metacubex/mihomo/constant"
)

func TestRXStallSamplerReleasesClosedSampleData(t *testing.T) {
	m := stallManager()
	tracker := newStallTracker("old.example.com", C.TCP)
	m.Join(tracker)
	var lines stallLines
	sampler := &rxStallSampler{
		m: m, det: rxstall.New(rxstall.DefaultParams()), log: rxStallLimiter{out: lines.log()},
	}
	now := time.Now()
	sampler.sweep(now)
	m.Leave(tracker)
	sampler.sweep(now.Add(time.Second))

	if len(sampler.samples) != 0 || sampler.det.Live() != 0 {
		t.Fatal("closed tracker is still live")
	}
	for _, sample := range sampler.samples[:cap(sampler.samples)] {
		if sample.ID != "" || sample.Host != "" || sample.Chains != nil {
			t.Fatalf("unused sample entry retains closed tracker data: host=%q chains=%v", sample.Host, sample.Chains)
		}
	}
}
