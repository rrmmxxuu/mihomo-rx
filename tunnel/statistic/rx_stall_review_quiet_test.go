package statistic

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/rxstall"
)

func TestRXStallSuppressionSummaryAfterQuietMinute(t *testing.T) {
	var lines stallLines
	sampler := &rxStallSampler{
		m:   stallManager(),
		det: rxstall.New(rxstall.DefaultParams()),
		log: rxStallLimiter{out: lines.log()},
	}
	now := time.Now()
	for i := 0; i < rxStallMaxLines+1; i++ {
		sampler.log.emit(now, rxstall.Event{Kind: rxstall.Unanswered})
	}
	sampler.sweep(now.Add(time.Minute))
	info := lines.infos()
	if len(info) != rxStallMaxLines+1 {
		t.Fatalf("quiet sweep left %d info lines, want %d after the suppression summary", len(info), rxStallMaxLines+1)
	}
	if got := info[len(info)-1]; got != "[SmartLite] stall: suppressed 1 events" {
		t.Fatalf("last info line = %q, want suppression summary", got)
	}
}
