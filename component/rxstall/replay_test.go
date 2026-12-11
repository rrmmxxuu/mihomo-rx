package rxstall

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"testing"
	"time"
)

var (
	traceFlag  = flag.String("trace", "", "replay a recorded /connections trace (jsonl) through the detector")
	tuFlag     = flag.Duration("tu", 0, "override Params.TU")
	windowFlag = flag.Duration("window", 0, "override Params.Window")
)

type traceConn struct {
	ID     string   `json:"id"`
	Up     int64    `json:"up"`
	Down   int64    `json:"down"`
	Start  string   `json:"start"`
	Chains []string `json:"chains"`
	Host   string   `json:"host"`
	Port   string   `json:"port"`
	Net    string   `json:"net"`
}

type traceLine struct {
	T   float64     `json:"t"`
	C   []traceConn `json:"c"`
	Err string      `json:"err"`
}

func pct(s []time.Duration, p float64) time.Duration {
	if len(s) == 0 {
		return 0
	}
	return s[int(float64(len(s)-1)*p)]
}

func TestReplay(t *testing.T) {
	if *traceFlag == "" {
		t.Skip("no -trace given")
	}
	f, err := os.Open(*traceFlag)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p := DefaultParams()
	if *tuFlag > 0 {
		p.TU = *tuFlag
	}
	if *windowFlag > 0 {
		p.Window = *windowFlag
	}
	d := New(p)
	r := bufio.NewReaderSize(f, 1<<20)

	var first, last time.Time
	var sweeps, errLines, badLines int
	counts := map[EventKind]int{}
	slowCount := map[EventKind]int{}
	perHour := map[string]int{}
	hostUn := map[string]int{}
	var lates []time.Duration
	var aggLines []string
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 1 {
			var tl traceLine
			if jerr := json.Unmarshal(line, &tl); jerr != nil {
				badLines++ // a partial last line of a live file
			} else if tl.Err != "" || tl.C == nil {
				errLines++
			} else {
				now := time.Unix(0, int64(tl.T*1e9))
				if first.IsZero() {
					first = now
				}
				last = now
				sweeps++
				samples := make([]Sample, 0, len(tl.C))
				for _, c := range tl.C {
					if len(c.Chains) > 0 && Builtin(c.Chains[0]) { // as the live sampler
						continue
					}
					st, _ := time.Parse(time.RFC3339Nano, c.Start)
					samples = append(samples, Sample{ID: c.ID, Up: c.Up, Down: c.Down, Start: st, Chains: c.Chains, Host: c.Host, Port: c.Port, Network: c.Net})
				}
				for _, e := range d.Step(now, samples) {
					counts[e.Kind]++
					if e.KnownSlow {
						slowCount[e.Kind]++
					}
					switch e.Kind {
					case Unanswered:
						hostUn[e.Host+":"+e.Port]++
					case LateAnswer:
						lates = append(lates, e.Wait)
					case Aggregate:
						perHour[now.Format("2006-01-02 15h")]++
						aggLines = append(aggLines, fmt.Sprintf("  %s  %s in %s  conns=%d targets=%v", now.Format("01-02 15:04:05"), e.Agg.Member, e.Agg.Group, e.Agg.Conns, e.Agg.Targets))
					}
				}
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	fmt.Printf("trace %s\n", *traceFlag)
	fmt.Printf("params: TU=%v window=%v\n", p.TU, p.Window)
	fmt.Printf("covered: %s .. %s (%v), sweeps=%d, error lines=%d, unparsable=%d\n",
		first.Format("01-02 15:04:05"), last.Format("01-02 15:04:05"), last.Sub(first).Round(time.Second), sweeps, errLines, badLines)
	fmt.Printf("events:\n")
	for _, k := range Kinds() {
		fmt.Printf("  %-26s %6d  (known-slow %d)\n", k, counts[k], slowCount[k])
	}
	hours := make([]string, 0, len(perHour))
	for h := range perHour {
		hours = append(hours, h)
	}
	sort.Strings(hours)
	fmt.Printf("aggregates per hour:\n")
	for _, h := range hours {
		fmt.Printf("  %s  %d\n", h, perHour[h])
	}
	fmt.Printf("aggregate events (%d):\n", len(aggLines))
	for _, l := range aggLines {
		fmt.Println(l)
	}
	type kv struct {
		k string
		n int
	}
	var top []kv
	for k, n := range hostUn {
		top = append(top, kv{k, n})
	}
	sort.Slice(top, func(i, j int) bool {
		if top[i].n != top[j].n {
			return top[i].n > top[j].n
		}
		return top[i].k < top[j].k
	})
	if len(top) > 20 {
		top = top[:20]
	}
	fmt.Printf("top hosts by unanswered:\n")
	for _, e := range top {
		fmt.Printf("  %5d  %s\n", e.n, e.k)
	}
	sort.Slice(lates, func(i, j int) bool { return lates[i] < lates[j] })
	fmt.Printf("late-answer wait: n=%d p50=%v p90=%v max=%v\n", len(lates), pct(lates, .5), pct(lates, .9), pct(lates, 1))
}
