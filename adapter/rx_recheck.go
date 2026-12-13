package adapter

// mihomo-rx: recheck hook for Proxy.URLTest. See constant/rx_recheck.go.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/http"
)

// rxTrace marks the test context as a probe (rx8: never relayed, avoided or blamed) and
// adds a trace when the adapter supports recheck, so the group can record which member
// the test went through.
func (p *Proxy) rxTrace(ctx context.Context) context.Context {
	ctx = C.WithRXProbe(ctx)
	if _, ok := p.ProxyAdapter.(C.URLTestRechecker); !ok {
		return ctx
	}
	ctx, _ = C.WithURLTestTrace(ctx)
	return ctx
}

// rxRecheck gives the adapter one chance to confirm a failed URL test before
// Proxy.URLTest records it.
func (p *Proxy) rxRecheck(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16], t uint16, satisfied bool, err error) (uint16, bool, error) {
	if err == nil && satisfied {
		return t, satisfied, err
	}
	r, ok := p.ProxyAdapter.(C.URLTestRechecker)
	if !ok {
		return t, satisfied, err
	}
	trace := C.URLTestTraceFrom(ctx)
	if trace == nil {
		return t, satisfied, err
	}
	probe := func(ctx context.Context, through C.Proxy) (uint16, bool) {
		return rxProbe(ctx, through, url, expectedStatus)
	}
	if delay, ok := r.RecheckURLTest(ctx, trace, probe); ok {
		if delay == 0 {
			delay = 1 // a zero delay means a failed test to callers
		}
		return delay, true, nil
	}
	return t, satisfied, err
}

// rxProbe is Proxy.URLTest's measurement through another proxy, without recording it
// in any history: the result belongs to this one recheck only.
func rxProbe(ctx context.Context, through C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, bool) {
	// snapshot before dialing, as Proxy.URLTest does
	t, err := rxMeasure(ctx, through, url, expectedStatus, UnifiedDelay.Load())
	return t, err == nil
}

// errRXStatus is a response whose status the probe did not expect.
var errRXStatus = errors.New("unexpected status")

// RXColdProbe (rx8) is one cold measurement through the given proxy: a new connection,
// timed from the dial to the first response, with no UnifiedDelay second request. It
// records nothing (no delay history, no recheck, no dial-failure callback of a group)
// and marks the context as a probe, so no group on the way relays or blames it.
func RXColdProbe(ctx context.Context, through C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	return rxMeasure(C.WithRXProbe(ctx), through, url, expectedStatus, false)
}

// RXProbe (rx8m) is RXColdProbe timed as the group tests are: with UnifiedDelay, the
// second request of the connection (the scale of the panel and of the url-test scores).
func RXProbe(ctx context.Context, through C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	return rxMeasure(C.WithRXProbe(ctx), through, url, expectedStatus, UnifiedDelay.Load())
}

func rxMeasure(ctx context.Context, through C.Proxy, url string, expectedStatus utils.IntRanges[uint16], unifiedDelay bool) (uint16, error) {
	addr, err := urlToMetadata(url)
	if err != nil {
		return 0, err
	}

	start := time.Now()
	instance, err := through.DialContext(ctx, &addr)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = instance.Close()
	}()

	req, err := http.NewRequest(http.MethodHead, url, nil)
	if err != nil {
		return 0, err
	}
	req = req.WithContext(ctx)

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return 0, err
	}

	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return instance, nil
		},
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       tlsConfig,
	}
	client := http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()

	if unifiedDelay {
		second := time.Now()
		if secondResp, err := client.Do(req); err == nil {
			resp = secondResp
			_ = resp.Body.Close()
			start = second
		}
	}

	if expectedStatus != nil && !expectedStatus.Check(uint16(resp.StatusCode)) {
		return 0, fmt.Errorf("%w %d", errRXStatus, resp.StatusCode)
	}
	t := uint16(time.Since(start) / time.Millisecond)
	if t == 0 {
		t = 1
	}
	return t, nil
}
