package adapter

import (
	"context"
	"errors"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
)

const rxURL = "https://www.gstatic.com/generate_204"

// rxFailingAdapter fails every dial; with recheck set it also implements C.URLTestRechecker.
type rxFailingAdapter struct {
	C.ProxyAdapter
	calls int
}

func (a *rxFailingAdapter) Name() string { return "g" }
func (a *rxFailingAdapter) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, errors.New("dial failed")
}

type rxRecheckingAdapter struct {
	rxFailingAdapter
	delay uint16
	ok    bool
}

func (a *rxRecheckingAdapter) RecheckURLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, bool) {
	a.calls++
	return a.delay, a.ok
}

func TestRXProxyURLTestWithoutRechecker(t *testing.T) {
	p := NewProxy(&rxFailingAdapter{})
	_, err := p.URLTest(context.Background(), rxURL, nil)
	assert.Error(t, err)
	assert.False(t, p.AliveForTestUrl(rxURL))
}

func TestRXProxyURLTestRecheckOK(t *testing.T) {
	a := &rxRecheckingAdapter{delay: 42, ok: true}
	p := NewProxy(a)
	d, err := p.URLTest(context.Background(), rxURL, nil)
	assert.NoError(t, err)
	assert.Equal(t, uint16(42), d)
	assert.Equal(t, 1, a.calls)
	assert.True(t, p.AliveForTestUrl(rxURL))
	assert.Equal(t, uint16(42), p.LastDelayForTestUrl(rxURL))
	hist := p.ExtraDelayHistories()[rxURL].History
	assert.Len(t, hist, 1) // the first failure is not recorded
}

func TestRXProxyURLTestRecheckFails(t *testing.T) {
	a := &rxRecheckingAdapter{ok: false}
	p := NewProxy(a)
	_, err := p.URLTest(context.Background(), rxURL, nil)
	assert.Error(t, err)
	assert.Equal(t, 1, a.calls)
	assert.False(t, p.AliveForTestUrl(rxURL))
	assert.Equal(t, uint16(0xffff), p.LastDelayForTestUrl(rxURL))
}

func TestRXProxyURLTestRecheckZeroDelayIsNotAFailure(t *testing.T) {
	p := NewProxy(&rxRecheckingAdapter{delay: 0, ok: true})
	d, err := p.URLTest(context.Background(), rxURL, nil)
	assert.NoError(t, err)
	assert.Equal(t, uint16(1), d)
	assert.True(t, p.AliveForTestUrl(rxURL))
}
