package constant

import (
	"context"
	"errors"
)

// mihomo-rx (rx8): context markers and errors shared by the fallback relay, URL tests
// and the tunnel.

// ErrRXPlanExhausted ends a connection whose relay plan was used up: every route of the
// plan was tried. The tunnel must not retry it with a fresh plan (one plan per
// connection).
var ErrRXPlanExhausted = errors.New("every route of the relay plan failed")

type rxProbeKey struct{}

// WithRXProbe marks ctx as a URL test (a health check, a recheck, an rx verification or
// regression probe). Marked traffic must measure the path it was sent to: it is never
// relayed through another member, rerouted by per-target avoidance or used as blame.
func WithRXProbe(ctx context.Context) context.Context {
	if RXProbeFrom(ctx) {
		return ctx
	}
	return context.WithValue(ctx, rxProbeKey{}, true)
}

// RXProbeFrom reports whether ctx carries the probe marker.
func RXProbeFrom(ctx context.Context) bool {
	v, _ := ctx.Value(rxProbeKey{}).(bool)
	return v
}

type rxCoordinatedKey struct{}

// WithRXCoordinated marks ctx as one attempt of an outer relay plan: groups reached by
// it dial their own choice once and do not wrap or race the connection again.
func WithRXCoordinated(ctx context.Context) context.Context {
	if RXCoordinatedFrom(ctx) {
		return ctx
	}
	return context.WithValue(ctx, rxCoordinatedKey{}, true)
}

// RXCoordinatedFrom reports whether ctx carries the outer relay marker.
func RXCoordinatedFrom(ctx context.Context) bool {
	v, _ := ctx.Value(rxCoordinatedKey{}).(bool)
	return v
}

// RXRetirer is implemented by groups that own background work (rx schedulers). The
// tunnel retires the groups a configuration reload replaced.
type RXRetirer interface {
	RXRetire()
}
