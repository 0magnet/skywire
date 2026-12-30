//go:build tinygo

// Package wasm pkg/router/policy/wasm/evaluator_tinygo.go c2-net-routing
//
// TinyGo builds cannot link wazero, so policy files compiled to wasm cannot run there. The
// built-in presets do not need it.
package wasm

import (
	"context"
	"errors"
	"time"

	"github.com/skycoin/skywire/pkg/router/policy"
)

var errNoWASM = errors.New("wasm routing policies are not available in the TinyGo build")

// Clock supplies the time to a policy.
type Clock interface{ Now() time.Time }

// Evaluator stands in for the wazero one and is never created.
type Evaluator struct{}

// Option configures an Evaluator.
type Option func(*Evaluator)

// WithProvider is accepted and ignored.
func WithProvider(policy.Provider) Option { return func(*Evaluator) {} }

// WithLogger is accepted and ignored.
func WithLogger(func(format string, args ...interface{})) Option { return func(*Evaluator) {} }

// WithClock is accepted and ignored.
func WithClock(Clock) Option { return func(*Evaluator) {} }

// NewEvaluator reports that this build has no wasm runtime.
func NewEvaluator(string, []byte, ...Option) (*Evaluator, error) { return nil, errNoWASM }

// Close does nothing.
func (*Evaluator) Close() error { return nil }

// Decide returns the empty spec.
func (*Evaluator) Decide(context.Context, policy.RoutingContext, []policy.Candidate) (policy.RouteSpec, error) {
	return policy.RouteSpec{}, errNoWASM
}

// OnTick returns no action.
func (*Evaluator) OnTick(context.Context, policy.RoutingContext, []policy.LegInfo) (policy.RotationAction, error) {
	return policy.RotationAction{}, errNoWASM
}

// OnLegChange returns the empty spec.
func (*Evaluator) OnLegChange(context.Context, policy.RoutingContext, []policy.LegInfo, policy.LegChange) (policy.RouteSpec, error) {
	return policy.RouteSpec{}, errNoWASM
}
