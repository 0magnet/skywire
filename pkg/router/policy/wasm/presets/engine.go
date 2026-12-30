// Package presets pkg/router/policy/wasm/presets/engine.go c2-net-routing
package presets

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/skycoin/skywire/pkg/router/policy"
	"github.com/skycoin/skywire/pkg/router/policy/preset"
)

// Engine runs one compiled-in preset. It implements policy.Engine and keeps controller state
// for each route group.
type Engine struct {
	preset string

	mu      sync.Mutex
	engines preset.Engines
}

// NewEngine returns the engine of a preset listed in the manifest.
func NewEngine(name string) (*Engine, error) {
	if !Has(name) {
		return nil, fmt.Errorf("unknown preset %q, available: %s", name, strings.Join(Names(), ", "))
	}
	return &Engine{preset: name}, nil
}

// Active reports true, since a compiled-in preset is always loaded.
func (*Engine) Active() bool { return true }

// Source names the preset as a policy value does.
func (e *Engine) Source() string { return "preset:" + e.preset }

// Close does nothing.
func (*Engine) Close() error { return nil }

// Decide runs the preset's decide logic.
func (e *Engine) Decide(ctx context.Context, rctx policy.RoutingContext, candidates []policy.Candidate) (policy.RouteSpec, error) {
	if err := ctx.Err(); err != nil {
		return policy.RouteSpec{}, nil
	}
	if rctx.Now.IsZero() {
		rctx.Now = time.Now()
	}
	preset.ApplyOverrideTunables(rctx.CLIOverrides)
	spec := preset.Decide(e.preset, presetContext(rctx), presetCandidates(candidates))
	return specFromPreset(spec), nil
}

// OnTick runs the preset's tick controller for the route group rctx names.
func (e *Engine) OnTick(ctx context.Context, rctx policy.RoutingContext, legs []policy.LegInfo) (policy.RotationAction, error) {
	if err := ctx.Err(); err != nil {
		return policy.RotationAction{}, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	eng := e.engines.For(preset.GroupKey(rctx.PeerPK, rctx.Port, rctx.LocalPort))
	a := eng.OnTick(e.preset, presetLegs(legs))
	return policy.RotationAction{
		DropLegs:           a.DropLegs,
		AddLeg:             a.AddLeg,
		ExcludeHops:        a.ExcludeHops,
		DemoteToStandby:    a.DemoteToStandby,
		PromoteFromStandby: a.PromoteFromStandby,
		AddForwardLeg:      a.AddForwardLeg,
	}, nil
}

// OnLegChange returns the empty spec. No preset reacts to one.
func (*Engine) OnLegChange(context.Context, policy.RoutingContext, []policy.LegInfo, policy.LegChange) (policy.RouteSpec, error) {
	return policy.RouteSpec{}, nil
}

// SelfHealTarget reports the adaptive preset's live pool size, active plus standby, so
// lowering it re-caps self-heal.
func (e *Engine) SelfHealTarget() (int, bool) {
	if e.preset == "adaptive" {
		return preset.AdaptRevActive() + preset.AdaptStandbyMax(), true
	}
	return 0, false
}

func presetContext(r policy.RoutingContext) preset.Context {
	return preset.Context{
		App:               r.App,
		PeerPK:            r.PeerPK,
		Port:              r.Port,
		NowUnixNano:       r.Now.UnixNano(),
		CLIOverrides:      r.CLIOverrides,
		DirectDial:        r.DirectDial,
		TransportKind:     r.TransportKind,
		ReverseCandidates: presetCandidates(r.ReverseCandidates),
	}
}

func presetCandidates(cs []policy.Candidate) []preset.Candidate {
	if cs == nil {
		return nil
	}
	out := make([]preset.Candidate, len(cs))
	for i, c := range cs {
		out[i] = preset.Candidate{
			Hops:           c.Hops,
			HopsGeo:        c.HopsGeo,
			EstLatencyMs:   c.EstLatencyMs,
			TransportKinds: c.TransportKinds,
		}
	}
	return out
}

func presetLegs(ls []policy.LegInfo) []preset.LegInfo {
	out := make([]preset.LegInfo, len(ls))
	for i, l := range ls {
		out[i] = preset.LegInfo{
			Index:       l.Index,
			Kind:        l.Kind,
			TransportID: l.TransportID,
			LatencyMs:   l.LatencyMs,
			Alive:       l.Alive,
			Standby:     l.Standby,
			Direct:      l.Direct,
			Flipped:     l.Flipped,
			SentBytes:   l.SentBytes,
			RecvBytes:   l.RecvBytes,
			Retransmits: l.Retransmits,
			Hops:        l.Hops,
		}
	}
	return out
}

func presetCandidatePtr(c *preset.Candidate) *policy.Candidate {
	if c == nil {
		return nil
	}
	return &policy.Candidate{
		Hops:           c.Hops,
		HopsGeo:        c.HopsGeo,
		EstLatencyMs:   c.EstLatencyMs,
		TransportKinds: c.TransportKinds,
	}
}

func specFromPreset(s preset.Spec) policy.RouteSpec {
	return policy.RouteSpec{
		Chosen:                  presetCandidatePtr(s.Chosen),
		ReverseChosen:           presetCandidatePtr(s.ReverseChosen),
		Mux:                     s.Mux,
		ForwardMux:              s.ForwardMux,
		ReverseMux:              s.ReverseMux,
		MinHops:                 s.MinHops,
		ForwardMinHops:          s.ForwardMinHops,
		ReverseMinHops:          s.ReverseMinHops,
		Fallback:                s.Fallback,
		Distribution:            s.Distribution,
		RotationIntervalSeconds: s.RotationIntervalSeconds,
		SessionShape:            s.SessionShape,
	}
}
