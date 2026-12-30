package presets

import (
	"context"
	"reflect"
	"testing"

	"github.com/skycoin/skywire/pkg/router/policy"
)

// TestTickPerRouteGroup checks an engine keeps state per group (ctx.local_port), so a healthy
// group does not reset the bad-primary streak of another.
func TestTickPerRouteGroup(t *testing.T) {
	pair := func(tid0 string, lat0 int, tid1 string, lat1 int) []policy.LegInfo {
		return []policy.LegInfo{
			{Index: 0, TransportID: tid0, Kind: "swtr", LatencyMs: lat0, Alive: true},
			{Index: 1, TransportID: tid1, Kind: "swtr", LatencyMs: lat1, Alive: true},
		}
	}
	ctxA := policy.RoutingContext{App: "skysocks-client", PeerPK: "02aa", Port: 3, LocalPort: 49283}
	ctxB := policy.RoutingContext{App: "skysocks-client", PeerPK: "02aa", Port: 3, LocalPort: 49284}
	// Run with only group A, with A and B apart, and with both under one key.
	run := func(b *policy.RoutingContext) []policy.RotationAction {
		e, err := NewEngine("adaptive")
		if err != nil {
			t.Fatal(err)
		}
		var out []policy.RotationAction
		for range 6 {
			act, err := e.OnTick(context.Background(), ctxA, pair("a0", 3000, "a1", 40))
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, act)
			if b == nil {
				continue
			}
			if _, err := e.OnTick(context.Background(), *b, pair("b0", 40, "b1", 45)); err != nil {
				t.Fatal(err)
			}
		}
		return out
	}
	alone := run(nil)
	if got := run(&ctxB); !reflect.DeepEqual(got, alone) {
		t.Fatalf("a second group changed the first one's actions: %+v, alone %+v", got, alone)
	}
	if got := run(&ctxA); reflect.DeepEqual(got, alone) {
		t.Fatal("shared state acts the same here, so this sequence proves nothing")
	}
}

func TestNewEngineRefusesUnknownPreset(t *testing.T) {
	if _, err := NewEngine("nonsense"); err == nil {
		t.Fatal("an unknown name must be an error")
	}
}
