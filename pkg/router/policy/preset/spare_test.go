package preset

import (
	"reflect"
	"testing"
)

// TestAdaptiveDefaultHoldsOneLegAndOneSpare checks the shipped widths never stripe and never
// grow, even under load.
func TestAdaptiveDefaultHoldsOneLegAndOneSpare(t *testing.T) {
	if AdaptRevActive() != 1 || AdaptCap() != 1 || AdaptStandbyMax() != 1 {
		t.Fatalf("widths = %d/%d/%d, want 1/1/1", AdaptRevActive(), AdaptCap(), AdaptStandbyMax())
	}
	e := New()
	for i := 1; i <= 20; i++ {
		legs := []LegInfo{activeLeg(0, "a", uint64(i)*50_000_000), standbyLeg(1, "b")}
		if got := e.OnTick("adaptive", legs); !reflect.DeepEqual(got, RotationAction{}) {
			t.Fatalf("tick %d: a loaded leg with its spare must be left alone; got %+v", i, got)
		}
	}
}

// TestAdaptiveUploadLegDoesNotUseUpTheCap checks a unidirectional group still gets a download
// leg at a cap of 1.
func TestAdaptiveUploadLegDoesNotUseUpTheCap(t *testing.T) {
	up := activeLeg(0, "up", 0)
	up.Direct = true
	got := New().OnTick("adaptive", []LegInfo{up, standbyLeg(1, "down")})
	if len(got.PromoteFromStandby) != 1 || got.PromoteFromStandby[0] != 1 {
		t.Fatalf("the download leg must be promoted; got %+v", got)
	}
}

// TestAdaptiveSwapsLoneSlowLeg checks a much faster spare takes over, but only while the
// group is quiet.
func TestAdaptiveSwapsLoneSlowLeg(t *testing.T) {
	legs := func(recv uint64) []LegInfo {
		slow := activeLeg(0, "slow", recv)
		slow.LatencyMs = 900
		return []LegInfo{slow, standbyLeg(1, "fast")}
	}
	e := New()
	for i := 1; i < adaptHysteresis; i++ {
		if got := e.OnTick("adaptive", legs(0)); !reflect.DeepEqual(got, RotationAction{}) {
			t.Fatalf("tick %d: swapped before the hysteresis; got %+v", i, got)
		}
	}
	want := RotationAction{PromoteFromStandby: []int{1}, DropLegs: []int{0}}
	if got := e.OnTick("adaptive", legs(0)); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}

	busy := New()
	for i := 1; i <= 10; i++ {
		if got := busy.OnTick("adaptive", legs(uint64(i)*10_000_000)); !reflect.DeepEqual(got, RotationAction{}) {
			t.Fatalf("busy tick %d: a transfer inflates its own latency, so nothing may move; got %+v", i, got)
		}
	}
}

// TestAdaptiveKeepsDirectDial checks an existing direct transport is used as it is.
func TestAdaptiveKeepsDirectDial(t *testing.T) {
	if got := Decide("adaptive", Context{App: "skynet-client", DirectDial: true}, nil); !reflect.DeepEqual(got, Spec{}) {
		t.Fatalf("got %+v, want the visor default", got)
	}
}

// TestAdaptiveWidthSettersRaiseEachOther checks a raised width is not cut back by a lower cap.
func TestAdaptiveWidthSettersRaiseEachOther(t *testing.T) {
	setAdaptive(t, 1, 1, 1)
	if got := SetAdaptRevActive(4); got != 4 || AdaptCap() != 4 || AdaptStandbyMax() != 4 {
		t.Fatalf("width %d cap %d standby %d, want 4 each", got, AdaptCap(), AdaptStandbyMax())
	}
	SetAdaptStandbyMax(1)
	if AdaptCap() != 1 || AdaptRevActive() != 1 {
		t.Fatalf("cap %d width %d, want 1 each", AdaptCap(), AdaptRevActive())
	}
}
