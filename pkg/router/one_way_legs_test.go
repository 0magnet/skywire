// Package router pkg/router/one_way_legs_test.go c2-net-routing
package router

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/router/routersettings"
	"github.com/skycoin/skywire/pkg/routing"
)

// oneWayEmuRig is an active tunnel under shape 1x3 with its aux legs parked on both ends, as
// the converger leaves them. directFirst makes the first leg a direct one.
func oneWayEmuRig(t *testing.T, directFirst bool) *emuRig {
	t.Helper()
	legs := make([]emuLegSpec, 3)
	for i := range legs {
		rtt := time.Duration(20+10*i) * time.Millisecond
		legs[i] = symmetric(fmt.Sprintf("leg%d-%v", i, rtt), 4*emuMB, rtt, 2*emuMB)
	}
	legs[0].Direct = directFirst
	rig := newEmuRig(t, emuOpts{Legs: legs, Directional: true, LegState: true})
	rig.A.rg.SetAppName(shapeEmuApp)
	rig.A.rg.SetTunnelRole(tunnelRoleActive)
	rig.A.rg.setSessionShape("1x3")
	for _, id := range legTpIDs(rig.A.rg)[1:] {
		rig.A.rg.parkSpareLeg(id)
	}
	require.Eventually(t, func() bool { return len(activeLegIDs(rig.B.rg)) == 1 }, 5*time.Second, 10*time.Millisecond)
	return rig
}

// oneWayCarrier moves 2 MB in dir and returns the one leg that carried it. Another leg may
// hold nothing but retransmits, which take any active leg.
func oneWayCarrier(t *testing.T, rig *emuRig, dir emuDir) int {
	t.Helper()
	const total, frameMax = 2 * emuMB, 1<<16 + routing.PacketHeaderSize
	rg := rig.B.rg
	if dir == emuUp {
		rg = rig.A.rg
	}
	read := func() []LegStats {
		rg.mu.Lock()
		defer rg.mu.Unlock()
		return rg.mux.snapshotLegs()
	}
	before := read()
	x := rig.Transfer(dir, total, 30*time.Second)
	require.NoError(t, x.Err)
	require.True(t, x.HashOK)
	carrier := -1
	for i, leg := range read() {
		sent, resent := leg.SentBytes-before[i].SentBytes, leg.Retransmits-before[i].Retransmits
		if sent >= total {
			carrier = i
			continue
		}
		require.LessOrEqual(t, sent, resent*frameMax, "%s put new data on leg %d", dir, i)
	}
	return carrier
}

// TestOneWayLegsSeparateDirections checks each direction has one leg of its own and the
// third stays spare.
func TestOneWayLegsSeparateDirections(t *testing.T) {
	for _, tc := range []struct {
		name        string
		directFirst bool
		up, down    int
	}{
		{"direct and multihop", true, 0, 1},
		{"multihop only", false, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := oneWayEmuRig(t, tc.directFirst)
			rg := rig.A.rg
			require.Equal(t, shapeVerdictHeld, shapeStep([]*RouteGroup{rg}, nil, time.Now(), nil))
			want := len(activeLegIDs(rg))
			require.Eventually(t, func() bool { return len(activeLegIDs(rig.B.rg)) == want }, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, tc.up, oneWayCarrier(t, rig, emuUp))
			require.Equal(t, tc.down, oneWayCarrier(t, rig, emuDown))

			// An upload past its window must not stride other legs.
			rg.mux.fwdFan.on.Store(true)
			rg.mux.fwdFan.lastSat.Store(time.Now().UnixNano())
			require.False(t, rg.mux.forwardFanoutActive())
		})
	}
}

// TestOneWayLegsFlip checks a flip moves the upload to the multihop leg and the download to
// the direct one.
func TestOneWayLegsFlip(t *testing.T) {
	rig := oneWayEmuRig(t, true)
	rig.A.rg.keepOneWayLegs(3)
	require.Eventually(t, func() bool { return len(activeLegIDs(rig.B.rg)) == 2 }, 5*time.Second, 10*time.Millisecond)
	rig.A.rg.mux.setFlipped(true)
	rig.B.rg.mux.setFlipped(true)
	require.Equal(t, 1, oneWayCarrier(t, rig, emuUp))
	require.Equal(t, 0, oneWayCarrier(t, rig, emuDown))
}

// TestOneWayLegsSpareTakesOver checks the spare replaces the leg of either direction.
func TestOneWayLegsSpareTakesOver(t *testing.T) {
	for _, dead := range []int{0, 1} {
		t.Run(fmt.Sprintf("leg %d", dead), func(t *testing.T) {
			rig := oneWayEmuRig(t, false)
			rig.A.rg.keepOneWayLegs(3)
			require.Equal(t, 1, oneWayCarrier(t, rig, emuUp))
			ids := legTpIDs(rig.A.rg)
			for _, rg := range []*RouteGroup{rig.A.rg, rig.B.rg} {
				require.Equal(t, 1, rg.pruneDeadLegs([]uuid.UUID{ids[dead]}, "test", "liveness-dead"))
			}
			rig.A.rg.keepOneWayLegs(3)
			require.Equal(t, 1, oneWayCarrier(t, rig, emuUp))
			require.Equal(t, 0, oneWayCarrier(t, rig, emuDown))
		})
	}
}

// TestOneWayLegsFollowMuxShape checks a per-app mux.shape of two legs returns a running
// tunnel to one leg for both directions.
func TestOneWayLegsFollowMuxShape(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rig := oneWayEmuRig(t, true)
	rg := rig.A.rg
	step := func() { shapeStep([]*RouteGroup{rg}, nil, time.Now(), nil) }
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShapeHold.Name(), "true"))
	step()
	require.True(t, rg.mux.oneWay.Load())
	require.Len(t, activeLegIDs(rg), 2)

	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "1x2"))
	step()
	require.False(t, rg.mux.oneWay.Load())
	require.Len(t, activeLegIDs(rg), 1)
}
