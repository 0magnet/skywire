// Package router pkg/router/leg_upload_place_emu_test.go c2-net-routing
package router

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/logging"
)

// uploadPlaceRig is a tunnel with a live flip controller, whose legs have these upload speeds.
func uploadPlaceRig(t *testing.T, multihop, direct int64) *emuRig {
	t.Helper()
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	legs := []emuLegSpec{
		tcpLeg("multihop", false, multihop, tcpThresholdHigh, 130*time.Millisecond),
		tcpLeg("direct", true, direct, tcpThresholdHigh, 145*time.Millisecond),
	}
	for i := range legs {
		legs[i].Up.QueueBytes = emuMB
	}
	rig := newEmuRig(t, emuOpts{Legs: legs, Directional: true, LegState: true, LegRehome: true, FlipControl: true, HolRetx: true, Shared: newEmuShared(ml)})
	directionShape(t, rig, false)
	rig.writeBytes = 32 * 1024
	return rig
}

// uploadLegBytes uploads n bytes and logs what each leg carried.
func uploadLegBytes(t *testing.T, rig *emuRig, n int64) {
	t.Helper()
	before := rig.legSentBytes(rig.A)
	x := rig.Transfer(emuUp, n, emuTimeout)
	require.NoError(t, x.Err)
	require.True(t, x.HashOK)
	after := rig.legSentBytes(rig.A)
	var legs [2]float64
	for i := range legs {
		legs[i] = float64(after[i]-before[i]) / emuMB
	}
	t.Logf("%.2f MB/s, multihop %.1f MB, direct %.1f MB", float64(n)/emuMB/x.Elapsed.Seconds(), legs[0], legs[1])
}

// TestEmuUploadStartsOnFastestLeg checks an upload starts on the leg that was the fastest for
// uploads, whatever class the traffic before it left for them.
func TestEmuUploadStartsOnFastestLeg(t *testing.T) {
	for _, slowDirect := range []bool{true, false} {
		for _, flipped := range []bool{false, true} {
			t.Run(fmt.Sprintf("slow direct %v flipped %v", slowDirect, flipped), func(t *testing.T) {
				t.Parallel()
				speeds := [2]int64{4 * emuMB, emuMB}
				fast := 0
				if !slowDirect {
					speeds[0], speeds[1], fast = speeds[1], speeds[0], 1
				}
				rig := uploadPlaceRig(t, speeds[0], speeds[1])
				uploadLegBytes(t, rig, 24*emuMB)
				time.Sleep(2500 * time.Millisecond)
				rig.A.rg.mux.setFlipped(flipped)
				uploadLegBytes(t, rig, emuMB) // over before the controller flips
				require.Equal(t, fast, rig.A.rg.mux.confinedForwardIdx())
			})
		}
	}
}
