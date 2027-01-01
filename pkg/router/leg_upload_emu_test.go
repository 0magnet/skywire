// Package router pkg/router/leg_upload_emu_test.go c2-net-routing
package router

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	tcpThresholdLow  = 70   // the live direct leg held 49 to 94 segments
	tcpThresholdHigh = 2000 // slow start reaches the line
)

// tcpLeg is a leg whose two directions are TCP connections with a send buffer of 128 KB.
func tcpLeg(name string, direct bool, up int64, threshold int, rtt time.Duration) emuLegSpec {
	leg := directionLeg(name, up, 5*emuMB, rtt)
	leg.Direct = direct
	leg.Up.TCPThreshold, leg.Down.TCPThreshold = threshold, tcpThresholdHigh
	leg.Up.QueueBytes, leg.Down.QueueBytes = 128*1024, 128*1024
	return leg
}

// uploadRig is a tunnel with a multihop and a direct leg, under the adaptive policy or none.
func uploadRig(t *testing.T, adaptive bool, multihop, direct emuLegSpec) *emuRig {
	t.Helper()
	if adaptive {
		return directionRig(t, false, multihop, direct)
	}
	return newEmuRig(t, emuOpts{Legs: []emuLegSpec{multihop, direct}, Directional: true, LegState: true})
}

// uploadSpeed runs uploads of 8 MB with a pause before each, in which a TCP window starts
// again. It returns their speed together in MB/s, and what each leg sent.
func uploadSpeed(t *testing.T, rig *emuRig, count int, beside bool) (float64, []uint64) {
	t.Helper()
	var wg sync.WaitGroup
	if beside {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if x := rig.Transfer(emuDown, 48*emuMB, 2*emuTimeout); !x.HashOK {
				t.Errorf("download: %v", x.Err)
			}
		}()
	}
	took := time.Duration(0)
	before := rig.legSentBytes(rig.A)
	for range count {
		time.Sleep(600 * time.Millisecond)
		x := rig.Transfer(emuUp, 8*emuMB, emuTimeout)
		require.NoError(t, x.Err)
		require.True(t, x.HashOK)
		t.Logf("%.2f MB/s", 8/x.Elapsed.Seconds())
		took += x.Elapsed
	}
	sent := rig.legSentBytes(rig.A)
	for i := range sent {
		sent[i] -= before[i]
	}
	wg.Wait()
	return float64(8*count) / took.Seconds(), sent
}

// TestEmuUploadLikeNone compares uploads of the adaptive policy with policy none on the legs
// that the live uploads met. The margin is wide because some uploads are twice as fast.
func TestEmuUploadLikeNone(t *testing.T) {
	const multihopTrip, directTrip = 190 * time.Millisecond, 145 * time.Millisecond
	for _, tc := range []struct {
		name             string
		multihop, direct int64
		threshold        int
		count            int
		beside           bool
	}{
		{"direct grows slowly", 4 * emuMB, 4 * emuMB, tcpThresholdLow, 4, false},
		{"direct steady at 1.3", 4 * emuMB, 13 * emuMB / 10, tcpThresholdHigh, 4, false},
		{"multihop slow", emuMB / 2, 4 * emuMB, tcpThresholdHigh, 4, false},
		{"both slow", emuMB / 2, emuMB / 2, tcpThresholdLow, 2, false},
		{"beside a download", 4 * emuMB, 13 * emuMB / 10, tcpThresholdHigh, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			multihop := tcpLeg("multihop", false, tc.multihop, tcpThresholdHigh, multihopTrip)
			direct := tcpLeg("direct", true, tc.direct, tc.threshold, directTrip)
			none, noneSent := uploadSpeed(t, uploadRig(t, false, multihop, direct), tc.count, tc.beside)
			adaptive, sent := uploadSpeed(t, uploadRig(t, true, multihop, direct), tc.count, tc.beside)
			t.Logf("none %.2f MB/s %v, adaptive %.2f MB/s %v", none, noneSent, adaptive, sent)
			require.Greater(t, adaptive, 0.7*none)
		})
	}
}

// TestLegSpareIsSendable checks a spare is standby for the exit and sendable for the client,
// until the leg is parked for good.
func TestLegSpareIsSendable(t *testing.T) {
	rig := directionRig(t, false, directionLeg("a", 4*emuMB, 4*emuMB, 10*time.Millisecond),
		directionLeg("b", 4*emuMB, 4*emuMB, 10*time.Millisecond))
	require.True(t, rig.A.rg.mux.isLegStandby(1))
	require.True(t, rig.A.rg.mux.legReadyAt(1))
	require.False(t, rig.B.rg.mux.legReadyAt(1))
	rig.A.rg.setLegStandbyByID(rig.ids[1], true)
	require.False(t, rig.A.rg.mux.legReadyAt(1), "a leg that leaves the group")
}
