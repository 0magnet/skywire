// Package router pkg/router/leg_upload_row_emu_test.go c2-net-routing
package router

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/logging"
)

// uploadRowRig is a tunnel whose two legs are as a download left them, adaptive or as without a policy.
func uploadRowRig(t *testing.T, adaptive bool, legs []emuLegSpec) *emuRig {
	t.Helper()
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	rig := newEmuRig(t, emuOpts{Legs: legs, Directional: true, LegState: true, LegRehome: true, FlipControl: true, HolRetx: true, Shared: newEmuShared(ml)})
	if adaptive {
		directionShape(t, rig, false)
	}
	rig.writeBytes = 32 * 1024
	return rig
}

// uploadAckBursts holds the acks of both legs back for 250 ms, and lets them come together.
func uploadAckBursts(rig *emuRig) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			for _, conn := range rig.B.conns {
				conn.Egress().Pause(250 * time.Millisecond)
			}
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
			}
		}
	}()
	return func() { close(stop); <-done }
}

// uploadRow uploads 8 MB n times over adaptive and none in turn, and returns the sorted speeds in
// MB/s. Every fourth time the window of the direct leg grows slowly, as that of 7503 in r25.
func uploadRow(t *testing.T, n int, legs []emuLegSpec) (adaptive, none []float64) {
	t.Helper()
	rigs := map[bool]*emuRig{true: uploadRowRig(t, true, legs), false: uploadRowRig(t, false, legs)}
	speeds := map[bool][]float64{}
	for _, rig := range rigs {
		defer uploadAckBursts(rig)()
	}
	for round := range n {
		threshold := tcpThresholdHigh
		if round%4 == 3 {
			threshold = 16
		}
		for _, policy := range []bool{true, false} {
			rig := rigs[policy]
			rig.A.conns[1].Egress().TCPThresholdSet(threshold)
			before := rig.legSentBytes(rig.A)
			x := rig.Transfer(emuUp, 8*emuMB, emuTimeout)
			require.True(t, x.HashOK)
			after := rig.legSentBytes(rig.A)
			mbps := 8 / x.Elapsed.Seconds()
			speeds[policy] = append(speeds[policy], mbps)
			up := rig.A.rg.MuxStats().Legs
			t.Logf("adaptive %v %2d %.2f MB/s, multihop %.1f direct %.1f MB, believed %.2f and %.2f, leg %d", policy, round, mbps,
				float64(after[0]-before[0])/emuMB, float64(after[1]-before[1])/emuMB, up[0].UploadBps/emuMB, up[1].UploadBps/emuMB, rig.A.rg.mux.confinedForwardIdx())
		}
	}
	slices.Sort(speeds[true])
	slices.Sort(speeds[false])
	t.Logf("median %.2f against %.2f, slowest %.2f against %.2f", speeds[true][n/2], speeds[false][n/2], uploadRowSlowest(speeds[true]), uploadRowSlowest(speeds[false]))
	return speeds[true], speeds[false]
}

// uploadRowSlowest is the average of the three slowest uploads, as a single one is mostly chance.
func uploadRowSlowest(sorted []float64) float64 { return (sorted[0] + sorted[1] + sorted[2]) / 3 }

// uploadRowLimit is what the clock of a busy machine moves the speeds of two equal rigs apart.
const uploadRowLimit = 0.8

// TestEmuUploadsInARow checks adaptive is no slower than none on legs like the real ones, neither
// usually nor in the slowest upload.
func TestEmuUploadsInARow(t *testing.T) {
	warm := directionLeg("multihop", 9*emuMB/2, 5*emuMB, 155*time.Millisecond)
	warm.Up.QueueBytes = 128 * 1024
	for name, direct := range map[string]int64{"7503": 4 * emuMB, "c3b9": 5 * emuMB / 4} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adaptive, none := uploadRow(t, 15, []emuLegSpec{warm, tcpLeg("direct", true, direct, tcpThresholdHigh, 140*time.Millisecond)})
			require.GreaterOrEqual(t, adaptive[7], uploadRowLimit*none[7])
			require.GreaterOrEqual(t, uploadRowSlowest(adaptive), uploadRowLimit*uploadRowSlowest(none))
		})
	}
}

// TestEmuUploadsAfterStart checks the first 8 uploads, with no speed known, on a tunnel whose
// multihop leg is slow for uploads as f101 was in the lean run.
func TestEmuUploadsAfterStart(t *testing.T) {
	t.Parallel()
	slow := directionLeg("multihop", emuMB, 5*emuMB, 200*time.Millisecond)
	slow.Up.QueueBytes = 128 * 1024
	adaptive, none := uploadRow(t, 8, []emuLegSpec{slow, tcpLeg("direct", true, 3*emuMB, tcpThresholdHigh, 145*time.Millisecond)})
	require.GreaterOrEqual(t, adaptive[4], uploadRowLimit*none[4])
	require.GreaterOrEqual(t, uploadRowSlowest(adaptive), uploadRowLimit*uploadRowSlowest(none))
}

// TestEmuUploadLeavesCrawlingLeg checks an upload gets help, and then another first leg, when the
// leg that was the fastest starts cold and slowly, as 7503 did in rounds 9 and 14 of r25.
func TestEmuUploadLeavesCrawlingLeg(t *testing.T) {
	warm := directionLeg("multihop", 5*emuMB/2, 5*emuMB, 155*time.Millisecond)
	warm.Up.QueueBytes = 128 * 1024
	for _, adaptive := range []bool{true, false} {
		t.Run(map[bool]string{true: "adaptive", false: "none"}[adaptive], func(t *testing.T) {
			t.Parallel()
			rig := uploadRowRig(t, adaptive, []emuLegSpec{warm, tcpLeg("direct", true, 4*emuMB, tcpThresholdHigh, 140*time.Millisecond)})
			for range 3 {
				uploadLegBytes(t, rig, 12*emuMB)
				time.Sleep(700 * time.Millisecond)
			}
			require.Equal(t, 1, rig.A.rg.mux.confinedForwardIdx())
			rig.A.conns[1].Egress().TCPThresholdSet(16)
			rig.A.conns[1].Egress().RateSet(emuMB / 2)
			speeds := rig.A.rg.mux.uploadSpeeds.Load()
			speeds.note(rig.ids[0], 0.2e6, time.Now()) // it only helped, and r25 had such speeds for both
			speeds.note(rig.ids[1], 11e6, time.Now())
			for range 3 {
				before := rig.legSentBytes(rig.A)
				x := rig.Transfer(emuUp, 8*emuMB, emuTimeout)
				require.True(t, x.HashOK)
				after := rig.legSentBytes(rig.A)
				t.Logf("crawl %.1f s, multihop %.1f MB, direct %.1f MB", x.Elapsed.Seconds(), float64(after[0]-before[0])/emuMB, float64(after[1]-before[1])/emuMB)
				require.Less(t, x.Elapsed, 5500*time.Millisecond, "the other leg alone takes 3.5 s")
				time.Sleep(700 * time.Millisecond)
			}
			require.Equal(t, 0, rig.A.rg.mux.confinedForwardIdx())
		})
	}
}
