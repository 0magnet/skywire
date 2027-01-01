// Package router pkg/router/leg_send_queue_emu_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sendQueueRig has a multihop leg of 4 MB/s and a direct leg that the scheduler likes better,
// as its round trip is shorter.
func sendQueueRig(t *testing.T, adaptive bool, direct int64, threshold int) *emuRig {
	t.Helper()
	return uploadRig(t, adaptive, tcpLeg("multihop", false, 4*emuMB, tcpThresholdHigh, 190*time.Millisecond),
		tcpLeg("direct", true, direct, threshold, 145*time.Millisecond))
}

// TestEmuUploadFillsBothLegs checks a leg whose connection blocks does not stop the other one.
func TestEmuUploadFillsBothLegs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		direct    int64
		threshold int
		least     float64
	}{
		{"direct steady at 1.3", 13 * emuMB / 10, tcpThresholdHigh, 2.4}, // 3.19 is the limit
		{"direct grows slowly", 4 * emuMB, tcpThresholdLow, 2.2},         // 2.97
		{"direct slow", emuMB / 2, tcpThresholdHigh, 2.1},
	} {
		for _, adaptive := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: " none", true: " adaptive"}[adaptive], func(t *testing.T) {
				t.Parallel()
				got, sent := uploadSpeed(t, sendQueueRig(t, adaptive, tc.direct, tc.threshold), 4, false)
				t.Logf("%.2f MB/s, %v", got, sent)
				require.Greater(t, got, tc.least)
			})
		}
	}
}

// TestEmuUploadLeavesCollapsedDirectLeg checks an upload mostly avoids a direct leg that falls
// to 0.5 MB/s while it runs.
func TestEmuUploadLeavesCollapsedDirectLeg(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		t.Run(map[bool]string{false: "none", true: "adaptive"}[adaptive], func(t *testing.T) {
			t.Parallel()
			rig := sendQueueRig(t, adaptive, 4*emuMB, tcpThresholdHigh)
			var before []uint64
			s := directionUpload(t, rig, 32*emuMB, 8*emuMB, func() {
				rig.A.conns[1].Egress().RateSet(emuMB / 2)
				before = rig.legSentBytes(rig.A)
			})
			after := rig.legSentBytes(rig.A)
			multihop, direct := after[0]-before[0], after[1]-before[1]
			t.Logf("%.2f MB/s, after the fall multihop %d KB, direct %d KB", s.GoodputBps()/emuMB, multihop/1024, direct/1024)
			require.Greater(t, s.GoodputBps(), 3.0*emuMB)
			require.Greater(t, multihop, 4*direct)
		})
	}
}
