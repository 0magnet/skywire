// Package router pkg/router/leg_overflow_emu_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// overflowUploads runs five uploads of 8 MB on one tunnel and returns their speeds in MB/s.
func overflowUploads(t *testing.T, rig *emuRig, before func()) []float64 {
	t.Helper()
	var out []float64
	for range 5 {
		if before != nil {
			before()
		}
		sent := rig.legSentBytes(rig.A)
		x := rig.Transfer(emuUp, 8*emuMB, emuTimeout)
		require.NoError(t, x.Err)
		require.True(t, x.HashOK)
		after := rig.legSentBytes(rig.A)
		for i := range sent {
			after[i] = (after[i] - sent[i]) >> 10
		}
		out = append(out, 8/x.Elapsed.Seconds())
		t.Logf("%.2f MB/s, KB per leg %v", out[len(out)-1], after)
	}
	for _, e := range rig.A.rg.muxEvents.snapshot() {
		t.Logf("%s %s leg=%d %s", e.At.Format("05.000"), e.Event, e.LegIndex, e.Reason)
	}
	return out
}

// TestEmuOverflowCollapse checks uploads on a direct leg that fell to 0.5 MB/s run at the
// speed of the second leg, the first such upload included.
func TestEmuOverflowCollapse(t *testing.T) {
	rigs, shared := directSession(t, 1, 2, 4*emuMB, "1x2")
	d := emuDirectAdd(t, shared, 4*emuMB, 135*time.Millisecond)
	directConverge(rigs)
	defer directTick(rigs)()
	require.True(t, rigs[0].Transfer(emuUp, 8*emuMB, emuTimeout).HashOK)
	d.conns[0].Egress().RateSet(emuMB / 2)
	speeds := overflowUploads(t, rigs[0], nil)
	require.Greater(t, speeds[0], 1.0, "the direct leg alone gives 0.5")
	require.Greater(t, directMedian(speeds), 3.0)
}

// TestEmuOverflowCost checks the second leg never makes an upload slower than the first one
// alone, whether it is as good or much slower.
func TestEmuOverflowCost(t *testing.T) {
	for _, tc := range []struct {
		name string
		up   int64
		rtt  time.Duration
		keep float64
	}{{"equal", 4 * emuMB, 150 * time.Millisecond, 1}, {"slow", 4 * emuMB / 10, 150 * time.Millisecond, 0.95},
		{"far and slow", 4 * emuMB / 10, 400 * time.Millisecond, 0.95}} {
		t.Run(tc.name, func(t *testing.T) {
			legs := []emuLegSpec{directionLeg("a", 4*emuMB, 4*emuMB, 135*time.Millisecond),
				directionLeg("b", tc.up, 4*emuMB, tc.rtt)}
			alone := directMedian(overflowUploads(t, directionRig(t, true, legs...), nil))
			both := directMedian(overflowUploads(t, directionRig(t, false, legs...), nil))
			t.Logf("alone %.2f, with overflow %.2f", alone, both)
			require.Greater(t, both, tc.keep*alone)
		})
	}
}

// TestEmuOverflowCollapseEachTime checks uploads whose direct leg, good a moment before, falls
// to 0.5 MB/s as they start. The live uploads met such a leg in 5 of 25 rounds.
func TestEmuOverflowCollapseEachTime(t *testing.T) {
	rigs, shared := directSession(t, 1, 2, 4*emuMB, "1x2")
	d := emuDirectAdd(t, shared, 4*emuMB, 135*time.Millisecond)
	directConverge(rigs)
	defer directTick(rigs)()
	speeds := overflowUploads(t, rigs[0], func() {
		d.conns[0].Egress().RateSet(4 * emuMB)
		directionAge(rigs[0], 2*legSpeedTrust)
		time.Sleep(6 * time.Second) // what the slow direct leg still held is gone
		require.True(t, rigs[0].Transfer(emuUp, 8*emuMB, emuTimeout).HashOK)
		time.Sleep(200 * time.Millisecond)
		d.conns[0].Egress().RateSet(emuMB / 2)
	})
	require.Greater(t, directMedian(speeds), 2.5, "the upload without overflow gives 2.1")
}
