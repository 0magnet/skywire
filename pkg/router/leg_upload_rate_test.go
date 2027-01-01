// Package router pkg/router/leg_upload_rate_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestLegUploadRateRecord checks the start of an upload and the pauses do not count, and that
// a leg which got faster is believed.
func TestLegUploadRateRecord(t *testing.T) {
	r, now, acked := &legUploadRate{}, int64(time.Hour), uint64(0)
	upload := func(bytesPerAck uint64) {
		now += int64(time.Minute)
		for range 100 {
			now += int64(50 * time.Millisecond)
			acked += bytesPerAck
			r.record(acked, now)
		}
	}
	for range 4 {
		r.record(acked, now)
		now += int64(20 * time.Millisecond)
	}
	require.Zero(t, r.at)
	upload(50_000)
	require.InDelta(t, 1e6, r.bps, 1)
	upload(200_000)
	require.InDelta(t, 4e6, r.bps, 0.5e6)
}

// TestEmuUploadRates checks an upload over both legs shows the speed of each one.
func TestEmuUploadRates(t *testing.T) {
	rig := uploadRig(t, true, tcpLeg("multihop", false, 4*emuMB, tcpThresholdHigh, 190*time.Millisecond),
		tcpLeg("direct", true, emuMB, tcpThresholdHigh, 145*time.Millisecond))
	require.True(t, rig.Transfer(emuUp, 32*emuMB, emuTimeout).HashOK)
	legs := rig.A.rg.MuxStats().Legs
	require.Len(t, legs, 2)
	t.Logf("%.2f and %.2f MB/s", legs[0].UploadBps/emuMB, legs[1].UploadBps/emuMB)
	require.InDelta(t, 4*emuMB, legs[0].UploadBps, emuMB)
	require.InDelta(t, emuMB, legs[1].UploadBps, emuMB/3)
	require.Less(t, legs[0].UploadAgeMS, 5000.0)
}
