// Package router pkg/router/leg_upload_rate_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// uploadAcks plays an upload whose peer acks every few ms, or in bursts after that many ms.
func uploadAcks(r *legUploadRate, l *legUploadLoad, now *time.Time, size int64, bps float64, burst time.Duration) {
	const trip = 140 * time.Millisecond
	l.hold(size, *now)
	start := *now
	for done := int64(0); done < size; {
		left := trip + time.Duration(float64(size)/bps*float64(time.Second)) - now.Sub(start)
		*now = now.Add(min(burst, left+time.Microsecond)) // the end is acked at once
		arrived := min(size, int64(bps*max(0, (now.Sub(start)-trip).Seconds())))
		if arrived == done {
			continue
		}
		l.hold(done-arrived, *now)
		l.acked += uint64(arrived - done) //nolint:gosec // it grows
		done = arrived
		r.record(*l, now.UnixNano())
	}
}

// TestLegUploadRateBursts checks acks that come in bursts give the real speed of whole uploads,
// and that the latest upload counts alone.
func TestLegUploadRateBursts(t *testing.T) {
	for _, burst := range []time.Duration{10 * time.Millisecond, 200 * time.Millisecond, 700 * time.Millisecond} {
		r, l, now := &legUploadRate{}, &legUploadLoad{}, time.Unix(1000, 0)
		for _, bps := range []float64{4e6, 1e6, 3e6, 0.8e6, 4e6} {
			for _, size := range []int64{16e6, 8e6} {
				now = now.Add(time.Minute)
				uploadAcks(r, l, &now, size, bps, burst)
				require.InDelta(t, bps, r.bps, 0.2*bps, "%v, %d bytes", burst, size)
			}
		}
	}
}

// TestLegUploadRateSmall checks requests tell nothing about the leg, and that one which got little to
// send beside a faster leg does not look slow.
func TestLegUploadRateSmall(t *testing.T) {
	r, l, now := &legUploadRate{}, &legUploadLoad{}, time.Unix(1000, 0)
	for range 50 {
		now = now.Add(20 * time.Millisecond)
		uploadAcks(r, l, &now, 20_000, 4e6, 10*time.Millisecond)
	}
	require.Zero(t, r.at)
	l.hold(70_000, now)
	for range 100 { // 500 KB/s, acked after a round trip
		now = now.Add(140 * time.Millisecond)
		l.hold(70_000, now)
		l.hold(-70_000, now)
		l.acked += 70_000
		r.record(*l, now.UnixNano())
	}
	require.Zero(t, r.at)
	l.hold(-70_000, now)
	r.record(*l, now.UnixNano())
	r.bps, r.at = 3e6, now.UnixNano()
	now = now.Add(time.Minute)
	uploadAcks(r, l, &now, 200_000, 1e6, 10*time.Millisecond)
	require.Equal(t, 3e6, r.bps)
	now = now.Add(time.Minute)
	uploadAcks(r, l, &now, 8e6, 1e6, 10*time.Millisecond)
	require.InDelta(t, 1e6, r.bps, 2e5)
}

// TestLegUploadRateSlow checks a leg that acks a frame now and then is known as slow, also while
// it runs and when the acks stop.
func TestLegUploadRateSlow(t *testing.T) {
	r, l, now := &legUploadRate{}, &legUploadLoad{}, time.Unix(1000, 0)
	l.hold(2e6, now)
	for range 40 {
		now = now.Add(400 * time.Millisecond)
		l.hold(-32*1024, now)
		l.acked += 32 * 1024
		r.record(*l, now.UnixNano())
	}
	require.InDelta(t, 32*1024/0.4, r.bps, 8*1024)
	bps, known := r.current(140*time.Millisecond, now.UnixNano())
	require.True(t, known)
	require.InDelta(t, 32*1024/0.4, bps, 16*1024)
	bps, _ = r.current(140*time.Millisecond, now.Add(20*time.Second).UnixNano())
	require.Less(t, bps, 8*1024.0)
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

// TestLegUploadRateSpared checks a leg that got little to send beside a faster one does not look
// slow, or it would get less each time.
func TestLegUploadRateSpared(t *testing.T) {
	r, l, now := &legUploadRate{}, &legUploadLoad{}, time.Unix(1000, 0)
	r.bps, r.at = 3e6, now.UnixNano()
	for _, step := range []struct{ bps, want float64 }{{1e6, 3e6}, {4e6, 3.7e6}} {
		now = now.Add(time.Minute)
		l.hold(4e6, now)
		r.record(*l, now.UnixNano())
		r.spared = true
		for range 100 {
			now = now.Add(time.Duration(4e4 / step.bps * float64(time.Second)))
			l.hold(-4e4, now)
			l.acked += 4e4
			r.record(*l, now.UnixNano())
		}
		require.InDelta(t, step.want, r.bps, 0.4e6)
	}
}

// TestLegUploadRateGrown checks a leg that was slow shows within a running upload that it delivers
// more, also when it gets so little to send that it runs dry again and again.
func TestLegUploadRateGrown(t *testing.T) {
	r, l, now := &legUploadRate{bps: 0.2e6}, &legUploadLoad{}, time.Unix(1000, 0)
	r.at = now.UnixNano()
	for range 30 {
		l.hold(100_000, now)
		r.record(*l, now.UnixNano())
		r.spared = true
		now = now.Add(100 * time.Millisecond)
		l.hold(-100_000, now)
		l.acked += 100_000
		r.record(*l, now.UnixNano())
	}
	require.InDelta(t, 1e6, r.grown(140*time.Millisecond, now.UnixNano()), 0.2e6)
	require.Zero(t, r.grown(140*time.Millisecond, now.Add(time.Second).UnixNano()), "the upload is over")
}

// TestUploadRateOfOtherTunnel checks a leg that another tunnel found slow gets its speed back from
// an upload here, also when it was faster here before.
func TestUploadRateOfOtherTunnel(t *testing.T) {
	m, id := newRouteMux(nil, true), uuid.New()
	m.uploadRates.byLeg = map[uuid.UUID]*legUploadRate{id: {bps: 2.5e6, at: time.Now().Add(-time.Minute).UnixNano()}}
	m.uploadSpeeds.Load().note(id, 0.2e6, time.Now().Add(-time.Second))
	m.retxBuf.ackedByTp[id], m.retxBuf.heldByTp[id] = 1, 1<<20
	start := time.Now().Add(-2 * time.Second).UnixNano()
	m.retxBuf.busyByTp[id] = start
	m.uploadRatesNote(start)
	m.uploadLegSpared(id)
	m.retxBuf.ackedByTp[id], m.retxBuf.heldByTp[id] = 3e6, 0
	m.uploadRatesNote(time.Now().UnixNano())
	bps, _ := m.uploadSpeeds.Load().read(id, time.Now())
	require.InDelta(t, 1.5e6, bps, 0.2e6)
}
