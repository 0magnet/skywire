// Package router pkg/router/leg_upload_deep_emu_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// deepRig is a tunnel with two direct legs and a send buffer of queue bytes each. With a deep one the
// pings of a slow leg wait long behind its data.
func deepRig(t *testing.T, adaptive bool, good, queue int64) *emuRig {
	t.Helper()
	slow := tcpLeg("slow", true, 4*emuMB, tcpThresholdHigh, 140*time.Millisecond)
	steady := tcpLeg("good", true, good, tcpThresholdHigh, 180*time.Millisecond)
	slow.Up.QueueBytes, steady.Up.QueueBytes = queue, queue
	rig := newEmuRig(t, emuOpts{Legs: []emuLegSpec{slow, steady}, Directional: true, LegState: true, HolRetx: true})
	if adaptive {
		directionShape(t, rig, false)
	}
	rig.writeBytes = 32 * 1024 // as the streams of the proxy write
	return rig
}

// legLatencyEvery sets the latency of the legs on the client at each tick, until the test ends.
func legLatencyEvery(t *testing.T, rig *emuRig, every time.Duration, latency func(tick, leg int) float64) {
	t.Helper()
	stop, ended := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stop); <-ended })
	go func() {
		defer close(ended)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for n := 0; ; n++ {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			for leg, tp := range rig.A.tps {
				tp.SetLatency(latency(n, leg))
			}
		}
	}()
}

// legLatencyQueued is the latency with the wait in the queue, 5 s at most, as a live transport
// measures it.
func legLatencyQueued(rig *emuRig, every time.Duration) func(tick, leg int) float64 {
	rate, last := make([]float64, len(rig.legs)), make([]uint64, len(rig.legs))
	return func(_, leg int) float64 {
		s := rig.A.conns[leg].Egress().Stats()
		rate[leg] = max(rate[leg]*0.8, float64(s.DeliveredBytes-last[leg])/every.Seconds())
		last[leg] = s.DeliveredBytes
		wait := rig.legs[leg].LatencyMs
		if rate[leg] > 0 {
			wait = max(wait, float64(s.SentBytes-s.DeliveredBytes)/rate[leg]*1000)
		}
		return min(wait, 5000)
	}
}

// deepUploads runs uploads of 8 MB in a row with a download and a pause before each, and returns
// their speed in MB/s and how often the writer waited in vain.
func deepUploads(t *testing.T, rig *emuRig) (speed float64, timeouts uint64) {
	t.Helper()
	const count = 2
	before := rig.A.rg.mux.sendWindowTimeouts.Load()
	took := time.Duration(0)
	for range count {
		require.True(t, rig.Transfer(emuDown, 4*emuMB, emuTimeout).HashOK)
		time.Sleep(600 * time.Millisecond)
		x := rig.Transfer(emuUp, 8*emuMB, 4*emuTimeout)
		require.NoError(t, x.Err)
		require.True(t, x.HashOK)
		timeouts = rig.A.rg.mux.sendWindowTimeouts.Load() - before
		t.Logf("%.2f MB/s, timeouts %d", 8/x.Elapsed.Seconds(), timeouts)
		took += x.Elapsed
	}
	return 8 * count / took.Seconds(), timeouts
}

// TestEmuUploadBesideDeepLeg checks uploads use the good leg at its speed while the other one is
// slow and has a deep queue.
func TestEmuUploadBesideDeepLeg(t *testing.T) {
	const every = 250 * time.Millisecond
	for _, tc := range []struct {
		name  string
		slow  int64
		least float64 // the last frames of the very slow leg decide how long its upload takes
	}{
		{"0.5", 5 * emuMB / 10, 1.2},
		{"0.06", 6 * emuMB / 100, 0.5},
	} {
		for _, adaptive := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: " none", true: " adaptive"}[adaptive], func(t *testing.T) {
				t.Parallel()
				rig := deepRig(t, adaptive, 15*emuMB/10, 512*1024)
				require.True(t, rig.Transfer(emuUp, 8*emuMB, emuTimeout).HashOK)
				rig.A.conns[0].Egress().RateSet(tc.slow)
				legLatencyEvery(t, rig, every, legLatencyQueued(rig, every))
				speed, timeouts := deepUploads(t, rig)
				require.Greater(t, speed, tc.least)
				require.Less(t, timeouts, uint64(12), "the writer waited while the good leg had room")
			})
		}
	}
}

// TestEmuUploadLatencyApart checks an upload keeps its speed when the other leg is near enough
// to share it only for a moment now and then. Each moment keeps the fan-out on.
func TestEmuUploadLatencyApart(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		t.Run(map[bool]string{false: "none", true: "adaptive"}[adaptive], func(t *testing.T) {
			t.Parallel()
			rig := deepRig(t, adaptive, 15*emuMB/10, 32*1024)
			rig.A.conns[0].Egress().RateSet(emuMB / 2)
			legLatencyEvery(t, rig, 50*time.Millisecond, func(tick, leg int) float64 {
				switch {
				case leg == 1:
					return 180
				case tick%36 == 0:
					return 300
				}
				return 5000
			})
			speed, _ := deepUploads(t, rig)
			require.Greater(t, speed, 1.0)
		})
	}
}
