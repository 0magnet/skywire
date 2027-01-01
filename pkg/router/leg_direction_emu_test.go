// Package router pkg/router/leg_direction_emu_test.go c2-net-routing
package router

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/logging"
	"github.com/skycoin/skywire/pkg/router/emu"
	"github.com/skycoin/skywire/pkg/routing"
)

// directionLeg is a multihop leg with its own rate per direction.
func directionLeg(name string, up, down int64, rtt time.Duration) emuLegSpec {
	leg := symmetric(name, up, rtt, 2*emuMB)
	leg.Down.RateBps = down
	return leg
}

// directionRig is an active tunnel under a policy shape with its second leg parked on both
// ends. A pinned rig is the same tunnel without the placement.
func directionRig(t *testing.T, pinned bool, legs ...emuLegSpec) *emuRig {
	t.Helper()
	rig := newEmuRig(t, emuOpts{Legs: legs, Directional: true, LegState: true})
	rig.A.rg.SetAppName(shapeEmuApp)
	rig.A.rg.SetTunnelRole(tunnelRoleActive)
	rig.A.rg.setSessionShape(fmt.Sprintf("1x%d", len(legs)))
	for _, id := range legTpIDs(rig.A.rg)[1:] {
		rig.A.rg.parkSpareLeg(id)
	}
	if pinned {
		rig.A.rg.mux.setFlipPin(routing.DirectionPinDefault)
	}
	require.Eventually(t, func() bool { return len(activeLegIDs(rig.B.rg)) == 1 }, 5*time.Second, 10*time.Millisecond)
	return rig
}

// directionMoves is the mux events of the client that moved a direction.
func directionMoves(rig *emuRig) []MuxEvent {
	var out []MuxEvent
	for _, e := range rig.A.rg.muxEvents.snapshot() {
		if e.Event == MuxEventUploadMoved || e.Event == MuxEventDownloadMoved {
			out = append(out, e)
		}
	}
	return out
}

// directionUpload uploads n bytes and runs at once the transfer has passed after bytes.
func directionUpload(t *testing.T, rig *emuRig, n, after int64, at func()) emu.Summary {
	t.Helper()
	var wg sync.WaitGroup
	if at != nil {
		base := rig.inflight.Load()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for rig.inflight.Load() == base || rig.Progress() < after {
				time.Sleep(5 * time.Millisecond)
			}
			at()
		}()
	}
	x := rig.Transfer(emuUp, n, emuTimeout)
	require.NoError(t, x.Err)
	require.True(t, x.HashOK)
	wg.Wait()
	s := rig.Summary("direction", emuUp, x)
	t.Logf("%d MB in %.1f s, %.2f MB/s", n/emuMB, x.Elapsed.Seconds(), s.GoodputBps()/emuMB)
	for _, e := range directionMoves(rig) {
		t.Logf("%s %s leg=%d %s", e.At.Format("05.000"), e.Event, e.LegIndex, e.Reason)
	}
	return s
}

// directionCarrier moves 2 MB in dir and returns the leg that carried most of them.
func directionCarrier(t *testing.T, rig *emuRig, dir emuDir) int {
	const n = 2 * emuMB
	t.Helper()
	end := rig.B
	if dir == emuUp {
		end = rig.A
	}
	before := rig.legSentBytes(end)
	x := rig.Transfer(dir, n, emuTimeout)
	require.NoError(t, x.Err)
	require.True(t, x.HashOK)
	t.Logf("bytes per leg %v before and %v now", before, rig.legSentBytes(end))
	for i, sent := range rig.legSentBytes(end) {
		if sent-before[i] > n/2 {
			return i
		}
	}
	return -1
}

// directionShown records that a leg of the session, not of this tunnel, uploaded 4 MB/s.
func directionShown(rig *emuRig) {
	d := &rig.A.rg.direction
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	d.speedsLocked(now).upload.note(nil, uuid.New(), 4*emuMB, now.Add(-2*legFlowFresh))
}

// directionAge makes what the tunnel measured older, in place of a wait.
func directionAge(rig *emuRig, age time.Duration) {
	d := &rig.A.rg.direction
	d.mu.Lock()
	defer d.mu.Unlock()
	d.movedAt = d.movedAt.Add(-age)
	s := d.session.upload
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range s.legs {
		v.latestAt, v.bestAt, v.aloneAt = v.latestAt.Add(-age), v.bestAt.Add(-age), v.aloneAt.Add(-age)
	}
}

// TestEmuUploadLeavesCollapsedLeg checks an upload whose leg falls to a fifth of its speed
// finishes near the speed of the good leg. Without the move it takes more than 20 s.
func TestEmuUploadLeavesCollapsedLeg(t *testing.T) {
	rig := directionRig(t, false, directionLeg("144ms", 4*emuMB, 4*emuMB, 144*time.Millisecond),
		directionLeg("65ms", 4*emuMB, 4*emuMB, 65*time.Millisecond))
	s := directionUpload(t, rig, 24*emuMB, 4*emuMB, func() { rig.A.conns[0].Egress().RateSet(4 * emuMB / 5) })
	require.Greater(t, s.GoodputBps(), 2.0*emuMB, "one leg alone runs at 0.8 MB/s after the fall")
	require.Equal(t, 1, rig.A.rg.mux.confinedForwardIdx())
	require.Len(t, activeLegIDs(rig.B.rg), 1, "the exit keeps one leg for the download")
}

// TestEmuDirectionsPartAndRejoin checks a tunnel whose legs are fast in one direction each
// becomes one-way, and two-way again when the upload of the first leg recovers.
func TestEmuDirectionsPartAndRejoin(t *testing.T) {
	rig := directionRig(t, false, directionLeg("down", emuMB, 4*emuMB, 65*time.Millisecond),
		directionLeg("up", 4*emuMB, emuMB, 65*time.Millisecond))
	directionShown(rig)
	directionUpload(t, rig, 12*emuMB, 0, nil)
	require.Equal(t, 1, directionCarrier(t, rig, emuUp))
	require.Equal(t, 0, directionCarrier(t, rig, emuDown))

	rig.A.conns[0].Egress().RateSet(4 * emuMB)
	directionAge(rig, legSpeedTrust)
	directionUpload(t, rig, 12*emuMB, 0, nil)
	require.Equal(t, 0, directionCarrier(t, rig, emuUp))
	require.Equal(t, 0, directionCarrier(t, rig, emuDown))
}

// TestEmuUploadKeepsToItsLeg checks a second leg that is no better never costs speed, and one
// that is worse never becomes the first.
func TestEmuUploadKeepsToItsLeg(t *testing.T) {
	for _, tc := range []struct {
		name string
		up   int64
		cost float64 // share of the speed without the placement that may be lost
	}{{"equal leg", 4 * emuMB, 0.05}, {"worse leg", 4 * emuMB / 5, 0.1}} {
		t.Run(tc.name, func(t *testing.T) {
			legs := []emuLegSpec{directionLeg("a", 4*emuMB, 4*emuMB, 65*time.Millisecond),
				directionLeg("b", tc.up, 4*emuMB, 65*time.Millisecond)}
			pinned := directionRig(t, true, legs...)
			bare := directionUpload(t, pinned, 48*emuMB, 0, nil)
			require.Empty(t, directionMoves(pinned), "a pinned direction does not move")
			rig := directionRig(t, false, legs...)
			placed := directionUpload(t, rig, 48*emuMB, 0, nil)
			if tc.up < 4*emuMB {
				require.Empty(t, directionMoves(rig))
			}
			require.Greater(t, placed.GoodputBps(), (1-tc.cost)*bare.GoodputBps())
		})
	}
}

// TestEmuDirectionsBothBusy checks an upload leaves its slow leg beside a running download,
// which stays where it is.
func TestEmuDirectionsBothBusy(t *testing.T) {
	rig := directionRig(t, false, directionLeg("down", emuMB, 4*emuMB, 65*time.Millisecond),
		directionLeg("up", 4*emuMB, emuMB, 65*time.Millisecond))
	directionShown(rig)
	before := rig.legSentBytes(rig.B)
	down := make(chan *emuTransfer, 1)
	go func() { down <- rig.Transfer(emuDown, 24*emuMB, emuTimeout) }()
	up := rig.Transfer(emuUp, 16*emuMB, emuTimeout)
	d := <-down
	require.True(t, up.HashOK)
	require.True(t, d.HashOK)
	t.Logf("up %.1f s, down %.1f s, %v", up.Elapsed.Seconds(), d.Elapsed.Seconds(), directionMoves(rig))
	require.Less(t, up.Elapsed, 12*time.Second, "the first leg alone needs 16 s")
	require.Equal(t, 1, rig.A.rg.mux.confinedForwardIdx())
	require.Less(t, rig.legSentBytes(rig.B)[1]-before[1], uint64(emuMB), "the download stays on its leg")
}

// TestEmuDirectionsWithoutPolicy checks a group without a policy shape is never placed.
func TestEmuDirectionsWithoutPolicy(t *testing.T) {
	rig := newEmuRig(t, emuOpts{Directional: true, LegState: true, Legs: []emuLegSpec{
		directionLeg("slow", emuMB, 4*emuMB, 65*time.Millisecond), directionLeg("fast", 4*emuMB, 4*emuMB, 300*time.Millisecond)}})
	directionUpload(t, rig, 6*emuMB, 0, nil)
	require.Empty(t, directionMoves(rig))
	require.False(t, rig.A.rg.mux.legDirectionOn.Load())
}

// TestEmuDownloadLeavesCollapsedLeg checks a long download moves off the exit's first leg,
// which no standby signal does. Without the move the rest of it takes more than 20 s.
func TestEmuDownloadLeavesCollapsedLeg(t *testing.T) {
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	rig := newEmuRig(t, emuOpts{Directional: true, LegState: true, LegRehome: true, Shared: newEmuShared(ml),
		Legs: []emuLegSpec{directionLeg("144ms", 4*emuMB, 4*emuMB, 144*time.Millisecond),
			directionLeg("65ms", 4*emuMB, 4*emuMB, 65*time.Millisecond)}})
	rg := rig.A.rg
	rg.SetAppName(shapeEmuApp)
	rg.SetTunnelRole(tunnelRoleActive)
	rg.setSessionShape("1x2")
	rg.parkSpareLeg(rig.ids[1])

	done := make(chan *emuTransfer, 1)
	go func() { done <- rig.Transfer(emuDown, 40*emuMB, 2*emuTimeout) }()
	tick := time.NewTicker(poolArbiterInterval)
	defer tick.Stop()
	fallen := false
	for {
		select {
		case now := <-tick.C:
			active, pool := shapeSession0([]*emuRig{rig})
			poolArbiterRound(active, pool, now, nil)
			if !fallen && rig.Progress() > 16*emuMB {
				fallen = true
				rig.B.conns[0].Egress().RateSet(4 * emuMB / 5)
			}
			continue
		case x := <-done:
			moves := directionMoves(rig)
			t.Logf("%.1f s, %v", x.Elapsed.Seconds(), moves)
			require.True(t, x.HashOK)
			require.Less(t, x.Elapsed, 20*time.Second)
			require.NotEmpty(t, moves)
			require.LessOrEqual(t, len(moves), 2, "the upload leaves the leg first")
			require.Equal(t, MuxEventDownloadMoved, moves[len(moves)-1].Event)
			require.False(t, rig.A.tps[0].Closed(), "the slow chain goes back to the pool")
		}
		return
	}
}

// TestEmuUploadThirdLegIsSpare checks a tunnel of three legs finds the good spare behind a bad one
// and keeps the upload there, with the download where it was.
func TestEmuUploadThirdLegIsSpare(t *testing.T) {
	rig := directionRig(t, false, directionLeg("down", emuMB, 4*emuMB, 65*time.Millisecond),
		directionLeg("bad", emuMB/2, emuMB, 65*time.Millisecond),
		directionLeg("good", 4*emuMB, emuMB, 65*time.Millisecond))
	directionShown(rig)
	directionUpload(t, rig, 32*emuMB, 0, nil)
	require.Equal(t, 2, directionCarrier(t, rig, emuUp))
	require.Equal(t, 0, directionCarrier(t, rig, emuDown))
	require.LessOrEqual(t, len(directionMoves(rig)), 3)
	require.Len(t, activeLegIDs(rig.B.rg), 1)
}

// TestDownloadPlaceHeld checks mux.shape_hold stops a download move that is due.
func TestDownloadPlaceHeld(t *testing.T) {
	rig := directionRig(t, true, directionLeg("a", 4*emuMB, 4*emuMB, 10*time.Millisecond),
		directionLeg("b", 4*emuMB, 4*emuMB, 10*time.Millisecond))
	now := time.Now()
	d := &rig.A.rg.direction
	d.download = downloadPlacement{leg: rig.ids[0], windows: downloadSlowWindows, slowest: []float64{1e6},
		windowAt: now}
	speeds := d.speedsLocked(now).download
	speeds.note(d, rig.ids[0], 5e6, now)
	speeds.note(d, rig.ids[0], 1e6, now)
	require.False(t, downloadPlace([]*RouteGroup{rig.A.rg}, now, true))
	require.Empty(t, directionMoves(rig))
	_, due := d.downloadStep(now, rig.ids, 0)
	require.True(t, due, "only the hold stopped it")
}
