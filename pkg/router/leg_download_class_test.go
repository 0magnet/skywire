// Package router pkg/router/leg_download_class_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/logging"
	"github.com/skycoin/skywire/pkg/routing"
)

// classRig is a live like tunnel: a multihop leg, a direct spare and the flip controllers.
func classRig(t *testing.T, multihopDown, directDown int64, drop ...routing.PacketType) *emuRig {
	t.Helper()
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	direct := directionLeg("direct", 4*emuMB, directDown, 145*time.Millisecond)
	direct.Direct = true
	rig := newEmuRig(t, emuOpts{Directional: true, LegState: true, LegRehome: true, FlipControl: true, Shared: newEmuShared(ml), DropTypes: drop,
		Legs: []emuLegSpec{directionLeg("multihop", 4*emuMB, multihopDown, 130*time.Millisecond), direct}})
	rig.A.rg.SetAppName(shapeEmuApp)
	rig.A.rg.SetTunnelRole(tunnelRoleActive)
	rig.A.rg.setSessionShape("1x2")
	rig.A.rg.parkSpareLeg(rig.ids[1])
	t.Cleanup(directTick([]*emuRig{rig}))
	return rig
}

// classDownloads runs downloads of 10 MB and returns the MB that each leg carried.
func classDownloads(t *testing.T, rig *emuRig, count int) (multihop, direct float64) {
	t.Helper()
	before := rig.legSentBytes(rig.B)
	for range count {
		x := rig.Transfer(emuDown, 10*emuMB, emuTimeout)
		require.True(t, x.HashOK)
		t.Logf("%.2f MB/s", 10/x.Elapsed.Seconds())
		time.Sleep(2200 * time.Millisecond) // an idle second and a whole tick, so a move is done
	}
	after := rig.legSentBytes(rig.B)
	multihop, direct = float64(after[0]-before[0])/emuMB, float64(after[1]-before[1])/emuMB
	t.Logf("multihop %.1f MB, direct %.1f MB, %v", multihop, direct, directionMoves(rig))
	return multihop, direct
}

func classUpload(t *testing.T, rig *emuRig) {
	t.Helper()
	before := rig.legSentBytes(rig.A)
	require.True(t, rig.Transfer(emuUp, 40*emuMB, emuTimeout).HashOK)
	after := rig.legSentBytes(rig.A)
	require.Greater(t, after[0]-before[0], uint64(4*emuMB), "the upload uses both legs")
	require.Greater(t, after[1]-before[1], uint64(4*emuMB))
}

// TestEmuUploadLeavesDownloadOnFastLeg checks downloads do not go over a slow direct leg
// after an upload, which makes the exit flip the leg classes.
func TestEmuUploadLeavesDownloadOnFastLeg(t *testing.T) {
	rig := classRig(t, 5*emuMB, 3*emuMB/2)
	classUpload(t, rig)
	_, direct := classDownloads(t, rig, 6)
	require.Less(t, direct, 8.0, "one trial tells that the direct leg is slow")
	classUpload(t, rig)
	_, direct = classDownloads(t, rig, 3)
	require.Less(t, direct, 1.0)
}

// TestEmuDownloadKeepsFastDirectLeg checks downloads find a direct leg that is faster, and
// stay there after an upload.
func TestEmuDownloadKeepsFastDirectLeg(t *testing.T) {
	rig := classRig(t, 2*emuMB, 5*emuMB)
	multihop, _ := classDownloads(t, rig, 4)
	require.Less(t, multihop, 21.0, "the speed of both legs is known after two downloads")
	classUpload(t, rig)
	multihop, _ = classDownloads(t, rig, 3)
	require.Less(t, multihop, 1.0)
}

// TestEmuDownloadClassIgnoredByExit checks an exit that does not know the packet is asked a
// few times only, and the client then expects what the exit does by itself.
func TestEmuDownloadClassIgnoredByExit(t *testing.T) {
	rig := classRig(t, 2*emuMB, 5*emuMB, routing.DirectionPacket)
	classDownloads(t, rig, 7)
	require.Equal(t, downloadAskMax, rig.A.rg.direction.class.asks)
	require.Len(t, directionMoves(rig), 1)
	require.False(t, rig.A.rg.mux.downloadWantsDirect())
}

// classClock drives the choice between two legs with made up speeds.
type classClock struct {
	t    *testing.T
	g    *RouteGroup
	view downloadView
	now  time.Time
}

// carry notes a download on the current leg, 5 MB/s on the multihop one, and then lets the
// tunnel idle for a tick.
func (c *classClock) carry(direct float64) (moved bool) {
	d := &c.g.direction
	for _, carrying := range []bool{true, false} {
		c.now = c.now.Add(5 * time.Second)
		if carrying {
			d.speedsLocked(c.now).rateNote(c.view.current(), []float64{5e6, direct}[classIndex(d.class.direct)], false, c.now)
		}
		c.view.carrying = carrying
		if reason, due := d.downloadClassStep(c.now, &c.view, 0, 0, false); due {
			c.t.Logf("%s direct=%v %s", c.now.Format("15:04:05"), !d.class.direct, reason)
			d.class.direct, d.class.movedAt, moved = !d.class.direct, c.now, true
		}
	}
	return moved
}

// TestDownloadClassStep checks a slow leg is tried again after a wait that doubles, and gets
// the download back once it is fast.
func TestDownloadClassStep(t *testing.T) {
	c := &classClock{t: t, g: &RouteGroup{}, now: time.Unix(1000, 0)}
	c.view = downloadView{g: c.g, legs: [2]uuid.UUID{uuid.New(), uuid.New()}}
	require.True(t, c.carry(1.5e6), "the direct leg is unknown")
	require.True(t, c.g.direction.class.direct)
	require.True(t, c.carry(1.5e6))
	require.False(t, c.g.direction.class.direct)
	lost := c.now
	for !c.carry(8e6) {
	}
	require.InDelta(t, legClassRetryWait.Seconds(), c.now.Sub(lost).Seconds(), 11)
	require.True(t, c.carry(1.5e6))
	lost = c.now
	for !c.carry(8e6) {
	}
	require.InDelta(t, 2*legClassRetryWait.Seconds(), c.now.Sub(lost).Seconds(), 11)
	for range 20 {
		require.False(t, c.carry(8e6), "the leg has recovered")
	}
	require.True(t, c.g.direction.class.direct)
	moves := 0
	for range 4 {
		if c.carry(1e6) {
			moves++
		}
	}
	require.Equal(t, 1, moves, "a leg that collapses loses the download after a few seconds")
	require.False(t, c.g.direction.class.direct)
}

// TestLegRateBeside checks a download beside others does not make a leg look slow, unless it
// is far slower.
func TestLegRateBeside(t *testing.T) {
	s, id, now := newLegSpeeds(time.Unix(1, 0)), uuid.New(), time.Unix(1, 0)
	s.rateNote(id, 6e6, false, now)
	s.rateNote(id, 3.5e6, true, now)
	bps, _ := s.rateRead(id, 0)
	require.InDelta(t, 6e6, bps, 1)
	s.rateNote(id, 1.5e6, true, now)
	bps, _ = s.rateRead(id, 0)
	require.InDelta(t, 3.75e6, bps, 1)
	bps, _ = s.rateRead(id, 1)
	require.InDelta(t, 3.75e6/2, bps, 1)
}

// TestRecordBurst checks the start of a burst does not count, nor the pause before it.
func TestRecordBurst(t *testing.T) {
	l, now := &muxLeg{}, int64(time.Hour)
	for range 2 {
		now += int64(time.Minute)
		for range 64 {
			now += int64(10 * time.Millisecond)
			l.recordBurst(64*1024, now)
		}
	}
	require.EqualValues(t, 2*48*64*1024, l.steadyBytes.Load())
	require.EqualValues(t, 2*48*10*time.Millisecond, l.steadyNanos.Load())
}

// TestDownloadClassShared checks a second tunnel does not join the fast direct leg when half
// of it is less than its own multihop leg gives.
func TestDownloadClassShared(t *testing.T) {
	now, g := time.Unix(1000, 0), &RouteGroup{}
	v := downloadView{g: g, legs: [2]uuid.UUID{uuid.New(), uuid.New()}}
	s := g.direction.speedsLocked(now)
	s.rateNote(v.legs[0], 4e6, false, now)
	s.rateNote(v.legs[1], 6e6, false, now)
	_, due := g.direction.downloadClassStep(now, &v, 0, 1, false)
	require.False(t, due)
	_, due = g.direction.downloadClassStep(now, &v, 0, 0, false)
	require.True(t, due, "nobody else uses it")
}
